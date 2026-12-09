//! Synthetic fixture parity and atomic cursor tests on the real persistence path.
use serde_json::{json, Value};
use sqlx::{ConnectOptions, PgPool};
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, Persister, PgPersister};

async fn state(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT jsonb_build_object('utxos',COALESCE((SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u),'[]'::jsonb),'covenants',COALESCE((SELECT jsonb_agg(to_jsonb(c) ORDER BY covenant_id) FROM covenants c),'[]'::jsonb))")
        .fetch_one(pool).await.unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn shadow_effects_match_v1_and_removal_keeps_acceptance_evidence(pool: PgPool) {
    let fixture: Vec<RestTransaction> =
        serde_json::from_str(include_str!("fixtures/tn10-dense-generic-32.json")).unwrap();
    let mut body = fixture[0].clone();
    // Explicitly synthetic isolated genesis, not funded-chain evidence.
    body.inputs.clear();
    body.outputs.truncate(1);
    body.outputs[0].script_public_key = format!("aa20{}87", "71".repeat(32));
    body.outputs[0].script_public_key_address = None;
    let writer = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    writer.persist_tx(&body).await.unwrap();
    let expected = state(&pool).await;
    let hash = hex::decode(body.accepting_block_hash.as_ref().unwrap()).unwrap();
    writer.revert_block(&hash).await.unwrap();
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=0,history_start_hash=$1,source_validated=true,seed_manifest='{}'").bind(vec![0u8;32]).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps = json!([{"kind":"apply","evidence":body}]);
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,10,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(&hash)
    .bind(steps)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(!writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert_eq!(state(&pool).await, expected);
    let undo: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(undo > 0);
    for consumer in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(consumer)
            .execute(&pool)
            .await
            .unwrap();
    }
    let rev: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.publish($1,$2,$3)")
        .bind(epoch)
        .bind(plan)
        .bind(rev)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test2')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,0,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(&hash)
    .bind(vec![0u8; 32])
    .bind(json!([{"kind":"remove","evidence":{"hash":hex::encode(&hash)}}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let active: i64 =
        sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE status='active'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(active, 0);
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(events, 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn failed_shadow_effect_does_not_advance_cursor(pool: PgPool) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1")
        .bind(vec![0u8; 32])
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,1,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![1u8; 32])
    .bind(json!([{"kind":"anchor","evidence":{"hash":"invalid"}}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    let writer = PgPersister::new(pool.clone());
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.is_err());
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, 0);
}

#[sqlx::test(migrations = false)]
async fn fresh_dev_requires_empty_tn10_and_stays_unready(pool: PgPool) {
    // SQLx test DBs have a distinct connect URL. Never use a shared database.
    let url = pool.connect_options().to_url_lossy().to_string();
    let instance = "00000000-0000-0000-0000-000000000001";
    assert!(
        shadow::initialize_fresh_dev(&url, "mainnet", instance, &[1; 32], 10, 1000, "decoder")
            .await
            .is_err()
    );
    shadow::initialize_fresh_dev(&url, "testnet-10", instance, &[1; 32], 10, 1000, "decoder")
        .await
        .unwrap();
    let control: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(control["ready"], false);
    assert_eq!(control["source_validated"], false);
    assert_eq!(control["seed_manifest"]["data_scope"], "fresh-dev-observed");
    assert_eq!(
        control["seed_manifest"]["preexisting_state_complete"],
        false
    );
    assert_eq!(control["history_start_ms"], 1000);
    shadow::verify(&pool, "testnet-10", instance).await.unwrap();
    shadow::verify_decoder(&pool, "decoder").await.unwrap();
    assert!(shadow::initialize_fresh_dev(
        &url,
        "testnet-10",
        instance,
        &[2; 32],
        20,
        2000,
        "decoder"
    )
    .await
    .is_err());
    let after: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(after, control, "retry must not overwrite an existing scope");
}

fn identity_body(id: u8, parent: Option<u8>) -> RestTransaction {
    use tn12_indexer_core::{RestTxInput, RestTxOutput};
    RestTransaction {
        transaction_id: hex::encode([id; 32]),
        version: 1,
        is_accepted: true,
        accepting_block_hash: Some(hex::encode([id; 32])),
        accepting_block_blue_score: Some(id as u64),
        accepting_block_time: Some(1000 + id as u64),
        inputs: parent
            .into_iter()
            .map(|p| RestTxInput {
                previous_outpoint_hash: hex::encode([p; 32]),
                previous_outpoint_index: "0".into(),
                previous_outpoint_script: Some(format!("aa20{}87", "71".repeat(32))),
                ..Default::default()
            })
            .collect(),
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 1,
            script_public_key: format!("aa20{}87", "71".repeat(32)),
            ..Default::default()
        }],
        ..Default::default()
    }
}
async fn identity_plan(pool: &PgPool, bodies: &[RestTransaction]) -> (i64, i64) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,source_validated=true")
        .bind(vec![0u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('identity-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let steps: Vec<Value> = bodies
        .iter()
        .map(|b| json!({"kind":"apply","evidence":b}))
        .collect();
    let plan = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,20,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![20u8; 32])
    .bind(json!(steps))
    .fetch_one(pool)
    .await
    .unwrap();
    (epoch, plan)
}
#[sqlx::test(migrations = "./migrations")]
async fn missing_identity_and_descendants_do_not_stall_unrelated_shadow_steps(pool: PgPool) {
    let bodies = [
        identity_body(2, Some(1)),
        identity_body(3, Some(2)),
        identity_body(4, Some(3)),
        identity_body(5, None),
    ];
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    for ordinal in 0..4 {
        // A new writer simulates process reconstruction between every step.
        PgPersister::new(pool.clone())
            .apply_shadow_step(epoch, plan, ordinal)
            .await
            .unwrap();
    }
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 3);
    let raw: Value =
        sqlx::query_scalar("SELECT raw_transaction FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(vec![2u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(raw, serde_json::to_value(&bodies[0]).unwrap());
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE txid=ANY($1)")
        .bind(vec![vec![2u8; 32], vec![3u8; 32], vec![4u8; 32]])
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(effects, 0);
    assert!(PgPersister::new(pool.clone())
        .has_utxo(&bodies[3].transaction_id, 0)
        .await
        .unwrap());
    assert!(!PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 0)
        .await
        .unwrap());
    let receipts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM shadow_v2.acceptance_events WHERE kind='accepted'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(receipts, 4);
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, 4);
}
#[sqlx::test(migrations = "./migrations")]
async fn missing_identity_capacity_failure_keeps_cursor_and_evidence_atomic(pool: PgPool) {
    sqlx::query("UPDATE indexer_deferred_decode_capacity SET byte_limit=1")
        .execute(&pool)
        .await
        .unwrap();
    let (epoch, plan) = identity_plan(&pool, &[identity_body(2, Some(1))]).await;
    let err = PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 0)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("capacity exhausted"));
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM indexer_deferred_decodes),(SELECT count(*) FROM shadow_v2.acceptance_events)").bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (0, 0, 0));
}

#[sqlx::test(migrations = "./migrations")]
async fn raw_identity_reorg_reacceptance_preserves_evidence(pool: PgPool) {
    let body = identity_body(2, Some(1));
    let (epoch, plan) = identity_plan(&pool, std::slice::from_ref(&body)).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    for c in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(c)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))")
        .bind(epoch)
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('reorg-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut again = body.clone();
    again.accepting_block_hash = Some(hex::encode([9u8; 32]));
    again.accepting_block_blue_score = Some(21);
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,$2,$3,21,ARRAY['ingestor','projection'],$4)")
        .bind(epoch).bind(vec![20u8;32]).bind(vec![9u8;32]).bind(json!([{"kind":"remove","evidence":{"hash":body.accepting_block_hash}},{"kind":"apply","evidence":again}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let status: String =
        sqlx::query_scalar("SELECT status FROM indexer_deferred_decodes WHERE block_hash=$1")
            .bind(vec![2u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "reverted");
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
    let statuses: Vec<String> =
        sqlx::query_scalar("SELECT status FROM indexer_deferred_decodes ORDER BY sequence")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(statuses, vec!["reverted", "pending"]);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_actions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

async fn identity_conflicting_known_input_is_not_quarantined(pool: PgPool, script_conflict: bool) {
    use tn12_indexer_core::RestTxInput;
    let mut parent = identity_body(1, None);
    parent.outputs[0].script_public_key = format!(
        "aa20{}87",
        hex::encode(tn12_indexer_core::blake2b_256(&[0x51]))
    );
    let mut body = identity_body(3, Some(2));
    body.inputs.push(RestTxInput {
        previous_outpoint_hash: parent.transaction_id.clone(),
        previous_outpoint_index: "0".into(),
        signature_script: "0151".into(),
        previous_outpoint_amount: Some(if script_conflict { 1 } else { 99 }),
        previous_outpoint_script: Some(if script_conflict {
            format!("aa20{}87", "99".repeat(32))
        } else {
            parent.outputs[0].script_public_key.clone()
        }),
        ..Default::default()
    });
    let (epoch, plan) = identity_plan(&pool, &[parent, body]).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let error = writer.apply_shadow_step(epoch, plan, 1).await.unwrap_err();
    assert!(format!("{error:#}").contains(if script_conflict {
        "script conflicts"
    } else {
        "amount conflicts"
    }));
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM indexer_deferred_decodes),(SELECT count(*) FROM shadow_v2.acceptance_events)").bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (1, 0, 1));
}
#[sqlx::test(migrations = "./migrations")]
async fn missing_identity_does_not_hide_conflicting_known_amount(pool: PgPool) {
    identity_conflicting_known_input_is_not_quarantined(pool, false).await;
}
#[sqlx::test(migrations = "./migrations")]
async fn missing_identity_does_not_hide_conflicting_known_script(pool: PgPool) {
    identity_conflicting_known_input_is_not_quarantined(pool, true).await;
}
