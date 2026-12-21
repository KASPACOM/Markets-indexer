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

async fn pending_plain_funding(pool: &PgPool) -> (RestTransaction, Value) {
    pending_plain_funding_with_reference(pool,None).await
}
async fn pending_plain_funding_with_reference(pool: &PgPool, reference: Option<(String,String)>) -> (RestTransaction, Value) {
    let mut parent = identity_body(1, None);
    parent.version = 0;
    parent.subnetwork_id = "0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut child = identity_body(2, Some(1));
    child.inputs[0].previous_outpoint_script = None;
    if let Some((id,vout))=&reference { child.inputs[0].previous_outpoint_hash=id.clone();child.inputs[0].previous_outpoint_index=vout.clone(); }
    let mut change=parent.outputs[0].clone();
    change.index=1;
    child.outputs.push(change);
    // Simulate retained evidence arriving after the child, so this fixture
    // remains a real repair obligation even with live funding hydration enabled.
    let (epoch, plan) = identity_plan(pool, &[child.clone(), parent]).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
    for c in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(c)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    if reference.is_some() {return (child,Value::Null);}
    let step = writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .unwrap();
    (child, step)
}
async fn funding_repair_plan(pool: &PgPool, step: Value) -> (i64, i64) {
    let epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('funding-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([step])).fetch_one(pool).await.unwrap();
    (epoch, plan)
}
#[sqlx::test(migrations = "./migrations")]
async fn retained_plain_funding_repairs_without_creating_parent_utxos(pool: PgPool) {
    let (child, step) = pending_plain_funding(&pool).await;
    let (epoch, plan) = funding_repair_plan(&pool, step).await;
    let writer = PgPersister::new(pool.clone());
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(!PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 0)
        .await
        .unwrap());
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);
    assert!(writer.has_utxo(&child.transaction_id, 0).await.unwrap());
    assert!(!writer.has_utxo(&hex::encode([1u8; 32]), 0).await.unwrap());
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        receipts, 2,
        "repair does not duplicate canonical intake receipts"
    );
    let state: (i64, bool) = sqlx::query_as("SELECT checkpoint_score,ready FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        state,
        (20, false),
        "projection and publication still required"
    );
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
    shadow::release_repaired_plan(&pool, epoch, plan)
        .await
        .unwrap();
    let state: (bool, bool, bool) = sqlx::query_as(
        "SELECT ready,active_plan IS NULL,source_checked_at IS NULL FROM shadow_v2.control",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        state,
        (false, true, true),
        "repair release must wait for live admission, including after a checkpoint reorg"
    );
    let epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('after-repair-reorg')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,21,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![21u8;32]).bind(json!([{"kind":"remove","evidence":{"hash":child.accepting_block_hash}}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert!(
        !writer.has_utxo(&child.transaction_id, 0).await.unwrap(),
        "normal removal reverses the repaired child"
    );
    let status: String =
        sqlx::query_scalar("SELECT status FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(hex::decode(&child.transaction_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "reverted");
}
#[sqlx::test(migrations = "./migrations")]
async fn forged_funding_proof_rolls_back_repair_cursor(pool: PgPool) {
    let (_, mut step) = pending_plain_funding(&pool).await;
    step["evidence"]["parents"][0]["outputs"][0]["amount"] = json!(999);
    let (epoch, plan) = funding_repair_plan(&pool, step).await;
    let error = PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 0)
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("funding proof changed"));
    let state: (i64,i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending')").bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(state, (0, 1));
}

#[sqlx::test(migrations = "./migrations")]
async fn repaired_parent_allows_descendant_replay_without_new_funding_proofs(pool: PgPool) {
    let mut parent = identity_body(1, None);
    parent.version = 0;
    parent.subnetwork_id = "0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut root = identity_body(2, Some(1));
    root.inputs[0].previous_outpoint_script = None;
    let descendant = identity_body(3, Some(2));
    let (epoch, plan) = identity_plan(&pool, &[root.clone(), descendant.clone(), parent]).await;
    let writer = PgPersister::new(pool.clone());
    for ordinal in 0..3 {
        writer
            .apply_shadow_step(epoch, plan, ordinal)
            .await
            .unwrap();
    }
    assert!(
        writer
            .prepare_shadow_funding_repair(&descendant.transaction_id)
            .await
            .is_err(),
        "a missing covenant parent must still block replay"
    );
    finish_repair_fixture(&pool, epoch, plan).await;

    for body in [&root, &descendant] {
        let step = writer
            .prepare_shadow_funding_repair(&body.transaction_id)
            .await
            .unwrap();
        if body.transaction_id == descendant.transaction_id {
            assert_eq!(step["evidence"]["parents"], json!([]));
        }
        let (epoch, plan) = funding_repair_plan(&pool, step).await;
        assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
        assert!(!PgPersister::new(pool.clone())
            .apply_shadow_step(epoch, plan, 0)
            .await
            .unwrap());
        finish_repair_fixture(&pool, epoch, plan).await;
    }
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);
    let root_status: String =
        sqlx::query_scalar("SELECT status FROM covenant_utxos WHERE txid=$1 AND vout=0")
            .bind(hex::decode(&root.transaction_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(root_status, "spent");
    let child_status: String =
        sqlx::query_scalar("SELECT status FROM covenant_utxos WHERE txid=$1 AND vout=0")
            .bind(hex::decode(&descendant.transaction_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(child_status, "active");
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(receipts, 3, "replay must not duplicate acceptance receipts");
    let epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('descendant-removal')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,21,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![21u8;32])
        .bind(json!([{"kind":"remove","evidence":{"hash":descendant.accepting_block_hash}}]))
        .fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let restored: (String, bool) = sqlx::query_as(
        "SELECT status,spent_by_txid IS NULL FROM covenant_utxos WHERE txid=$1 AND vout=0",
    )
    .bind(hex::decode(&root.transaction_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(restored, ("active".into(), true));
    assert!(!writer
        .has_utxo(&descendant.transaction_id, 0)
        .await
        .unwrap());
}

async fn finish_repair_fixture(pool: &PgPool, epoch: i64, plan: i64) {
    for consumer in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(consumer)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    shadow::release_repaired_plan(pool, epoch, plan)
        .await
        .unwrap();
}

struct RepairParser;
impl tn12_indexer_decoder::TemplateDecoder for RepairParser {
    fn template(&self) -> tn12_indexer_core::KnownTemplate {
        tn12_indexer_core::KnownTemplate::TimeLockVault
    }
    fn script_hash(&self) -> [u8; 32] {
        tn12_indexer_core::blake2b_256(&[0x51])
    }
    fn matches_reveal_script(&self, reveal: &[u8]) -> bool {
        reveal == [0x51]
    }
    fn decode_constructor(&self, _: &[u8]) -> anyhow::Result<Value> {
        anyhow::bail!("fixture repair interpretation is unavailable")
    }
    fn decode_state(&self, bytes: &[u8]) -> anyhow::Result<Value> {
        self.decode_constructor(bytes)
    }
    fn decode_action(&self, _: &[u8]) -> Option<String> {
        Some("spend".into())
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn repair_interpretation_failure_preserves_pending_and_allows_next_live_plan(pool: PgPool) {
    use tn12_indexer_core::RestTxInput;
    let mut parent = identity_body(1, None);
    parent.outputs[0].script_public_key = format!(
        "aa20{}87",
        hex::encode(tn12_indexer_core::blake2b_256(&[0x51]))
    );
    let mut funding = identity_body(2, None);
    funding.version = 0;
    funding.subnetwork_id = "0100000000000000000000000000000000000000".into();
    funding.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut child = identity_body(3, Some(1));
    child.inputs[0].previous_outpoint_script = Some(parent.outputs[0].script_public_key.clone());
    child.inputs[0].previous_outpoint_amount = Some(1);
    child.inputs[0].signature_script = "0151".into();
    child.inputs.push(RestTxInput {
        previous_outpoint_hash: funding.transaction_id.clone(),
        previous_outpoint_index: "0".into(),
        ..Default::default()
    });
    let (epoch, plan) = identity_plan(&pool, &[parent.clone(), child.clone(), funding]).await;
    let writer = PgPersister::new(pool.clone());
    for cursor in 0..3 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
    }
    finish_repair_fixture(&pool, epoch, plan).await;
    let before = state(&pool).await;
    let step = writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .unwrap();
    let (epoch, plan) = funding_repair_plan(&pool, step).await;
    let mut registry = tn12_indexer_decoder::registry::DecoderRegistry::new();
    registry.register(std::sync::Arc::new(RepairParser));
    let broken = PgPersister::with_decoders(pool.clone(), registry);
    assert!(broken.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(!broken.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert_eq!(
        state(&pool).await,
        before,
        "failed replay must roll back semantic effects and parent spends"
    );
    let retry: (String, i64, bool, bool) = sqlx::query_as("SELECT status,attempts,next_retry_at_ms>(extract(epoch FROM clock_timestamp())*1000)::bigint,decoded_at_ms IS NULL FROM indexer_deferred_decodes WHERE txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    assert_eq!(retry, ("pending".into(), 1, false, true));
    let actions: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_actions WHERE txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actions, 0);
    finish_repair_fixture(&pool, epoch, plan).await;
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=1020")
        .execute(&pool)
        .await
        .unwrap();
    let parked: String = sqlx::query_scalar(
        "SELECT last_attempt_revision FROM indexer_deferred_decodes WHERE txid=$1",
    )
    .bind(hex::decode(&child.transaction_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        parked,
        format!("shadow-repair:{}", tn12_indexer_decoder::revision())
    );
    for _ in 0..3 {
        assert!(
            writer
                .shadow_identity_repair_candidates(0, 32)
                .await
                .unwrap()
                .is_empty(),
            "unchanged interpretation failures must not allocate repeated durable repair plans"
        );
    }
    let unrelated = identity_body(4, None);
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('after-pending-repair')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,21,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![21u8;32]).bind(json!([{"kind":"apply","evidence":unrelated}])).fetch_one(&pool).await.unwrap();
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(writer.has_utxo(&unrelated.transaction_id, 0).await.unwrap());
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status FROM indexer_deferred_decodes WHERE txid=$1"
        )
        .bind(hex::decode(&child.transaction_id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap(),
        "pending"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn bounded_repair_scan_skips_missing_roots_and_waits_for_maturity(pool: PgPool) {
    let unresolved = identity_body(2, Some(99));
    let mut funding = identity_body(1, None);
    funding.version = 0;
    funding.subnetwork_id = "0100000000000000000000000000000000000000".into();
    funding.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut repairable = identity_body(3, Some(1));
    repairable.inputs[0].previous_outpoint_script = None;
    let (epoch, plan) =
        identity_plan(&pool, &[unresolved.clone(), repairable.clone(), funding]).await;
    let writer = PgPersister::new(pool.clone());
    for ordinal in 0..3 {
        writer
            .apply_shadow_step(epoch, plan, ordinal)
            .await
            .unwrap();
    }
    assert!(
        writer
            .shadow_identity_repair_candidates(0, 1)
            .await
            .unwrap()
            .is_empty(),
        "no candidate may interrupt an active plan"
    );
    finish_repair_fixture(&pool, epoch, plan).await;
    assert!(
        writer
            .shadow_identity_repair_candidates(0, 1)
            .await
            .unwrap()
            .is_empty(),
        "recent transactions must mature before repair"
    );
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000")
        .execute(&pool)
        .await
        .unwrap();
    let first = writer
        .shadow_identity_repair_candidates(0, 1)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].1, unresolved.transaction_id);
    assert!(writer
        .preview_shadow_identity_repair(&first[0].1)
        .await
        .unwrap()
        .is_none());
    let second = writer
        .shadow_identity_repair_candidates(first[0].0, 1)
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].1, repairable.transaction_id);
    assert!(writer
        .preview_shadow_identity_repair(&second[0].1)
        .await
        .unwrap()
        .is_some());
    assert!(writer
        .shadow_identity_repair_candidates(second[0].0, 1)
        .await
        .unwrap()
        .is_empty());
    assert!(writer
        .shadow_identity_repair_candidates(0, 33)
        .await
        .is_err());
    assert!(
        writer
            .preview_shadow_identity_repair("invalid-id")
            .await
            .is_err(),
        "malformed evidence must not be classified as an ineligible candidate"
    );
}
#[sqlx::test(migrations = "./migrations")]
async fn missing_p2sh_identity_is_not_a_funding_repair(pool: PgPool) {
    let (epoch, plan) = identity_plan(&pool, &[identity_body(2, Some(1))]).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert!(writer
        .prepare_shadow_funding_repair(&hex::encode([2u8; 32]))
        .await
        .is_err());
}

#[sqlx::test(migrations = "./migrations")]
async fn parent_retired_before_admission_does_not_create_active_repair(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    sqlx::raw_sql(include_str!("../../../scripts/hetzner/retention.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.retention_floor SET plan_id=100,blue_score=100")
        .execute(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL shadow_v2.retire_unrelated='on'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shadow_v2.undo WHERE cursor=1 AND table_name='blocks'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shadow_v2.steps WHERE ordinal=1")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(PgPersister::new(pool.clone())
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .is_err());
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(active.is_none());
}

async fn independent_history_fixture(pool: &PgPool) -> (PgPersister,i64) {
    let (body, _) = pending_plain_funding(pool).await;
    prepare_history_fixture(pool, &body).await
}
async fn claim_history_fixture(pool: &PgPool) -> (PgPersister,i64,i64,i64) {
    let mut tx=pool.begin().await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest='{\"decoder_revision\":\"fixture\"}'").execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/003_worker_split.sql")).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/003_tx_sync.sql")).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/008_split_direct.sql")).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/012_independent_history.sql")).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000,direct_sync_verified=true,direct_verified_epoch=0,direct_verified_at=clock_timestamp(),source_checked_at=clock_timestamp()").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_control SET mode='apply',decoder_revision=$1,healthy_since=clock_timestamp()-interval '61 seconds',last_sample_at=clock_timestamp()")
        .bind(tn12_indexer_decoder::revision()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("SELECT shadow_v2.history_discover($1,16)").bind(tn12_indexer_decoder::revision()).execute(pool).await.unwrap();
    let (job,lease,sequence):(i64,i64,i64)=sqlx::query_as("SELECT id,lease_epoch,obligation_sequence FROM shadow_v2.history_claim('fixture',1)").fetch_one(pool).await.unwrap();
    let writer=PgPersister::new(pool.clone());
    (writer,job,lease,sequence)
}
async fn prepare_history_fixture(pool: &PgPool, body: &RestTransaction) -> (PgPersister,i64) {
    let (writer,job,lease,sequence)=claim_history_fixture(pool).await;
    let (proof,affected,epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
    assert_eq!(proof["evidence"]["body"]["transaction_id"],body.transaction_id);
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)")
        .bind(job).bind(lease).bind(proof).bind(affected).bind(epoch).execute(pool).await.unwrap();
    (writer,job)
}

// Compare complete rows, including existing covenant metadata and coordination
// records. Sequence values are intentionally excluded: PostgreSQL sequences are
// not transactional and may advance after a rolled-back attempt.
async fn independent_history_state(pool: &PgPool) -> Value {
    let queries: Vec<String> = sqlx::query_scalar(
        "SELECT format('SELECT %L::text AS name, COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text), ''[]''::jsonb) AS rows FROM %I.%I r', schemaname||'.'||tablename, schemaname, tablename) FROM pg_tables WHERE schemaname IN ('public','shadow_v2') AND tablename <> '_sqlx_migrations' ORDER BY schemaname,tablename",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    // Every identifier and label is quoted by PostgreSQL format(%I/%L) above;
    // no application or fixture value is interpolated into this statement.
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT jsonb_object_agg(name,rows) FROM ({}) snapshots",
        queries.join(" UNION ALL ")
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_atomic_commit_and_lost_response_are_idempotent(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let proof_before:Value=sqlx::query_scalar("SELECT jsonb_build_array(source_checked_at,direct_verified_at,direct_verified_epoch,direct_sync_verified) FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
    let before:(Vec<u8>,i64)=sqlx::query_as("SELECT checkpoint_hash,checkpoint_score FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
    // Unrelated same-checkpoint progress must not invalidate scoped preparation.
    sqlx::query("UPDATE shadow_v2.control SET revision=revision+1").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    let repaired: (i64, Vec<u8>, String) = sqlx::query_as(
        "SELECT amount_sompi,script_pubkey,status FROM covenant_utxos WHERE txid=$1 AND vout=0",
    )
    .bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    assert_eq!(repaired, (1, hex::decode(format!("aa20{}87", "71".repeat(32))).unwrap(), "active".into()));
    assert!(sqlx::query_scalar::<_,bool>(
        "SELECT d.status='resolved' AND d.decoded_at_ms IS NOT NULL FROM indexer_deferred_decodes d JOIN shadow_v2.history_jobs j ON j.obligation_sequence=d.sequence WHERE j.id=$1",
    ).bind(job).fetch_one(&pool).await.unwrap());
    assert!(sqlx::query_scalar::<_,bool>(
        "SELECT EXISTS(SELECT 1 FROM shadow_v2.undo undo JOIN covenant_utxos u ON undo.after_row=to_jsonb(u) WHERE undo.plan_id=$1 AND undo.table_name='covenant_utxos' AND undo.operation='INSERT' AND undo.before_row IS NULL AND u.txid=$2 AND u.vout=0)",
    ).bind(plan).bind(vec![2u8;32]).fetch_one(&pool).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>(
        "SELECT count(*) FROM shadow_v2.completions completion JOIN shadow_v2.plans p ON p.id=completion.plan_id JOIN shadow_v2.history_receipts receipt ON receipt.plan_id=p.id CROSS JOIN shadow_v2.control c WHERE p.id=$1 AND receipt.job_id=$2 AND p.status='completed' AND p.cursor=p.step_count AND c.completed_plan=p.id AND completion.undo_end=(SELECT max(id) FROM shadow_v2.undo WHERE plan_id=p.id)",
    ).bind(plan).bind(job).fetch_one(&pool).await.unwrap(),1);
    let committed = independent_history_state(&pool).await;
    // Simulate losing the response: retry consults receipt and performs no work.
    let mut retry=pool.begin().await.unwrap();
    assert!(writer.apply_history_job_in(&mut retry,job,"writer").await.unwrap().is_none());
    retry.commit().await.unwrap();
    assert_eq!(independent_history_state(&pool).await, committed,
        "committing an uncertain-response retry must not change rows, plans, undo or completions");
    let after:(Vec<u8>,i64)=sqlx::query_as("SELECT checkpoint_hash,checkpoint_score FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
    assert_eq!(before,after);
    let proof_after:Value=sqlx::query_scalar("SELECT jsonb_build_array(source_checked_at,direct_verified_at,direct_verified_epoch,direct_sync_verified) FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
    assert_eq!(proof_before,proof_after);
    let facts:(String,i64,bool)=sqlx::query_as("SELECT j.state,(SELECT count(*) FROM shadow_v2.history_receipts),c.active_plan IS NULL AND c.owner_id IS NULL FROM shadow_v2.history_jobs j CROSS JOIN shadow_v2.control c WHERE j.id=$1").bind(job).fetch_one(&pool).await.unwrap();
    assert_eq!(facts,("complete".into(),1,true));
    sqlx::query("SELECT shadow_v2.history_admission_failed($1,'unexpected','lost commit reply')").bind(job).execute(&pool).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT state FROM shadow_v2.history_jobs WHERE id=$1").bind(job).fetch_one(&pool).await.unwrap(),"complete");
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_crash_rolls_back_effects_plan_and_receipt(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let before = independent_history_state(&pool).await;
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(independent_history_state(&pool).await, before,
        "rollback must restore canonical rows, obligations and all coordination metadata");
    let remnants: (i64,i64,i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1),(SELECT count(*) FROM shadow_v2.completions WHERE plan_id=$1)",
    ).bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(remnants,(0,0,0));
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
    assert!(sqlx::query_scalar::<_,bool>("SELECT owner_id IS NULL AND active_plan IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT state FROM shadow_v2.history_jobs WHERE id=$1").bind(job).fetch_one(&pool).await.unwrap(),"prepared");
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_reorg_rejects_without_global_plan(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.serving SET reorg_epoch=reorg_epoch+1").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("reorg epoch"));
    tx.rollback().await.unwrap();
    assert!(sqlx::query_scalar::<_,bool>("SELECT owner_id IS NULL AND active_plan IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_new_retained_descendant_blocks_resurrection(pool: PgPool) {
    history_retained_descendant_blocks_resurrection(pool,"0").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn history_zero_padded_descendant_index_still_blocks_resurrection(pool: PgPool) {
    history_retained_descendant_blocks_resurrection(pool,"00").await;
}

async fn history_retained_descendant_blocks_resurrection(pool: PgPool,index: &str) {
    let (writer,job)=independent_history_fixture(&pool).await;
    // Preparation has already observed an absent child output. A later source
    // window now retains its spender, without creating any covenant UTXO row.
    let mut descendant=identity_body(3,Some(2));
    descendant.inputs[0].previous_outpoint_index=index.into();
    let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('source')").fetch_one(&pool).await.unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([{"kind":"apply","evidence":descendant}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("affected state"),"{error:#}");
    tx.rollback().await.unwrap();
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert!(sqlx::query_scalar::<_,bool>("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_expired_publication_proof_keeps_job_unapplied(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()-interval '6 seconds'").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("source publication proof"));
    tx.rollback().await.unwrap();
    assert!(sqlx::query_scalar::<_,bool>("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_restricted_worker_passes_real_startup_and_preparation(pool: PgPool) {
    let (_, job) = independent_history_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest=$1")
        .bind(json!({"decoder_revision":"fixture","source_identity":{"decoder_revision":"fixture","genesis_hash":"f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370"}}))
        .execute(&pool).await.unwrap();
    let restricted = sqlx::postgres::PgPoolOptions::new().max_connections(2)
        .after_connect(|conn, _| Box::pin(async move {
            sqlx::query("SET ROLE markets_history_worker").execute(conn).await?;
            Ok(())
        }))
        .connect_with(pool.connect_options().as_ref().clone()).await.unwrap();
    shadow::verify_format(&restricted,"testnet-10","00000000-0000-0000-0000-000000000001",2).await.unwrap();
    shadow::verify_decoder(&restricted,"fixture").await.unwrap();
    let sequence:i64=sqlx::query_scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job).fetch_one(&restricted).await.unwrap();
    let worker=PgPersister::for_wrpc(restricted.clone(),"testnet-10").unwrap();
    assert!(worker.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_some());
    assert!(sqlx::query("DELETE FROM shadow_v2.guarded_tables").execute(&restricted).await.is_err());
    assert!(sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=9999").execute(&restricted).await.is_err());
    restricted.close().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_preparation_waits_for_exact_maturity_boundary(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let sequence:i64=sqlx::query_scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job).fetch_one(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=1001").execute(&pool).await.unwrap();
    for _ in 0..3 {
        assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_none());
    }
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM indexer_deferred_decodes WHERE sequence=$1")
        .bind(sequence).fetch_one(&pool).await.unwrap(),"pending");
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=1002").execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_some());
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_defers_for_direct_request_arriving_after_preparation(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    // The hint was absent during preparation and arrives before final admission.
    sqlx::query("INSERT INTO shadow_v2.tx_sync_requests(txid) VALUES($1)")
        .bind(vec![9u8;32]).execute(&pool).await.unwrap();
    let before:Value=sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c").fetch_one(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    assert!(writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().is_none());
    // Commit the deferral so a leaked acquisition cannot hide behind rollback.
    tx.commit().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,Value>("SELECT to_jsonb(c) FROM shadow_v2.control c").fetch_one(&pool).await.unwrap(),before);
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job).fetch_one(&pool).await.unwrap(),"prepared");
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
    sqlx::query("UPDATE shadow_v2.tx_sync_requests SET expires_at=clock_timestamp()-interval '1 second'").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_lock_contention_defers_without_failure_budget(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    for query in [
        "SELECT 1 FROM shadow_v2.control FOR SHARE",
        "SELECT 1 FROM shadow_v2.history_control FOR UPDATE",
        "SELECT pg_advisory_xact_lock(1415074642,1)",
    ] {
        let before=independent_history_state(&pool).await;
        let mut reader=pool.begin().await.unwrap();
        sqlx::query(query).execute(&mut *reader).await.unwrap();
        for _ in 0..3 {
            let mut repair=pool.begin().await.unwrap();
            assert!(writer.apply_history_job_in(&mut repair,job,"writer").await.unwrap().is_none());
            repair.commit().await.unwrap();
        }
        reader.rollback().await.unwrap();
        assert_eq!(independent_history_state(&pool).await,before,
            "read/worker contention must leave state, leases and failure counts unchanged");
    }
    // The same prepared job remains usable once the transient pressure clears.
    sqlx::query("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp(),source_checked_at=clock_timestamp()")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_control SET last_sample_at=clock_timestamp()")
        .execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    // Admission stays serialized until the correction commits, not just during
    // the queue check. request_tx_sync takes this same transaction lock.
    let mut admission=pool.begin().await.unwrap();
    let available:bool=sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(1415074642,1)")
        .fetch_one(&mut *admission).await.unwrap();
    assert!(!available,"history ownership must retain the direct-admission lock");
    admission.rollback().await.unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn independent_history_progresses_without_perfect_serving_samples(pool: PgPool) {
    let (writer, job) = independent_history_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.history_control SET pause_reason='live_pressure',healthy_since=NULL,last_sample_at=NULL")
        .execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let (epoch, plan) = writer.apply_history_job_in(&mut tx, job, "writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx, job, epoch, plan).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
        .bind(job).fetch_one(&pool).await.unwrap(),1);
}

#[sqlx::test(migrations = "./migrations")]
async fn live_retained_plain_funding_does_not_create_history_obligation(pool: PgPool) {
    let mut parent = identity_body(1, None);
    parent.version = 0;
    parent.subnetwork_id = "0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut child = identity_body(2, Some(1));
    child.inputs[0].previous_outpoint_script = None;
    let (epoch, plan) = identity_plan(&pool, &[parent, child]).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert!(!writer.has_utxo(&hex::encode([1u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "./migrations")]
async fn live_funding_budget_defers_instead_of_stalling(pool: PgPool) {
    let mut parent = identity_body(1, None);
    parent.version = 0;
    parent.subnetwork_id = "0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let output = parent.outputs[0].clone();
    parent.outputs = (0..33).map(|index| { let mut o=output.clone();o.index=index;o }).collect();
    let mut child = identity_body(2, Some(1));
    child.inputs[0].previous_outpoint_script=None;
    let input=child.inputs[0].clone();
    child.inputs=(0..33).map(|index|{let mut i=input.clone();i.previous_outpoint_index=index.to_string();i}).collect();
    let (epoch,plan)=identity_plan(&pool,&[parent,child]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    assert!(writer.apply_shadow_step(epoch,plan,1).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),1);
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn live_plain_many_inputs_do_not_inherit_repair_limits(pool: PgPool) {
    let mut body=identity_body(2,Some(1));
    body.version=0;
    body.outputs[0].script_public_key=format!("20{}ac","71".repeat(32));
    body.inputs[0].previous_outpoint_script=Some(format!("20{}ac","71".repeat(32)));
    let input=body.inputs[0].clone();
    body.inputs=(0..257).map(|index|{let mut i=input.clone();i.previous_outpoint_index=index.to_string();i}).collect();
    let (epoch,plan)=identity_plan(&pool,&[body]).await;
    assert!(PgPersister::new(pool.clone()).apply_shadow_step(epoch,plan,0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "./migrations")]
async fn pending_token_decode_does_not_block_ordinary_change_spend(pool: PgPool) {
    let mut parent=identity_body(2,Some(99));
    let mut change=parent.outputs[0].clone();
    change.index=1;
    change.script_public_key=format!("20{}ac","72".repeat(32));
    parent.outputs.push(change);
    let mut child=identity_body(3,Some(2));
    child.inputs[0].previous_outpoint_index="1".into();
    child.inputs[0].previous_outpoint_script=None;
    let (epoch,plan)=identity_plan(&pool,&[parent,child]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    writer.apply_shadow_step(epoch,plan,1).await.unwrap();
    assert!(writer.has_utxo(&hex::encode([3u8;32]),0).await.unwrap());
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),1);
}

#[sqlx::test(migrations = "./migrations")]
async fn pending_funding_exclusion_rejects_conflicting_metadata(pool: PgPool) {
    let mut parent=identity_body(2,Some(99));
    let mut change=parent.outputs[0].clone();
    change.index=1;
    change.script_public_key=format!("20{}ac","72".repeat(32));
    parent.outputs.push(change);
    let mut child=identity_body(3,Some(2));
    child.version=0; // No live hydration; the dependency proof must catch this.
    child.inputs[0].previous_outpoint_index="1".into();
    child.inputs[0].previous_outpoint_script=Some(format!("20{}ac","73".repeat(32)));
    child.outputs[0].script_public_key=format!("20{}ac","74".repeat(32));
    let (epoch,plan)=identity_plan(&pool,&[parent,child]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    let error=writer.apply_shadow_step(epoch,plan,1).await.unwrap_err();
    assert!(format!("{error:#}").contains("script conflicts"));
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT cursor FROM shadow_v2.plans WHERE id=$1").bind(plan).fetch_one(&pool).await.unwrap(),1);
}

#[sqlx::test(migrations = "./migrations")]
async fn history_ordinary_change_descendant_does_not_block_token_repair(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let mut descendant=identity_body(3,Some(2));
    descendant.inputs[0].previous_outpoint_index="1".into();
    descendant.inputs[0].previous_outpoint_script=None;
    descendant.inputs.push(identity_body(4,Some(99)).inputs.remove(0));
    let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('source')").fetch_one(&pool).await.unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([{"kind":"apply","evidence":descendant}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert!(!writer.has_utxo(&hex::encode([3u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),1);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1").bind(job).fetch_one(&pool).await.unwrap(),1);
}

#[sqlx::test(migrations = "./migrations")]
async fn live_funding_normalizes_retained_plain_output_indexes(pool: PgPool) {
    let mut parent=identity_body(1,None);
    parent.version=0;
    parent.subnetwork_id="0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key=format!("20{}ac","71".repeat(32));
    parent.outputs.push(parent.outputs[0].clone()); // REST omitted both indexes.
    let mut child=identity_body(2,Some(1));
    child.inputs[0].previous_outpoint_script=None;
    child.inputs[0].previous_outpoint_index="1".into();
    let (epoch,plan)=identity_plan(&pool,&[parent,child]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    writer.apply_shadow_step(epoch,plan,1).await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "./migrations")]
async fn live_funding_lookup_preserves_existing_normalized_covenant_parent(pool: PgPool) {
    let mut parent=identity_body(1,None);
    parent.outputs.push(parent.outputs[0].clone());
    let mut child=identity_body(2,Some(1));
    child.inputs[0].previous_outpoint_index="1".into();
    let (epoch,plan)=identity_plan(&pool,&[parent,child]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    assert!(writer.has_utxo(&hex::encode([1u8;32]),1).await.unwrap());
    writer.apply_shadow_step(epoch,plan,1).await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn history_missing_acceptance_receipt_cannot_repair(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    // Simulate incomplete restored evidence in this disposable database only.
    sqlx::query("TRUNCATE shadow_v2.acceptance_events").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("acceptance receipt"),"{error:#}");
    tx.rollback().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn history_wrong_transaction_receipt_cannot_repair(pool: PgPool) {
    history_wrong_receipt_cannot_repair(pool,false).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn history_wrong_block_receipt_cannot_repair(pool: PgPool) {
    history_wrong_receipt_cannot_repair(pool,true).await;
}

async fn history_wrong_receipt_cannot_repair(pool: PgPool,wrong_block: bool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let (plan,cursor,block):(i64,i64,Vec<u8>)=sqlx::query_as("SELECT plan_id,cursor,block_hash FROM shadow_v2.acceptance_events WHERE txid=$1")
        .bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("TRUNCATE shadow_v2.acceptance_events").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,$2,'accepted',$3,$4)")
        .bind(plan).bind(cursor).bind(if wrong_block {vec![2u8;32]} else {vec![99u8;32]})
        .bind(if wrong_block {vec![99u8;32]} else {block}).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("acceptance receipt"),"{error:#}");
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn history_removed_receipt_requires_new_transaction_acceptance(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let (plan,cursor,block):(i64,i64,Vec<u8>)=sqlx::query_as("SELECT plan_id,cursor,block_hash FROM shadow_v2.acceptance_events WHERE txid=$1")
        .bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    // A block row marked canonical again must not revive its old tx receipt.
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,block_hash) VALUES($1,$2,'removed',$3)")
        .bind(plan).bind(cursor+1000).bind(block).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(error.to_string().contains("acceptance receipt"),"{error:#}");
    tx.rollback().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "./migrations")]
async fn history_renewed_acceptance_after_removal_can_repair(pool: PgPool) {
    let (writer,job)=independent_history_fixture(&pool).await;
    let (plan,cursor,block):(i64,i64,Vec<u8>)=sqlx::query_as("SELECT plan_id,cursor,block_hash FROM shadow_v2.acceptance_events WHERE txid=$1")
        .bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    // Synthetic append-only receipt order in this isolated proof fixture.
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,$2,'removed',NULL,$4),($1,$3,'accepted',$5,$4)")
        .bind(plan).bind(cursor+1000).bind(cursor+1001).bind(block).bind(vec![2u8;32]).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn history_replays_creator_without_resurrecting_retained_spent_output(pool: PgPool) {
    history_spent_case(pool,false,None,false,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_replays_spender_once_and_reorg_restores_creator(pool: PgPool) {
    history_spent_case(pool,true,None,false,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_spent_repair_rolls_back_unexpected_template_table(pool: PgPool) {
    history_spent_case(pool,false,Some("table"),false,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_spent_repair_preserves_existing_shared_metadata(pool: PgPool) {
    history_spent_case(pool,false,Some("metadata"),false,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_native_kcc20_preserves_balances_through_spent_repair_and_reorg(pool: PgPool) {
    history_spent_case(pool,true,None,true,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_native_kcc20_spender_removal_before_decode_restores_holder(pool: PgPool) {
    history_spent_case(pool,false,None,true,false, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_native_transfer_preserves_newer_metadata_and_other_holder(pool: PgPool) {
    history_spent_case(pool,true,None,true,true, "").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_rejects_spender_without_acceptance_receipt(pool:PgPool) {history_spent_case(pool,false,Some("missing_receipt"),false,false, "").await;}
#[sqlx::test(migrations = "./migrations")]
async fn history_rejects_removed_spender_receipt(pool:PgPool) {history_spent_case(pool,false,Some("removed_spender"),false,false, "").await;}
#[sqlx::test(migrations = "./migrations")]
async fn history_rejects_conflicting_canonical_spenders(pool:PgPool) {history_spent_case(pool,false,Some("conflicting"),false,false, "").await;}
async fn history_spent_case(pool: PgPool, decode_spender: bool, reject: Option<&str>, native: bool, newer: bool, variant: &str) {
    let (writer,job,descendant)=if native {native_history_fixture(&pool,variant).await} else {
        let (writer,job)=independent_history_fixture(&pool).await;
        (writer,job,identity_body(3,Some(2)))
    };
    let mut steps=vec![json!({"kind":"apply","evidence":descendant})];
    if reject==Some("conflicting") {steps.push(json!({"kind":"apply","evidence":identity_body(4,Some(2))}));}
    if reject==Some("metadata") {
        let mut unrelated=identity_body(7,None);
        unrelated.outputs[0].script_public_key=format!("aa20{}87","72".repeat(32));
        steps.push(json!({"kind":"apply","evidence":unrelated}));
    }
    let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('source')").fetch_one(&pool).await.unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!(&steps)).fetch_one(&pool).await.unwrap();
    for cursor in 0..steps.len() { writer.apply_shadow_step(epoch,plan,cursor as i64).await.unwrap(); }
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    let sequence:i64=sqlx::query_scalar("SELECT obligation_sequence FROM shadow_v2.history_jobs WHERE id=$1").bind(job).fetch_one(&pool).await.unwrap();
    if reject==Some("missing_receipt") {
        // Deliberately corrupt only this disposable test database's receipt set.
        sqlx::raw_sql("CREATE TEMP TABLE saved_acceptance AS SELECT * FROM shadow_v2.acceptance_events WHERE txid IS DISTINCT FROM decode(repeat('03',32),'hex'); TRUNCATE shadow_v2.acceptance_events; INSERT INTO shadow_v2.acceptance_events SELECT * FROM saved_acceptance; DROP TABLE saved_acceptance").execute(&pool).await.unwrap();
    }
    if reject==Some("removed_spender") {
        sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,block_hash) VALUES($1,10,'removed',$2)").bind(plan).bind(vec![3u8;32]).execute(&pool).await.unwrap();
    }
    if matches!(reject,Some("missing_receipt"|"removed_spender"|"conflicting")) {
        let before=independent_history_state(&pool).await;
        let error=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap_err();
        assert!(format!("{error:#}").contains(if reject==Some("conflicting") {"conflicting"} else {"spender acceptance"}),"{error:#}");
        assert_eq!(before,independent_history_state(&pool).await);return;
    }
    let (evidence,affected,source_epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
    assert_eq!(evidence["evidence"]["spentOutputs"][0]["vout"],0);
    sqlx::query("UPDATE shadow_v2.history_jobs SET evidence=$2,affected=$3,source_epoch=$4 WHERE id=$1").bind(job).bind(evidence).bind(affected).bind(source_epoch).execute(&pool).await.unwrap();
    if let Some(kind)=reject {
        let body=if kind=="table" {
            sqlx::raw_sql("CREATE TABLE history_test_state(id int PRIMARY KEY,value int); INSERT INTO history_test_state VALUES(1,0)").execute(&pool).await.unwrap();
            "UPDATE history_test_state SET value=value+1;"
        } else { "UPDATE covenants SET constructor_args='{\"changed\":true}' WHERE genesis_txid=decode(repeat('07',32),'hex');" };
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION history_test_mutation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {body} RETURN NULL; END $$; CREATE TRIGGER history_test_mutation AFTER INSERT ON covenant_utxos FOR EACH ROW WHEN(NEW.txid=decode(repeat('02',32),'hex')) EXECUTE FUNCTION history_test_mutation()")))
            .execute(&pool).await.unwrap();
        sqlx::query("SELECT shadow_v2.install_guards()").execute(&pool).await.unwrap();
    }
    let before=if reject.is_some() {Some(independent_history_state(&pool).await)} else {None};
    let mut tx=pool.begin().await.unwrap();
    let result=writer.apply_history_job_in(&mut tx,job,"writer").await;
    if let Some(before)=before {
        let error=result.unwrap_err();
        assert!(format!("{error:#}").contains(if reject==Some("table") {"template state mutation"} else {"covenant mutation"}),"{error:#}");
        tx.rollback().await.unwrap();assert_eq!(before,independent_history_state(&pool).await);return;
    }
    let (epoch,plan)=result.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
    tx.commit().await.unwrap();
    verify_history_serving_delta(&pool,plan).await;
    let output:(String,Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT status,spent_by_txid,spent_block FROM covenant_utxos WHERE txid=$1 AND vout=0").bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    assert_eq!(output,("spent".into(),vec![3u8;32],vec![3u8;32]));
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM indexer_deferred_decodes WHERE txid=$1").bind(vec![3u8;32]).fetch_one(&pool).await.unwrap(),"pending");
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM covenant_active_output_order WHERE txid=$1").bind(vec![2u8;32]).fetch_one(&pool).await.unwrap(),0);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1 AND cursor<>0").bind(plan).fetch_one(&pool).await.unwrap(),0);
    if native {
        assert_eq!(native_history_balance(&pool,0x11).await,"0");
        assert_eq!(native_history_balance(&pool,0x44).await,"0");
    }
    let newer_constructor=if newer {Some(seed_newer_native_history_state(&pool).await)} else {None};
    if decode_spender {
        sqlx::query("UPDATE shadow_v2.history_control SET last_commit_at=NULL").execute(&pool).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp(),source_checked_at=clock_timestamp()").execute(&pool).await.unwrap();
        sqlx::query("SELECT shadow_v2.history_discover($1,16)").bind(tn12_indexer_decoder::revision()).execute(&pool).await.unwrap();
        let (next,lease,seq):(i64,i64,i64)=sqlx::query_as("SELECT id,lease_epoch,obligation_sequence FROM shadow_v2.history_claim('fixture',1)").fetch_one(&pool).await.unwrap();
        let (evidence,affected,epoch)=writer.prepare_history_job(seq,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
        sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)").bind(next).bind(lease).bind(evidence).bind(affected).bind(epoch).execute(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let result=writer.apply_history_job_in(&mut tx,next,"writer").await;
        if result.is_err() {
            let changes:Vec<Value>=sqlx::query_scalar("SELECT jsonb_build_object('before',before_row,'after',after_row) FROM shadow_v2.undo WHERE table_name='covenants' ORDER BY id DESC LIMIT 8").fetch_all(&mut *tx).await.unwrap();
            panic!("history repair failed: {result:?}; metadata={changes:?}");
        }
        let (epoch,plan)=result.unwrap().unwrap();
        writer.finish_history_job_in(&mut tx,next,epoch,plan).await.unwrap();
        let policy:Option<String>=sqlx::query_scalar("SELECT current_setting('shadow_v2.history_metadata_preserve',true)").fetch_one(&mut *tx).await.unwrap();
        assert_ne!(policy.as_deref(),Some("on"),"history policy must not escape its step");
        tx.commit().await.unwrap();
        verify_history_serving_delta(&pool,plan).await;
        if let Some(expected)=&newer_constructor {
            let actual:Value=sqlx::query_scalar("SELECT constructor_args FROM covenants WHERE covenant_id=$1").bind(vec![0x66u8;32]).fetch_one(&pool).await.unwrap();
            assert_eq!(&actual,expected);assert_eq!(native_history_balance(&pool,0x55).await,"17");
            assert!(sqlx::query_scalar::<_,i64>("SELECT last_change_ms FROM kcc20_holders WHERE covenant_id=$1 AND owner_identifier=$2").bind(vec![0x66u8;32]).bind(vec![0x55u8;32]).fetch_one(&pool).await.unwrap()>=9000);
        }
        let state_before=independent_history_state(&pool).await;
        let mut retry=pool.begin().await.unwrap();assert!(writer.apply_history_job_in(&mut retry,next,"writer").await.unwrap().is_none());retry.commit().await.unwrap();
        assert_eq!(state_before,independent_history_state(&pool).await);
        assert_eq!(writer.has_utxo(&hex::encode([3u8;32]),0).await.unwrap(),variant!="burn");
        if native {assert_eq!(native_history_balance(&pool,0x11).await,"0");assert_eq!(native_history_balance(&pool,0x44).await,if variant=="burn" {"0"} else {"100"});}
    }
    let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('remove')").fetch_one(&pool).await.unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([{"kind":"remove","evidence":{"hash":hex::encode([3u8;32])}}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&pool).await.unwrap();
    let restored:(String,bool,bool)=sqlx::query_as("SELECT status,spent_by_txid IS NULL,spent_block IS NULL FROM covenant_utxos WHERE txid=$1 AND vout=0").bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
    assert_eq!(restored,("active".into(),true,true));
    if native {assert_eq!(native_history_balance(&pool,0x11).await,"100");assert_eq!(native_history_balance(&pool,0x44).await,"0");}
    assert!(!writer.has_utxo(&hex::encode([3u8;32]),0).await.unwrap());
    if !newer {
        let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('remove-creator')").fetch_one(&pool).await.unwrap();
        let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
            .bind(epoch).bind(json!([{"kind":"remove","evidence":{"hash":hex::encode([2u8;32])}}])).fetch_one(&pool).await.unwrap();
        writer.apply_shadow_step(epoch,plan,0).await.unwrap();
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&pool).await.unwrap();
        sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&pool).await.unwrap();
        assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
        if native {assert_eq!(native_history_balance(&pool,0x11).await,"0");}
    }
}

async fn native_history_balance(pool:&PgPool,owner:u8)->String {
    sqlx::query_scalar("SELECT coalesce(sum(amount_total),0)::text FROM kcc20_holders WHERE covenant_id=$1 AND owner_identifier=$2")
        .bind(vec![0x66u8;32]).bind(vec![owner;32]).fetch_one(pool).await.unwrap()
}

async fn native_history_fixture(pool:&PgPool,variant:&str)->(PgPersister,i64,RestTransaction) {
    use tn12_indexer_decoder::kcc20_standard;
    let fields=json!({"creator":"11".repeat(32),"ticker":"HISTORY","name":"History fixture","displayScale":"1","maxSupply":"100","premintSupply":"100","mintLaneCount":1,"mintPolicy":0,"mintPriceSompi":"0","treasury":"22".repeat(32),"protocolFeeRecipient":"33".repeat(32),"protocolFeeBps":"200"});
    let args:Vec<Value>=fields.as_object().unwrap().iter().map(|(name,value)|json!({"name":name,"type":"string","value":value})).collect();
    let states=kcc20_standard::deploy_output_states_from_claimed_args(&json!({"args":args})).unwrap();
    let state=states[0].state.clone();
    let reveal=kcc20_standard::script_for_state_value(&state).unwrap();
    let mut root=identity_body(2,Some(1));
    root.payload=Some(hex::encode(json!({"tn10":{"v":1,"tmpl":"KCC20","args":args}}).to_string()));
    root.outputs[0].script_public_key=format!("aa20{}87",hex::encode(tn12_indexer_core::blake2b_256(&reveal)));
    root.outputs[0].covenant_id=Some("66".repeat(32));
    if variant=="null_state" {root.payload=None;}
    let mut funding=identity_body(1,None);funding.version=0;funding.subnetwork_id="0100000000000000000000000000000000000000".into();
    // The creator consumes a missing P2SH input, a real identity dependency
    // even though its newly deployed native token has an explicit covenant ID.
    let (epoch,plan)=identity_plan(pool,&[root.clone(),funding]).await;
    let writer=PgPersister::new(pool.clone());writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM indexer_deferred_decodes WHERE txid=$1").bind(vec![2u8;32]).fetch_one(pool).await.unwrap(),"pending");
    writer.apply_shadow_step(epoch,plan,1).await.unwrap();
    finish_repair_fixture(pool,epoch,plan).await;
    let (writer,job)=prepare_history_fixture(pool,&root).await;
    let mut next=state.clone();next["owner"]=json!("44".repeat(32));
    let successor=kcc20_standard::script_for_state_value(&next).unwrap();
    let mut signature=Vec::new();
    fn push(out:&mut Vec<u8>,bytes:&[u8]) { match bytes.len() {0..=75=>out.push(bytes.len() as u8),76..=255=>out.extend([0x4c,bytes.len() as u8]),_=>{out.push(0x4d);out.extend((bytes.len() as u16).to_le_bytes());}} out.extend(bytes); }
    if variant=="burn" {
        for _ in 0..6 {push(&mut signature,&[]);}
        push(&mut signature,&100i64.to_le_bytes());push(&mut signature,&[0;66]);push(&mut signature,&kcc20_standard::BURN_TAG);push(&mut signature,&reveal);
    } else {
    push(&mut signature,&100i64.to_le_bytes());push(&mut signature,&[0x44;32]);push(&mut signature,&[0]);push(&mut signature,&[0]);push(&mut signature,&[0;32]);
    push(&mut signature,&hex::decode(state["extensionCommitment"].as_str().unwrap()).unwrap());push(&mut signature,&kcc20_standard::TRANSFER_TAG);push(&mut signature,&reveal);
    }
    let mut child=identity_body(3,Some(2));child.inputs[0].previous_outpoint_script=Some(root.outputs[0].script_public_key.clone());child.inputs[0].previous_outpoint_amount=Some(1);child.inputs[0].signature_script=hex::encode(signature);
    child.outputs[0].script_public_key=format!("aa20{}87",hex::encode(tn12_indexer_core::blake2b_256(&successor)));
    child.outputs[0].covenant_id=Some("66".repeat(32));child.outputs[0].covenant=Some(tn12_indexer_core::RestCovenantBinding{covenant_id:Some("66".repeat(32)),authorizing_input:Some(0)});
    if variant=="burn" {child.outputs.clear();}
    (writer,job,child)
}


// A synthetic, independently indexed current holder and constructor view. Its
// script is generated by the real registered native template. History must not
// replace either while replaying the other owner's older transfer.
async fn seed_newer_native_history_state(pool:&PgPool)->Value {
    use tn12_indexer_decoder::kcc20_standard;
    let mut state:Value=sqlx::query_scalar("SELECT state FROM covenant_utxos WHERE txid=$1 AND vout=0").bind(vec![2u8;32]).fetch_one(pool).await.unwrap();
    state["owner"]=json!("55".repeat(32));state["amount"]=json!("17");
    let reveal=kcc20_standard::script_for_state_value(&state).unwrap();
    let registry=tn12_indexer_decoder::default_registry();
    let constructor=registry.find_for_reveal(&reveal).unwrap().decode_constructor(&reveal).unwrap();
    let mut tx=pool.begin().await.unwrap();
    let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('current-fixture')").fetch_one(&mut *tx).await.unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([{"kind":"anchor","evidence":{}}])).fetch_one(&mut *tx).await.unwrap();
    sqlx::query("SELECT shadow_v2.fence($1,$2)").bind(epoch).bind(plan).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE covenants SET template_name='KCC20',constructor_args=$2,classification_kind='covenant',classification_status='matched' WHERE covenant_id=$1").bind(vec![0x66u8;32]).bind(&constructor).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,1900,1900,ARRAY[]::bytea[],9000,true,9000)").bind(vec![7u8;32]).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,state,created_block,status) VALUES($1,0,$2,'fixture',1,$3,$4,$5,'active')")
        .bind(vec![7u8;32]).bind(vec![0x66u8;32]).bind(hex::decode(format!("aa20{}87",hex::encode(tn12_indexer_core::blake2b_256(&reveal)))).unwrap()).bind(state).bind(vec![7u8;32]).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO kcc20_holders(covenant_id,owner_identifier,identifier_type,amount_total,utxo_count,is_minter,last_change_ms) VALUES($1,$2,0,17,1,false,9000)").bind(vec![0x66u8;32]).bind(vec![0x55u8;32]).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT shadow_v2.finish_step($1,$2,0)").bind(epoch).bind(plan).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')").bind(epoch).bind(plan).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(&mut *tx).await.unwrap();tx.commit().await.unwrap();
    constructor
}

// Exercise the real serving replay functions with the actual history write set.
// A rollback-only transaction temporarily replaces coordination with a serving
// bank, reverses this completion to its preimage, then replays its ordered pages.
async fn verify_history_serving_delta(pool:&PgPool,plan:i64) {
    let rows:Vec<Value>=sqlx::query_scalar("SELECT to_jsonb(u) FROM shadow_v2.undo u WHERE plan_id=$1 ORDER BY id").bind(plan).fetch_all(pool).await.unwrap();
    assert!(!rows.is_empty());
    let mut tx=pool.begin().await.unwrap();
    let snapshot=history_public_snapshot(&mut tx).await;
    sqlx::raw_sql("ALTER SCHEMA shadow_v2 RENAME TO history_test_source").execute(&mut *tx).await.unwrap();
    for migration in [include_str!("../shadow-migrations/004_serving_bank.sql"),include_str!("../shadow-migrations/005_serving_pages.sql"),include_str!("../shadow-migrations/008_serving_replay_role.sql")] {
        sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("INSERT INTO serving_v2.bank(bank,instance_id,network,decoder_revision,checkpoint_hash,build_epoch) VALUES('a','00000000-0000-0000-0000-000000000001','testnet-10','fixture',$1,1)").bind(vec![0u8;32]).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT set_config('serving_v2.epoch','1',true)").execute(&mut *tx).await.unwrap();
    for row in rows.iter().rev() {
        sqlx::query("SELECT serving_v2.apply_row($1,nullif($2::jsonb,'null'),nullif($3::jsonb,'null'))")
            .bind(row["table_name"].as_str().unwrap()).bind(&row["after_row"]).bind(&row["before_row"]).execute(&mut *tx).await.unwrap();
    }
    for page in rows.chunks(128) {
        sqlx::query("SELECT serving_v2.apply_page($1)").bind(json!(page)).execute(&mut *tx).await.unwrap();
    }
    assert_eq!(snapshot,history_public_snapshot(&mut tx).await,"serving must reproduce every history mutation exactly");
    let cursor:i64=sqlx::query_scalar("SELECT delta_cursor FROM serving_v2.bank").fetch_one(&mut *tx).await.unwrap();
    assert_eq!(Some(cursor),rows.last().unwrap()["id"].as_i64());
    tx.rollback().await.unwrap();
}
async fn history_public_snapshot(tx:&mut sqlx::Transaction<'_,sqlx::Postgres>)->Vec<(String,Value)> {
    let tables:Vec<String>=sqlx::query_scalar("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename<>'_sqlx_migrations' ORDER BY tablename").fetch_all(&mut **tx).await.unwrap();
    let mut result=Vec::new();
    for table in tables {
        let quoted=table.replace('"',"\"\"");
        let rows:Value=sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]') FROM public.\"{quoted}\" t"))).fetch_one(&mut **tx).await.unwrap();
        result.push((table,rows));
    }
    result
}

#[sqlx::test(migrations = "./migrations")]
async fn history_native_full_burn_preserves_scope_and_reorg_balance(pool:PgPool) {
    history_spent_case(pool,true,None,true,true,"burn").await;
}
#[sqlx::test(migrations = "./migrations")]
async fn history_native_first_spend_initializes_only_authenticated_state(pool:PgPool) {
    history_spent_case(pool,true,None,true,false,"null_state").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn history_cached_plain_parent_unblocks_preparation_without_importing_parent(pool: PgPool) {
    let parent:RestTransaction=serde_json::from_str(include_str!("../../tn12-indexer-crawl/tests/fixtures/pruned_funding_parent.json")).unwrap();
    let parent=tn12_indexer_core::authenticated_parent_body(&parent).unwrap();
    pending_plain_funding_with_reference(&pool,Some((parent.transaction_id.clone(),"4".into()))).await;
    let (writer,job,lease,sequence)=claim_history_fixture(&pool).await;
    sqlx::raw_sql(include_str!("../shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_none());
    sqlx::query("INSERT INTO shadow_v2.history_parent_bodies(txid,body,source) VALUES($1,$2,'test')").bind(hex::decode(&parent.transaction_id).unwrap()).bind(json!(parent)).execute(&pool).await.unwrap();
    let (proof,affected,epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
    assert_eq!(proof["evidence"]["parents"][0]["is_accepted"],false);
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)").bind(job).bind(lease).bind(proof).bind(affected).bind(epoch).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();tx.commit().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1").bind(job).fetch_one(&pool).await.unwrap(),1);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM covenant_utxos WHERE txid=$1").bind(hex::decode(&parent.transaction_id).unwrap()).fetch_one(&pool).await.unwrap(),0,"no parent output, including covenant siblings, may be imported");
}

#[sqlx::test(migrations = "./migrations")]
async fn history_cache_does_not_authorize_unverified_parent_or_covenant_import(pool: PgPool) {
    let parent:RestTransaction=serde_json::from_str(include_str!("../../tn12-indexer-crawl/tests/fixtures/pruned_funding_parent.json")).unwrap();
    let parent=tn12_indexer_core::authenticated_parent_body(&parent).unwrap();
    pending_plain_funding_with_reference(&pool,Some((parent.transaction_id.clone(),"0".into()))).await;
    let (writer,job,lease,sequence)=claim_history_fixture(&pool).await;
    sqlx::raw_sql(include_str!("../shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.history_parent_bodies(txid,body,source) VALUES($1,$2,'test')").bind(hex::decode(&parent.transaction_id).unwrap()).bind(json!(parent)).execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_none(),"covenant parent still requires lineage");
    sqlx::query("UPDATE shadow_v2.history_parent_bodies SET body=jsonb_set(body,'{outputs,4,amount}','1')").execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap_err().to_string().contains("commitment mismatch"));
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
}

// Real public TN10 bodies; acceptance coordinates below are synthetic isolated
// fixtures. No fixture RPC response is treated as live acceptance evidence.
async fn missing_covenant_history_fixture(pool: &PgPool) -> (PgPersister,i64,i64,i64,RestTransaction) {
    let fixture:Value=serde_json::from_str(include_str!("fixtures/history-covenant-parent.json")).unwrap();
    let mut child:RestTransaction=serde_json::from_value(fixture["child"].clone()).unwrap();
    child.accepting_block_blue_score=Some(2);
    child.accepting_block_time=Some(1002);
    let parents:Vec<RestTransaction>=serde_json::from_value(fixture["parents"].clone()).unwrap();
    let parent=parents.iter().find(|p|p.transaction_id==child.inputs[0].previous_outpoint_hash).unwrap();
    let vout=child.inputs[0].previous_outpoint_index.parse::<usize>().unwrap();
    let output=&parent.outputs[vout];
    let reveal=tn12_indexer_db::persist::extract_last_push(&hex::decode(&child.inputs[0].signature_script).unwrap()).unwrap();
    let registry=tn12_indexer_decoder::default_registry();
    assert!(registry.find_for_reveal(&reveal).is_none(), "generic fixture matched {}", registry.find_for_reveal(&reveal).map(|d| d.name()).unwrap_or("none"));
    for decoder in registry.iter() { assert!(decoder.unsupported_reveal_reason(&reveal).is_none(), "generic fixture rejected by {}: {:?}", decoder.name(),decoder.unsupported_reveal_reason(&reveal)); }
    let family=hex::decode(output.canonical_covenant_id().unwrap()).unwrap();
    let script=hex::decode(&output.script_public_key).unwrap();
    sqlx::query("INSERT INTO blocks(hash,blue_score,timestamp_ms,daa_score,parent_hashes,is_chain_block,indexed_at_ms) VALUES($1,1,1001,0,ARRAY[]::bytea[],true,1001)").bind(vec![55u8;32]).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms,classification_kind,classification_status) VALUES($1,'fixture',0,$2,$3,0,$4,1001,'unknown','unmatched')")
        .bind(family).bind(tn12_indexer_core::p2sh_script_hash(&script).unwrap().to_vec()).bind(vec![56u8;32]).bind(vec![55u8;32]).execute(pool).await.unwrap();
    let (epoch,plan)=identity_plan(pool,&[child.clone()]).await;
    let writer=PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch,plan,0).await.unwrap();
    for c in ["ingestor","projection"] {sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)").bind(epoch).bind(plan).bind(c).execute(pool).await.unwrap();}
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))").bind(epoch).bind(plan).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)").bind(epoch).bind(plan).execute(pool).await.unwrap();
    let (writer,job,lease,sequence)=claim_history_fixture(pool).await;
    sqlx::raw_sql(include_str!("../shadow-migrations/018_history_parent_evidence.sql")).execute(pool).await.unwrap();
    for parent in parents {
        let parent=tn12_indexer_core::authenticated_parent_body(&parent).unwrap();
        sqlx::query("INSERT INTO shadow_v2.history_parent_bodies(txid,body,source) VALUES($1,$2,'test')")
            .bind(hex::decode(&parent.transaction_id).unwrap()).bind(json!(parent)).execute(pool).await.unwrap();
    }
    (writer,job,lease,sequence,child)
}

#[sqlx::test(migrations = "./migrations")]
async fn history_accepted_spend_uses_parent_proof_without_inventing_parent_state(pool:PgPool) {
    historical_input_case(pool, None).await;
}

async fn historical_input_case(pool:PgPool, fee_case: Option<&str>) {
    let (writer,job,lease,sequence,child)=missing_covenant_history_fixture(&pool).await;
    let (proof,affected,epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().expect("cached covenant parent is sufficient for existing generic family input");
    assert_eq!(proof["evidence"]["covenantParents"].as_array().unwrap().len(),1);
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)").bind(job).bind(lease).bind(proof).bind(affected).bind(epoch).execute(&pool).await.unwrap();
    if let Some(case) = fee_case { install_history_fee_fixture(&pool, &child, case).await; }
    let before=independent_history_state(&pool).await;
    if matches!(fee_case, Some("amount" | "market" | "action" | "party")) {
        let mut tx=pool.begin().await.unwrap();
        let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
        assert!(format!("{error:#}").contains("fee owner trade"), "{error:#}");
        tx.rollback().await.unwrap();assert_eq!(before,independent_history_state(&pool).await);return;
    }
    for commit in [false,true] {
        let mut tx=pool.begin().await.unwrap();
        let (epoch,plan)=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap().unwrap();
        writer.finish_history_job_in(&mut tx,job,epoch,plan).await.unwrap();
        if commit {tx.commit().await.unwrap();verify_history_serving_delta(&pool,plan).await;}
        else {tx.rollback().await.unwrap();assert_eq!(before,independent_history_state(&pool).await);}
    }
    if fee_case.is_some() {
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM kcc20_fee_owner_trades").fetch_one(&pool).await.unwrap(),2);
    }
    let parent=hex::decode(&child.inputs[0].previous_outpoint_hash).unwrap();
    let invented:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM covenant_utxos WHERE txid=$1),(SELECT count(*) FROM covenant_actions WHERE txid=$1),(SELECT count(*) FROM shadow_v2.acceptance_events WHERE txid=$1)").bind(parent).fetch_one(&pool).await.unwrap();
    assert_eq!(invented,(0,0,0));
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM indexer_deferred_decodes WHERE sequence=$1").bind(sequence).fetch_one(&pool).await.unwrap(),"resolved");
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM covenant_actions WHERE txid=$1 AND action='deploy' AND covenant_id=decode('a1d9fd1347128011ad0036b077949d63274d5d3b8ac8351776c30c945ef2c2fb','hex')").bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap(),0,"input family is continuation, never fabricated genesis");
    let mut retry=pool.begin().await.unwrap();
    assert!(writer.apply_history_job_in(&mut retry,job,"writer").await.unwrap().is_none());
    retry.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn history_covenant_parent_changed_after_preparation_is_rejected(pool:PgPool) {
    let (writer,job,lease,sequence,child)=missing_covenant_history_fixture(&pool).await;
    let (proof,affected,epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)").bind(job).bind(lease).bind(proof).bind(affected).bind(epoch).execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_parent_bodies SET body=jsonb_set(body,'{outputs,2,amount}','1') WHERE txid=$1").bind(hex::decode(&child.inputs[0].previous_outpoint_hash).unwrap()).execute(&pool).await.unwrap();
    let before=independent_history_state(&pool).await;
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(format!("{error:#}").contains("commitment mismatch"),"{error:#}");
    tx.rollback().await.unwrap();assert_eq!(before,independent_history_state(&pool).await);
}

#[sqlx::test(migrations = "./migrations")]
async fn history_covenant_parent_does_not_override_removed_child_acceptance(pool:PgPool) {
    let (writer,_,_,sequence,child)=missing_covenant_history_fixture(&pool).await;
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,block_hash) SELECT max(id),100,'removed',$1 FROM shadow_v2.plans")
        .bind(hex::decode(child.accepting_block_hash.unwrap()).unwrap()).execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_none());
}


// Synthetic authenticated action projection injected into a real guarded history
// transaction. Exercise the audit, rollback and serving-copy path, not signatures.
async fn install_history_fee_fixture(pool:&PgPool, child:&RestTransaction, variant:&str) {
    let args=json!({"feePolicyVersion":"1","feePolicy":{},"feeTrades":[{
        "canonicalTokenId":"33".repeat(32),"side":"buy","maker":"11".repeat(32),
        "taker":"22".repeat(32),"makerScheme":0,"takerScheme":0,"amount":"5",
        "unitPriceSompi":"100","priceSompi":"500","inputIndex":0,"buyerOutputIndex":0,
        "orderId":format!("{}:{}",child.inputs[0].previous_outpoint_hash,child.inputs[0].previous_outpoint_index)
    }]});
    let rows=include_str!("../src/persist/queries/fee_owner_trade_rows.sql")
        .replace("$1","source.covenant_id").replace("$2","source.txid").replace("$3","source.block_hash")
        .replace("$4","(source.inputs->'previousOutpoint'->>'hash')")
        .replace("$5","(source.inputs->'previousOutpoint'->>'index')");
    let tamper=match variant {
        "amount" => "UPDATE kcc20_fee_owner_trades SET amount='999';",
        "market" => "UPDATE kcc20_fee_owner_trades SET market_id=repeat('ff',32);",
        "action" => "UPDATE covenant_actions SET entrypoint='cancelAsk' WHERE id=source.id;",
        "party" => "UPDATE kcc20_fee_owner_trades SET owner=repeat('ff',32) WHERE party='maker';",
        _ => "",
    };
    // The source action is final when the obligation resolves. Inject its
    // materialization before the guarded history audit, in the same transaction.
    let sql=format!("CREATE FUNCTION history_fee_fixture() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE source covenant_actions; BEGIN \
        SELECT * INTO STRICT source FROM covenant_actions WHERE txid=NEW.txid AND action='spend' ORDER BY id LIMIT 1; \
        UPDATE covenant_actions SET entrypoint='buyAsks',decoded_args='{args}'::jsonb WHERE id=source.id; \
        INSERT INTO kcc20_fee_owner_trades {rows}; {tamper} RETURN NULL; END $$; \
        CREATE TRIGGER history_fee_fixture AFTER UPDATE OF status ON indexer_deferred_decodes FOR EACH ROW \
        WHEN (NEW.status='resolved' AND OLD.status='pending') EXECUTE FUNCTION history_fee_fixture()");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(pool).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn history_fee_owner_rows_match_source_and_survive_serving_replay(pool:PgPool) { historical_input_case(pool,Some("valid")).await; }
#[sqlx::test(migrations = "./migrations")]
async fn history_fee_owner_wrong_amount_rolls_back(pool:PgPool) { historical_input_case(pool,Some("amount")).await; }
#[sqlx::test(migrations = "./migrations")]
async fn history_fee_owner_wrong_market_rolls_back(pool:PgPool) { historical_input_case(pool,Some("market")).await; }

#[sqlx::test(migrations = "./migrations")]
async fn history_covenant_input_wrong_opening_rejected(pool:PgPool) {
    let (writer,_,_,sequence,_)=missing_covenant_history_fixture(&pool).await;
    let mut tx=pool.begin().await.unwrap();
    // Corrupt only disposable source evidence, retaining its original parent.
    sqlx::query("SET LOCAL session_replication_role=replica").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE indexer_deferred_decodes SET raw_transaction=jsonb_set(raw_transaction,'{inputs,0,signature_script}','\"0151\"'::jsonb) WHERE sequence=$1").bind(sequence).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let error=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap_err();
    assert!(format!("{error:#}").contains("opening mismatch"),"{error:#}");
}

#[sqlx::test(migrations = "./migrations")]
async fn history_fee_owner_wrong_source_action_rolls_back(pool:PgPool) { historical_input_case(pool,Some("action")).await; }
#[sqlx::test(migrations = "./migrations")]
async fn history_fee_owner_wrong_party_owner_rolls_back(pool:PgPool) { historical_input_case(pool,Some("party")).await; }

#[sqlx::test(migrations = "./migrations")]
async fn history_virtual_family_change_after_preparation_rejects(pool:PgPool) {
    let (writer,job,lease,sequence,_)=missing_covenant_history_fixture(&pool).await;
    let (proof,affected,epoch)=writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().unwrap();
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)").bind(job).bind(lease).bind(proof).bind(affected).bind(epoch).execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role=replica").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE covenants SET address='changed'").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let before=independent_history_state(&pool).await;
    let mut tx=pool.begin().await.unwrap();
    let error=writer.apply_history_job_in(&mut tx,job,"writer").await.unwrap_err();
    assert!(format!("{error:#}").contains("affected state"),"{error:#}");
    tx.rollback().await.unwrap();assert_eq!(before,independent_history_state(&pool).await);
}

#[sqlx::test(migrations = "./migrations")]
async fn history_virtual_only_family_still_waits_for_prior_obligation(pool:PgPool) {
    let (writer,_,_,sequence,child)=missing_covenant_history_fixture(&pool).await;
    let mut tx=pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role=replica").execute(&mut *tx).await.unwrap();
    let family:Vec<u8>=sqlx::query_scalar("SELECT covenant_id FROM covenants LIMIT 1").fetch_one(&mut *tx).await.unwrap();
    let mut raw=json!(child);raw["outputs"]=json!([]);
    let cached:Value=sqlx::query_scalar("SELECT body FROM shadow_v2.history_parent_bodies WHERE txid=decode($1,'hex')").bind(raw["inputs"][0]["previous_outpoint_hash"].as_str().unwrap()).fetch_one(&mut *tx).await.unwrap();
    raw["inputs"][0]["previous_outpoint_script"]=cached["outputs"][2]["script_public_key"].clone();
    // Full burn: the parent family is absent from both stored UTXOs and outputs.
    sqlx::query("UPDATE indexer_deferred_decodes SET raw_transaction=$2,covenant_ids=ARRAY[]::bytea[] WHERE sequence=$1").bind(sequence).bind(raw).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO indexer_deferred_decodes(sequence,txid,block_hash,blue_score,status,reason,raw_transaction,covenant_ids) SELECT $1-1,decode(repeat('ff',32),'hex'),block_hash,blue_score,'pending','identity_dependency:earlier','{}',ARRAY[$2::bytea] FROM indexer_deferred_decodes WHERE sequence=$1")
        .bind(sequence).bind(family).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    assert!(writer.prepare_history_job(sequence,tn12_indexer_decoder::revision()).await.unwrap().is_none());
}
