//! Synthetic fixture parity and atomic cursor tests on the real persistence path.
use serde_json::{json, Value};
use sqlx::{ConnectOptions, PgPool};
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, Persister, PgPersister, ShadowEvidenceCompactionOptions};

async fn state(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT jsonb_build_object('utxos',COALESCE((SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u),'[]'::jsonb),'covenants',COALESCE((SELECT jsonb_agg(to_jsonb(c) ORDER BY covenant_id) FROM covenants c),'[]'::jsonb))")
        .fetch_one(pool).await.unwrap()
}

async fn deferred_coverage(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT COALESCE(jsonb_agg(to_jsonb(d) ORDER BY sequence),'[]'::jsonb) FROM indexer_deferred_decodes d")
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
    let expected_coverage = deferred_coverage(&pool).await;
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
    assert_eq!(
        deferred_coverage(&pool).await,
        expected_coverage,
        "guarded scalar shadow application must preserve deferred coverage"
    );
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
    let mut parent = identity_body(1, None);
    parent.version = 0;
    parent.subnetwork_id = "0100000000000000000000000000000000000000".into();
    parent.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let mut child = identity_body(2, Some(1));
    child.inputs[0].previous_outpoint_script = None;
    let (epoch, plan) = identity_plan(pool, &[parent, child.clone()]).await;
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
    let step = writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .unwrap();
    (child, step)
}

async fn install_authenticated_plain_output_facts(pool: &PgPool) {
    sqlx::raw_sql(include_str!("../shadow-migrations/004_authenticated_plain_outputs.sql"))
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000042') ON CONFLICT DO NOTHING")
        .execute(pool)
        .await
        .unwrap();
}

async fn install_unrelated_evidence_compaction(pool: &PgPool) {
    install_authenticated_plain_output_facts(pool).await;
    sqlx::raw_sql(include_str!("../shadow-migrations/005_unrelated_evidence_compaction.sql"))
        .execute(pool)
        .await
        .unwrap();
}

async fn completed_plain_parent(pool: &PgPool) -> (RestTransaction, RestTransaction, i64) {
    let mut root = identity_body(1, None);
    root.version = 0;
    root.subnetwork_id = "0100000000000000000000000000000000000000".into();
    root.accepting_block_hash = Some("01".repeat(32));
    root.accepting_block_blue_score = Some(1);
    root.accepting_block_time = Some(1001);
    root.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));

    let mut parent = identity_body(2, Some(1));
    parent.version = 0;
    parent.subnetwork_id = "00".repeat(20);
    parent.accepting_block_hash = root.accepting_block_hash.clone();
    parent.accepting_block_blue_score = root.accepting_block_blue_score;
    parent.accepting_block_time = root.accepting_block_time;
    parent.outputs[0].script_public_key = root.outputs[0].script_public_key.clone();
    parent.inputs[0].previous_outpoint_script = Some(root.outputs[0].script_public_key.clone());
    parent.inputs[0].signature_script = format!("41{}", "11".repeat(65));
    parent.inputs[0].sig_op_count = "1".into();

    let (epoch, plan) = identity_plan(pool, &[root.clone(), parent.clone()]).await;
    install_unrelated_evidence_compaction(pool).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(epoch, plan, 1).await.unwrap(), 1);
    finish_repair_fixture(pool, epoch, plan).await;
    (root, parent, plan)
}

async fn retire_plain_funding_step(pool: &PgPool, plan: i64, cursor: i64, score: i64) {
    // Test-only simulation of a future retention operation. This does not add,
    // invoke, or authorize evidence retirement in production.
    sqlx::raw_sql(include_str!("../../../scripts/hetzner/retention.sql"))
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.plans SET created_at=clock_timestamp()-interval '8 days'")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.retention_floor SET plan_id=$1,blue_score=$2")
        .bind(plan)
        .bind(score)
        .execute(pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL shadow_v2.retire_unrelated='on'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=$2")
        .bind(plan)
        .bind(cursor)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn pending_fact_backed_funding(
    pool: &PgPool,
    conflicting_amount: Option<u64>,
) -> (RestTransaction, i64) {
    let mut root = identity_body(1, None);
    root.version = 0;
    root.subnetwork_id = "0100000000000000000000000000000000000000".into();
    root.accepting_block_hash = Some("01".repeat(32));
    root.accepting_block_blue_score = Some(1);
    root.accepting_block_time = Some(1001);
    root.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));

    let mut parent = identity_body(2, Some(1));
    parent.version = 0;
    parent.subnetwork_id = "00".repeat(20);
    parent.accepting_block_hash = root.accepting_block_hash.clone();
    parent.accepting_block_blue_score = root.accepting_block_blue_score;
    parent.accepting_block_time = root.accepting_block_time;
    parent.outputs[0].script_public_key = root.outputs[0].script_public_key.clone();
    parent.inputs[0].previous_outpoint_script = Some(root.outputs[0].script_public_key.clone());
    parent.inputs[0].signature_script = format!("41{}", "11".repeat(65));
    parent.inputs[0].sig_op_count = "1".into();

    let mut child = identity_body(3, Some(2));
    child.accepting_block_hash = root.accepting_block_hash.clone();
    child.accepting_block_blue_score = root.accepting_block_blue_score;
    child.accepting_block_time = root.accepting_block_time;
    child.inputs[0].previous_outpoint_script = None;
    child.inputs[0].previous_outpoint_amount = conflicting_amount;
    child.inputs[0].previous_outpoint_address = None;

    let (epoch, plan) = identity_plan(pool, &[root, parent, child.clone()]).await;
    install_authenticated_plain_output_facts(pool).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(epoch, plan, 1).await.unwrap(), 1);
    writer.apply_shadow_step(epoch, plan, 2).await.unwrap();
    finish_repair_fixture(pool, epoch, plan).await;
    (child, plan)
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
async fn authenticated_plain_fact_repairs_relevant_child_after_parent_retirement(pool: PgPool) {
    let (child, plan) = pending_fact_backed_funding(&pool, None).await;
    retire_plain_funding_step(&pool, plan, 1, 20).await;
    let writer = PgPersister::new(pool.clone());
    let step = writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .unwrap();
    assert_eq!(
        step["evidence"]["parents"],
        json!([]),
        "a fact hydrates input metadata but never synthesizes a parent proof"
    );
    let (epoch, repair) = funding_repair_plan(&pool, step).await;
    writer.apply_shadow_step(epoch, repair, 0).await.unwrap();
    assert!(writer.has_utxo(&child.transaction_id, 0).await.unwrap());
    assert!(
        !writer.has_utxo(&hex::encode([2u8; 32]), 0).await.unwrap(),
        "fact-backed repair does not materialize the ordinary funding parent"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn reaccepted_authenticated_plain_fact_repairs_relevant_child_after_retirement(pool: PgPool) {
    let (mut child, original) = pending_fact_backed_funding(&pool, None).await;
    let root_evidence: Value = sqlx::query_scalar(
        "SELECT evidence FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=0",
    )
    .bind(original)
    .fetch_one(&pool)
    .await
    .unwrap();
    let parent_evidence: Value = sqlx::query_scalar(
        "SELECT evidence FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1",
    )
    .bind(original)
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut root: RestTransaction = serde_json::from_value(root_evidence).unwrap();
    let mut parent: RestTransaction = serde_json::from_value(parent_evidence).unwrap();
    for body in [&mut root, &mut parent, &mut child] {
        body.accepting_block_hash = Some("09".repeat(32));
        body.accepting_block_blue_score = Some(9);
        body.accepting_block_time = Some(1009);
    }
    let writer = PgPersister::new(pool.clone());
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('reaccept-fact-funding')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let reaccepted: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,9,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control",
    )
    .bind(epoch)
    .bind(vec![9u8; 32])
    .bind(json!([
        {"kind":"remove","evidence":{"hash":"01".repeat(32)}},
        {"kind":"anchor","evidence":{"hash":"09".repeat(32),"score":9,"time":1009,"daa":9,"parents":[]}},
        {"kind":"apply","evidence":root},
        {"kind":"apply","evidence":parent},
        {"kind":"apply","evidence":child.clone()}
    ]))
    .fetch_one(&pool)
    .await
    .unwrap();
    writer.apply_shadow_step(epoch, reaccepted, 0).await.unwrap();
    writer.apply_shadow_step(epoch, reaccepted, 1).await.unwrap();
    writer.apply_shadow_step(epoch, reaccepted, 2).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, reaccepted, 3)
            .await
            .unwrap(),
        1
    );
    writer.apply_shadow_step(epoch, reaccepted, 4).await.unwrap();
    finish_repair_fixture(&pool, epoch, reaccepted).await;
    retire_plain_funding_step(&pool, reaccepted, 3, 9).await;

    let step = writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .unwrap();
    assert_eq!(step["evidence"]["parents"], json!([]));
    let (epoch, repair) = funding_repair_plan(&pool, step).await;
    writer.apply_shadow_step(epoch, repair, 0).await.unwrap();
    assert!(writer.has_utxo(&child.transaction_id, 0).await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn authenticated_plain_fact_keeps_wrong_network_parent_pruned(pool: PgPool) {
    let (child, plan) = pending_fact_backed_funding(&pool, None).await;
    retire_plain_funding_step(&pool, plan, 1, 20).await;
    sqlx::query("UPDATE shadow_v2.identity SET network='wrong-network'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        PgPersister::new(pool.clone())
            .inspect_shadow_identity_repair(&child.transaction_id)
            .await
            .unwrap(),
        Some(
            tn12_indexer_db::persist::ShadowIdentityRepairReadiness::PrunedEvidence {
                reason: "canonical_parent_step_retired"
            }
        )
    ));
}

#[sqlx::test(migrations = "./migrations")]
async fn authenticated_plain_fact_rejects_conflicting_relevant_input(pool: PgPool) {
    let (child, plan) = pending_fact_backed_funding(&pool, Some(2)).await;
    retire_plain_funding_step(&pool, plan, 1, 20).await;
    let writer = PgPersister::new(pool.clone());
    assert!(
        writer
            .inspect_shadow_identity_repair(&child.transaction_id)
            .await
            .is_err(),
        "an authenticated fact must reject, not overwrite, conflicting source metadata"
    );
    let status: String = sqlx::query_scalar(
        "SELECT status FROM indexer_deferred_decodes WHERE txid=$1 AND status='pending'",
    )
    .bind(hex::decode(&child.transaction_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "pending");
}

#[sqlx::test(migrations = "./migrations")]
async fn unrelated_compaction_dry_run_preserves_future_recovery_and_child_undo(pool: PgPool) {
    let (_, parent, plan) = completed_plain_parent(&pool).await;
    let writer = PgPersister::new(pool.clone());
    let before_state = state(&pool).await;
    let before_deferred: i64 = sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap();
    let dry_run = writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions::default()).await.unwrap();
    assert_eq!(dry_run.status, "dry_run");
    assert_eq!((dry_run.eligible, dry_run.retired), (1, 0));
    assert!(dry_run.logical_bytes > dry_run.archive_bytes);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1").bind(plan).fetch_one(&pool).await.unwrap(), 1);
    let before_undo: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1 AND cursor=1 AND table_name='blocks'").bind(plan).fetch_one(&pool).await.unwrap();
    assert!(before_undo > 0);
    assert!(sqlx::query_scalar::<_,Value>("SELECT shadow_v2.compact_unrelated_evidence(1,true)").fetch_one(&pool).await.is_err(), "direct SQL apply is hard-disabled");
    assert!(writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions { limit: 1, apply: true }).await.is_err(), "Rust apply is hard-disabled before any database write");

    let mut reader = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY").execute(&mut *reader).await.unwrap();
    let reader_before: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1").bind(plan).fetch_one(&mut *reader).await.unwrap();
    assert_eq!(reader_before, 1);
    let sampled = writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions { limit: 1, apply: false }).await.unwrap();
    assert_eq!((sampled.status.as_str(), sampled.retired), ("dry_run", 0));
    let reader_after: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1").bind(plan).fetch_one(&mut *reader).await.unwrap();
    assert_eq!(reader_after, 1, "a concurrent reader sees one complete snapshot");
    reader.commit().await.unwrap();

    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.unrelated_evidence_compactions").fetch_one(&pool).await.unwrap(), 0);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1").bind(plan).fetch_one(&pool).await.unwrap(), 1);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1 AND cursor=1 AND table_name='blocks'").bind(plan).fetch_one(&pool).await.unwrap(), before_undo);
    assert_eq!(state(&pool).await, before_state);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'").fetch_one(&pool).await.unwrap(), before_deferred);

    let mut child = identity_body(3, Some(2));
    child.accepting_block_hash = Some("03".repeat(32));
    child.accepting_block_blue_score = Some(3);
    child.accepting_block_time = Some(1003);
    child.inputs[0].previous_outpoint_script = None;
    child.inputs[0].previous_outpoint_amount = None;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('future-fact-spend')").fetch_one(&pool).await.unwrap();
    let child_plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,3,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![3u8;32]).bind(json!([{"kind":"apply","evidence":child.clone()}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, child_plan, 0).await.unwrap();
    finish_repair_fixture(&pool, epoch, child_plan).await;
    let repair = writer.prepare_shadow_funding_repair(&child.transaction_id).await.unwrap();
    assert_ne!(repair["evidence"]["parents"], json!([]), "retained parent evidence precedes fact-only fallback");
    let (epoch, repair_plan) = funding_repair_plan(&pool, repair).await;
    writer.apply_shadow_step(epoch, repair_plan, 0).await.unwrap();
    finish_repair_fixture(&pool, epoch, repair_plan).await;
    assert!(writer.has_utxo(&child.transaction_id, 0).await.unwrap());

    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('future-fact-child-undo')").fetch_one(&pool).await.unwrap();
    let undo_plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,4,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![4u8;32]).bind(json!([{"kind":"remove","evidence":{"hash":child.accepting_block_hash}}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, undo_plan, 0).await.unwrap();
    assert!(!writer.has_utxo(&child.transaction_id, 0).await.unwrap(), "ordinary child undo remains available");
}

#[sqlx::test(migrations = "./migrations")]
async fn unrelated_compaction_rejects_missing_facts_and_pending_recovery(pool: PgPool) {
    let mut no_fact = identity_body(7, None);
    no_fact.version = 0;
    no_fact.subnetwork_id = "0100000000000000000000000000000000000000".into();
    no_fact.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
    let (epoch, plan) = identity_plan(&pool, &[no_fact]).await;
    install_unrelated_evidence_compaction(&pool).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    finish_repair_fixture(&pool, epoch, plan).await;
    assert_eq!(writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions::default()).await.unwrap().eligible, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn unrelated_compaction_rejects_pending_recovery_and_active_plan(pool: PgPool) {
    let (child, plan) = pending_fact_backed_funding(&pool, None).await;
    sqlx::raw_sql(include_str!("../shadow-migrations/005_unrelated_evidence_compaction.sql")).execute(&pool).await.unwrap();
    let writer = PgPersister::new(pool.clone());
    assert_eq!(writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions::default()).await.unwrap().eligible, 0, "pending child retains parent evidence");
    assert!(writer.prepare_shadow_funding_repair(&child.transaction_id).await.is_ok());
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('active-compaction-plan')").fetch_one(&pool).await.unwrap();
    let active: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],$2) FROM shadow_v2.control")
        .bind(epoch).bind(json!([{"kind":"funding_repair","evidence":{"body":{},"parents":[{"transaction_id":child.transaction_id}]}}])).fetch_one(&pool).await.unwrap();
    let report = writer.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions::default()).await.unwrap();
    assert_eq!(report.status, "busy");
    assert_eq!(sqlx::query_scalar::<_,Option<i64>>("SELECT active_plan FROM shadow_v2.control").fetch_one(&pool).await.unwrap(), Some(active));
}

#[sqlx::test(migrations = "./migrations")]
async fn unrelated_compaction_dry_run_allows_reorg_reaccept_and_restart(pool: PgPool) {
    let (root, parent, plan) = completed_plain_parent(&pool).await;
    let writer = PgPersister::new(pool.clone());
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('compacted-reorg')").fetch_one(&pool).await.unwrap();
    let reorg: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,4,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![4u8;32]).bind(json!([{"kind":"remove","evidence":{"hash":parent.accepting_block_hash}}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, reorg, 0).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=1").bind(plan).fetch_one(&pool).await.unwrap(), 1, "ordinary reorg retains source evidence");
    finish_repair_fixture(&pool, epoch, reorg).await;

    let mut root_again = root.clone();
    root_again.accepting_block_hash = Some("09".repeat(32));
    root_again.accepting_block_blue_score = Some(9);
    root_again.accepting_block_time = Some(1009);
    let mut parent_again = parent.clone();
    parent_again.accepting_block_hash = root_again.accepting_block_hash.clone();
    parent_again.accepting_block_blue_score = root_again.accepting_block_blue_score;
    parent_again.accepting_block_time = root_again.accepting_block_time;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('compacted-reaccept')").fetch_one(&pool).await.unwrap();
    let reaccept: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,9,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![9u8;32]).bind(json!([{"kind":"apply","evidence":root_again},{"kind":"apply","evidence":parent_again}])).fetch_one(&pool).await.unwrap();
    writer.apply_shadow_step(epoch, reaccept, 0).await.unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(epoch, reaccept, 1).await.unwrap(), 1);
    finish_repair_fixture(&pool, epoch, reaccept).await;

    let restarted = PgPersister::new(pool.clone());
    let report = restarted.compact_shadow_unrelated_evidence(ShadowEvidenceCompactionOptions::default()).await.unwrap();
    assert_eq!((report.status.as_str(), report.retired), ("dry_run", 0));
    assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events WHERE plan_id=$1 AND cursor=1 AND kind='accepted')").bind(reaccept).fetch_one(&pool).await.unwrap(), "restart sees reaccepted canonical evidence");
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
    let (epoch, plan) = identity_plan(&pool, &[parent, root.clone(), descendant.clone()]).await;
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
    let (epoch, plan) = identity_plan(&pool, &[parent.clone(), funding, child.clone()]).await;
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
    assert_eq!(retry, ("pending".into(), 1, true, true));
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
        identity_plan(&pool, &[unresolved.clone(), funding, repairable.clone()]).await;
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
async fn repair_schedule_contention_returns_without_changing_canonical_evidence(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    let writer = PgPersister::new(pool.clone());
    let sequence: i64 = sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    assert!(writer.record_shadow_identity_repair_retry(sequence, "initial").await.unwrap());
    sqlx::query("UPDATE shadow_v2.identity_repair_schedule SET next_retry_at_ms=0")
        .execute(&pool).await.unwrap();
    let before = deferred_coverage(&pool).await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1 FOR UPDATE")
        .bind(sequence).fetch_one(&mut *blocker).await.unwrap();
    for pruned in [false, true] {
        let attempt = async {
            if pruned { writer.mark_shadow_identity_repair_pruned(sequence, "fixture").await }
            else { writer.record_shadow_identity_repair_retry(sequence, "fixture").await }
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(4), attempt)
            .await.expect("scheduler write must not hang behind a locked row");
        assert!(format!("{:#}", result.unwrap_err()).contains("lock timeout"));
    }
    blocker.rollback().await.unwrap();
    assert_eq!(deferred_coverage(&pool).await, before);
    let schedule: (i64, bool) = sqlx::query_as("SELECT attempts,pruned_at_ms IS NULL FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1")
        .bind(sequence).fetch_one(&pool).await.unwrap();
    assert_eq!(schedule, (1, true));
    assert!(writer.record_shadow_identity_repair_retry(sequence, "after_release").await.unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn identity_repair_retry_budget_is_finite_and_decoder_revision_rearms_it(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    let writer = PgPersister::new(pool.clone());
    let sequence: i64 = sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    for _ in 0..12 {
        assert!(writer.record_shadow_identity_repair_retry(sequence, "still_missing").await.unwrap());
        sqlx::query("UPDATE shadow_v2.identity_repair_schedule SET next_retry_at_ms=0 WHERE deferred_sequence=$1")
            .bind(sequence).execute(&pool).await.unwrap();
    }
    assert!(!writer.record_shadow_identity_repair_retry(sequence, "budget_exhausted").await.unwrap());
    let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1")
        .bind(sequence).fetch_one(&pool).await.unwrap();
    assert_eq!(attempts, 12);
    sqlx::query("UPDATE shadow_v2.identity_repair_schedule SET last_attempt_revision='older-decoder' WHERE deferred_sequence=$1")
        .bind(sequence).execute(&pool).await.unwrap();
    assert!(writer.record_shadow_identity_repair_retry(sequence, "new_decoder").await.unwrap());
    let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1")
        .bind(sequence).fetch_one(&pool).await.unwrap();
    assert_eq!(attempts, 1);
    let pending: bool = sqlx::query_scalar("SELECT status='pending' FROM indexer_deferred_decodes WHERE sequence=$1")
        .bind(sequence).fetch_one(&pool).await.unwrap();
    assert!(pending);
}

#[sqlx::test(migrations = "./migrations")]
async fn original_inline_repair_selection_does_not_require_scheduler_schema(pool: PgPool) {
    let _ = pending_plain_funding(&pool).await;
    sqlx::query("DROP TABLE shadow_v2.identity_repair_schedule").execute(&pool).await.unwrap();
    let writer = PgPersister::new(pool.clone());
    writer.legacy_shadow_identity_repair_candidates(0, 1).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn additive_repair_schedule_upgrade_preserves_canonical_state(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    let before = deferred_coverage(&pool).await;
    sqlx::query("DROP TABLE shadow_v2.identity_repair_schedule").execute(&pool).await.unwrap();
    for _ in 0..2 {
        sqlx::raw_sql(include_str!("../shadow-migrations/003_identity_repair_schedule.sql"))
            .execute(&pool).await.unwrap();
    }
    let sequence: i64 = sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    assert!(PgPersister::new(pool.clone()).record_shadow_identity_repair_retry(sequence, "upgrade").await.unwrap());
    assert_eq!(deferred_coverage(&pool).await, before);
}

#[sqlx::test(migrations = "./migrations")]
async fn identity_repair_retry_is_bounded_and_preserves_incomplete_coverage(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    let writer = PgPersister::new(pool.clone());
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000")
        .execute(&pool)
        .await
        .unwrap();
    let guard_count: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_trigger tr JOIN pg_class cl ON cl.oid=tr.tgrelid JOIN pg_namespace ns ON ns.oid=cl.relnamespace WHERE ns.nspname='public' AND cl.relname='indexer_deferred_decodes' AND tr.tgname IN ('shadow_v2_guard','shadow_v2_write','shadow_v2_truncate') AND tr.tgenabled='O'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(
        guard_count, 3,
        "exercise scheduling with real public guards enabled"
    );
    let before_state = state(&pool).await;
    let before_coverage = deferred_coverage(&pool).await;
    let before = tn12_indexer_db::deferred_decode::summary(&pool)
        .await
        .unwrap();
    let sequence: i64 =
        sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(hex::decode(&child.transaction_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();

    assert!(writer
        .record_shadow_identity_repair_retry(sequence, "fixture_dependency")
        .await
        .unwrap());
    let scheduled: (i64, bool, String, bool) = sqlx::query_as(
        "SELECT attempts,next_retry_at_ms>(extract(epoch FROM clock_timestamp())*1000)::bigint,last_error,pruned_at_ms IS NULL \
         FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1",
    )
    .bind(sequence)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(scheduled.0, 1);
    assert!(scheduled.1, "retry must be scheduled in the future");
    assert_eq!(scheduled.2, "shadow_repair:retry:fixture_dependency");
    assert!(scheduled.3);
    let after = tn12_indexer_db::deferred_decode::summary(&pool)
        .await
        .unwrap();
    assert_eq!(
        state(&pool).await,
        before_state,
        "schedule must not change canonical deltas"
    );
    assert_eq!(
        deferred_coverage(&pool).await,
        before_coverage,
        "schedule must not change deferred coverage"
    );
    assert_eq!(before.generation, after.generation);
    assert_eq!(before.oldest_pending_at_ms, after.oldest_pending_at_ms);
    assert_eq!(before.retained_bytes, after.retained_bytes);
    assert_eq!(after.pending, 1, "scheduling cannot claim verified state");
    assert!(writer
        .shadow_identity_repair_candidates(0, 1)
        .await
        .unwrap()
        .is_empty());
    assert!(!writer
        .record_shadow_identity_repair_retry(sequence, "competing_scheduler")
        .await
        .unwrap());

    sqlx::query("UPDATE shadow_v2.identity_repair_schedule SET last_attempt_revision='older-decoder' WHERE deferred_sequence=$1")
        .bind(sequence)
        .execute(&pool)
        .await
        .unwrap();
    let retried = writer
        .shadow_identity_repair_candidates(0, 1)
        .await
        .unwrap();
    assert_eq!(retried, vec![(sequence, child.transaction_id)]);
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
    sqlx::query("DELETE FROM shadow_v2.undo WHERE cursor=0 AND table_name='blocks'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shadow_v2.steps WHERE ordinal=0")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000")
        .execute(&pool)
        .await
        .unwrap();
    let writer = PgPersister::new(pool.clone());
    let sequence: i64 =
        sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(hex::decode(&child.transaction_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(matches!(
        writer
            .inspect_shadow_identity_repair(&child.transaction_id)
            .await
            .unwrap(),
        Some(
            tn12_indexer_db::persist::ShadowIdentityRepairReadiness::PrunedEvidence {
                reason: "canonical_parent_step_retired"
            }
        )
    ));
    let before_state = state(&pool).await;
    let before_coverage = deferred_coverage(&pool).await;
    assert!(writer
        .mark_shadow_identity_repair_pruned(sequence, "canonical_parent_step_retired")
        .await
        .unwrap());
    let marked: (i64, i64, String, bool) = sqlx::query_as(
        "SELECT attempts,next_retry_at_ms,last_error,pruned_at_ms IS NOT NULL FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1",
    )
    .bind(sequence)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(marked.0, 1);
    assert_eq!(marked.1, i64::MAX);
    assert_eq!(
        marked.2,
        "shadow_repair:pruned_evidence:canonical_parent_step_retired"
    );
    assert!(marked.3);
    assert_eq!(
        state(&pool).await,
        before_state,
        "parking must not change canonical deltas"
    );
    assert_eq!(
        deferred_coverage(&pool).await,
        before_coverage,
        "parking must not change deferred coverage"
    );
    assert!(writer
        .shadow_identity_repair_candidates(0, 1)
        .await
        .unwrap()
        .is_empty());
    assert!(!writer
        .mark_shadow_identity_repair_pruned(sequence, "competing_scheduler")
        .await
        .unwrap());
    assert!(writer
        .prepare_shadow_funding_repair(&child.transaction_id)
        .await
        .is_err());
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(active.is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn newer_retained_parent_evidence_beats_an_old_retired_acceptance(pool: PgPool) {
    let (child, _) = pending_plain_funding(&pool).await;
    let parent_txid = hex::decode(&child.inputs[0].previous_outpoint_hash).unwrap();
    let (old_plan, old_cursor, parent): (i64, i64, Value) = sqlx::query_as(
        "SELECT a.plan_id,a.cursor,s.evidence FROM shadow_v2.acceptance_events a \
         JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor \
         WHERE a.txid=$1 AND a.kind='accepted' AND s.kind='apply' \
         ORDER BY a.plan_id,a.cursor LIMIT 1",
    )
    .bind(&parent_txid)
    .fetch_one(&pool)
    .await
    .unwrap();

    // A later canonical reacceptance retains an authoritative parent body.
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('reaccepted-parent')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],$2) FROM shadow_v2.control",
    )
    .bind(epoch)
    .bind(json!([{"kind":"apply","evidence":parent}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    finish_repair_fixture(&pool, epoch, plan).await;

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
    sqlx::query("DELETE FROM shadow_v2.undo WHERE plan_id=$1 AND cursor=$2")
        .bind(old_plan)
        .bind(old_cursor)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=$2")
        .bind(old_plan)
        .bind(old_cursor)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000")
        .execute(&pool)
        .await
        .unwrap();

    assert!(matches!(
        writer
            .inspect_shadow_identity_repair(&child.transaction_id)
            .await
            .unwrap(),
        Some(tn12_indexer_db::persist::ShadowIdentityRepairReadiness::Ready(_))
    ));
}

#[path = "shadow_fast_ingestion/mod.rs"]
mod fast_ingestion;
