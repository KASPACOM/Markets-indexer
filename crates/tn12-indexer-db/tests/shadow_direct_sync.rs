//! Direct TX effects must precede historical catch-up without moving its cursor.
use serde_json::{json, Value};
use sqlx::PgPool;
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, PgPersister};

async fn setup(pool: &PgPool) -> RestTransaction {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=0,history_start_hash=$1,source_validated=true,seed_manifest='{}'")
        .bind(vec![0u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let fixture: Vec<RestTransaction> =
        serde_json::from_str(include_str!("fixtures/tn10-dense-generic-32.json")).unwrap();
    let mut body = fixture[0].clone();
    body.inputs.clear();
    body.outputs.truncate(1);
    body.outputs[0].script_public_key = format!("aa20{}87", "71".repeat(32));
    body.outputs[0].script_public_key_address = None;
    body
}
fn anchor(body: &RestTransaction) -> Value {
    json!({"hash":body.accepting_block_hash,"score":body.accepting_block_blue_score,"time":body.accepting_block_time,"daa":0,"parents":[]})
}
async fn finish(pool: &PgPool, epoch: i64, plan: i64) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT shadow_v2.fence($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await
        .unwrap();
    shadow::retire_direct_sync(&mut tx, plan).await.unwrap();
    tx.commit().await.unwrap();
    let format: i32 = sqlx::query_scalar("SELECT format_version FROM shadow_v2.identity")
        .fetch_one(pool)
        .await
        .unwrap();
    let consumers: &[&str] = if format == 2 {
        &["ingestor"]
    } else {
        &["ingestor", "projection"]
    };
    for consumer in consumers {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(*consumer)
            .execute(pool)
            .await
            .unwrap();
    }
    let complete = if format == 2 {
        "SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))"
    } else {
        "SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))"
    };
    sqlx::query(complete)
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    if format == 1 {
        shadow::release_repaired_plan(pool, epoch, plan)
            .await
            .unwrap();
    }
}
#[sqlx::test(migrations = "./migrations")]
async fn direct_sync_applies_before_history_and_replay_is_exact_noop(pool: PgPool) {
    let body = setup(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let (epoch, plan) = writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap();
    finish(&pool, epoch, plan).await;
    let checkpoint: i64 = sqlx::query_scalar("SELECT checkpoint_score FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        checkpoint, 0,
        "direct sync must not skip historical transactions"
    );
    let before: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        before.as_array().unwrap().len() > 0,
        "requested transaction was persisted without scanner progress"
    );
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('history')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(hex::decode(body.accepting_block_hash.as_ref().unwrap()).unwrap())
    .bind(body.accepting_block_blue_score.unwrap() as i64)
    .bind(json!([{"kind":"apply","evidence":body}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let changes: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        changes, 0,
        "canonical duplicate must not rerun decoder side effects"
    );
    finish(&pool, epoch, plan).await;
    let after: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(before, after);
    let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_sync")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(retained, 0, "retire only after historical publication");
}
#[sqlx::test(migrations = "./migrations")]
async fn direct_sync_bad_transaction_does_not_leave_an_active_plan(pool: PgPool) {
    let mut body = setup(&pool).await;
    body.is_accepted = false;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    assert!(writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .is_err());
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(active, None);
    body.is_accepted = true;
    sqlx::query("UPDATE shadow_v2.control SET source_validated=false")
        .execute(&pool)
        .await
        .unwrap();
    let error = writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("admitted source state"));
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        active, None,
        "an unvalidated seed must remain available for normal activation"
    );
    sqlx::query("UPDATE shadow_v2.control SET source_validated=true")
        .execute(&pool)
        .await
        .unwrap();
    writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap();
}

fn lineage() -> Vec<RestTransaction> {
    [
        include_str!("fixtures/tn10-identity-genesis.json"),
        include_str!("fixtures/tn10-identity-parent.json"),
        include_str!("fixtures/tn10-identity-child.json"),
    ]
    .into_iter()
    .map(|s| serde_json::from_str(s).unwrap())
    .collect()
}
async fn domain_state(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT jsonb_build_object('utxos',(SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u),'actions',(SELECT jsonb_agg(to_jsonb(a) ORDER BY id) FROM covenant_actions a),'holders',(SELECT jsonb_agg(to_jsonb(h) ORDER BY covenant_id,owner_identifier) FROM kcc20_holders h))")
        .fetch_one(pool).await.unwrap()
}
#[sqlx::test(migrations = "./migrations")]
async fn direct_deploy_spend_and_historical_replay_preserve_spent_outputs(pool: PgPool) {
    setup(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let bodies = lineage();
    // Missing semantic parents never become fictitious deploys.
    assert!(writer
        .admit_shadow_direct("early-child", &bodies[2], &anchor(&bodies[2]))
        .await
        .is_err());
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("direct", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let spent: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE status='spent'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(spent >= 2);
    let before = domain_state(&pool).await;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('history')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps: Vec<_> = bodies
        .iter()
        .map(|b| json!({"kind":"apply","evidence":b}))
        .collect();
    let last = bodies.last().unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(hex::decode(last.accepting_block_hash.as_ref().unwrap()).unwrap())
    .bind(last.accepting_block_blue_score.unwrap() as i64)
    .bind(json!(steps))
    .fetch_one(&pool)
    .await
    .unwrap();
    for cursor in 0..3 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
    }
    finish(&pool, epoch, plan).await;
    assert_eq!(before, domain_state(&pool).await);
}
#[sqlx::test(migrations = "./migrations")]
async fn ahead_reorg_reverses_descendants_and_direct_reacceptance_restores_anchors(pool: PgPool) {
    setup(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let bodies = lineage();
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("direct", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('rewind')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps:Vec<_>=bodies.iter().rev().map(|b|json!({"kind":"remove","evidence":{"hash":b.accepting_block_hash,"direct_sync_rewind":true}})).collect();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$2,0,ARRAY['ingestor','projection'],$3)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(json!(steps))
    .fetch_one(&pool)
    .await
    .unwrap();
    for cursor in 0..3 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
    }
    finish(&pool, epoch, plan).await;
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM covenant_utxos),(SELECT count(*) FROM covenants),(SELECT count(*) FROM shadow_v2.direct_sync)").fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (0, 0, 0));
    // Reapplication also covers the still-canonical blocks conservatively
    // removed with a dependent suffix. Every anchor must be restored.
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("retry", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let invalid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND NOT b.is_chain_block)").fetch_one(&pool).await.unwrap();
    assert!(!invalid);
    let score: i64 = sqlx::query_scalar("SELECT checkpoint_score FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(score, 0);
}
#[sqlx::test(migrations = "./migrations")]
async fn direct_effect_commit_resumes_after_owner_loss_without_duplicate_effects(pool: PgPool) {
    let body = setup(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let (old_epoch, plan) = writer
        .admit_shadow_direct("old", &body, &anchor(&body))
        .await
        .unwrap();
    let ready: bool = sqlx::query_scalar("SELECT ready FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!ready, "effect commit is not publication");
    sqlx::query("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('new')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(epoch > old_epoch);
    assert!(writer.apply_shadow_step(old_epoch, plan, 1).await.is_err());
    assert!(!writer.apply_shadow_step(epoch, plan, 1).await.unwrap());
    finish(&pool, epoch, plan).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_sync")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn sync_mode_belongs_to_the_writer_releasing_the_generation(pool: PgPool) {
    setup(&pool).await;
    for (owner, enabled, generation) in [("direct", true, 1i64), ("history", false, 2)] {
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
            .bind(owner)
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],'[]') FROM shadow_v2.control")
            .bind(epoch).fetch_one(&pool).await.unwrap();
        assert!(sqlx::query("SELECT shadow_v2.acquire('competitor')")
            .execute(&pool)
            .await
            .is_err());
        assert!(shadow::release_repaired_plan_with_sync_mode(
            &pool,
            epoch + 1,
            plan,
            Some(enabled)
        )
        .await
        .is_err());
        let before: (bool, i64) =
            sqlx::query_as("SELECT direct_sync_enabled,generation FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            before,
            (!enabled, generation - 1),
            "failed acquisition or stale release must not change advertised mode"
        );
        for consumer in ["ingestor", "projection"] {
            sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
                .bind(epoch)
                .bind(plan)
                .bind(consumer)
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
        let sealed: (bool, i64) =
            sqlx::query_as("SELECT direct_sync_enabled,generation FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            sealed, before,
            "mode remains attached to the preceding generation until release"
        );
        shadow::release_repaired_plan_with_sync_mode(&pool, epoch, plan, Some(enabled))
            .await
            .unwrap();
        let after: (bool, i64, Option<i64>) = sqlx::query_as(
            "SELECT direct_sync_enabled,generation,active_plan FROM shadow_v2.control",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(after, (enabled, generation, None));
    }
}

async fn setup_split(pool: &PgPool) -> RestTransaction {
    let body = setup(pool).await;
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture')").execute(pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/003_worker_split.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("../shadow-migrations/008_split_direct.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    body
}

#[sqlx::test(migrations = "./migrations")]
async fn split_direct_sync_applies_before_history_and_replay_is_exact_noop(pool: PgPool) {
    let body = setup_split(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let (epoch, plan) = writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap();
    let publication: Value =
        sqlx::query_scalar("SELECT actions FROM shadow_v2.direct_publications WHERE plan_id=$1")
            .bind(plan)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        !publication.as_array().unwrap().is_empty(),
        "actual decoded actions must be in the independent serving snapshot"
    );
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_publications p JOIN shadow_v2.completions c ON c.plan_id=p.plan_id").fetch_one(&pool).await.unwrap();
    assert_eq!(visible, 0, "effect commit is not a completed publication");
    finish(&pool, epoch, plan).await;
    let checkpoint: i64 = sqlx::query_scalar("SELECT checkpoint_score FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        checkpoint, 0,
        "direct sync must not skip historical transactions"
    );
    let before: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        before.as_array().unwrap().len() > 0,
        "requested transaction was persisted without scanner progress"
    );
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('history')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$3,$4,$5)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(hex::decode(body.accepting_block_hash.as_ref().unwrap()).unwrap())
        .bind(body.accepting_block_blue_score.unwrap() as i64)
        .bind(json!([{"kind":"apply","evidence":body}]))
        .fetch_one(&pool)
        .await
        .unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let changes: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        changes, 0,
        "canonical duplicate must not rerun decoder side effects"
    );
    finish(&pool, epoch, plan).await;
    let after: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(before, after);
    let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_sync")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(retained, 0, "retire only after historical publication");
}

#[sqlx::test(migrations = "./migrations")]
async fn split_direct_deploy_spend_and_historical_replay_preserve_spent_outputs(pool: PgPool) {
    setup_split(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let bodies = lineage();
    // Missing semantic parents never become fictitious deploys.
    assert!(writer
        .admit_shadow_direct("early-child", &bodies[2], &anchor(&bodies[2]))
        .await
        .is_err());
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("direct", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let spent: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE status='spent'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(spent >= 2);
    let before = domain_state(&pool).await;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('history')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps: Vec<_> = bodies
        .iter()
        .map(|b| json!({"kind":"apply","evidence":b}))
        .collect();
    let last = bodies.last().unwrap();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$3,$4,$5)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(hex::decode(last.accepting_block_hash.as_ref().unwrap()).unwrap())
        .bind(last.accepting_block_blue_score.unwrap() as i64)
        .bind(json!(steps))
        .fetch_one(&pool)
        .await
        .unwrap();
    for cursor in 0..3 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
    }
    finish(&pool, epoch, plan).await;
    assert_eq!(before, domain_state(&pool).await);
}

#[sqlx::test(migrations = "./migrations")]
async fn split_ahead_reorg_reverses_descendants_and_direct_reacceptance_restores_anchors(
    pool: PgPool,
) {
    setup_split(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let bodies = lineage();
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("direct", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('rewind')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps:Vec<_>=bodies.iter().rev().map(|b|json!({"kind":"remove","evidence":{"hash":b.accepting_block_hash,"direct_sync_rewind":true}})).collect();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,0,$3)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(json!(steps))
        .fetch_one(&pool)
        .await
        .unwrap();
    for cursor in 0..3 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
    }
    finish(&pool, epoch, plan).await;
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM covenant_utxos),(SELECT count(*) FROM covenants),(SELECT count(*) FROM shadow_v2.direct_sync)").fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (0, 0, 0));
    // Reapplication also covers the still-canonical blocks conservatively
    // removed with a dependent suffix. Every anchor must be restored.
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("retry", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let invalid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND NOT b.is_chain_block)").fetch_one(&pool).await.unwrap();
    assert!(!invalid);
    let score: i64 = sqlx::query_scalar("SELECT checkpoint_score FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(score, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn split_direct_effect_commit_resumes_after_owner_loss_without_duplicate_effects(
    pool: PgPool,
) {
    let body = setup_split(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let (old_epoch, plan) = writer
        .admit_shadow_direct("old", &body, &anchor(&body))
        .await
        .unwrap();
    let ready: bool = sqlx::query_scalar("SELECT ready FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!ready, "effect commit is not publication");
    sqlx::query("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('new')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(epoch > old_epoch);
    assert!(writer.apply_shadow_step(old_epoch, plan, 1).await.is_err());
    assert!(!writer.apply_shadow_step(epoch, plan, 1).await.unwrap());
    finish(&pool, epoch, plan).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_sync")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn split_bad_evidence_does_not_leave_an_active_plan(pool: PgPool) {
    let mut body = setup_split(&pool).await;
    body.is_accepted = false;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    assert!(writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .is_err());
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(active, None);
    body.is_accepted = true;
    sqlx::query("UPDATE shadow_v2.control SET source_validated=false")
        .execute(&pool)
        .await
        .unwrap();
    let error = writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("admitted source state"));
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        active, None,
        "an unvalidated seed must remain available for normal activation"
    );
    sqlx::query("UPDATE shadow_v2.control SET source_validated=true")
        .execute(&pool)
        .await
        .unwrap();
    writer
        .admit_shadow_direct("test", &body, &anchor(&body))
        .await
        .unwrap();
}

// Compare semantic rows, excluding only the action sequence ID. Acceptance
// hashes, spend links, token amounts and all decoded state remain in the oracle.
// Sort actions by the complete semantic row: a transaction may emit multiple
// continuation actions for the same covenant, so (txid,covenant,action) ties.
async fn recovery_state(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT jsonb_build_object('utxos',COALESCE((SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u),'[]'), 'actions',COALESCE((SELECT jsonb_agg(to_jsonb(a)-'id' ORDER BY (to_jsonb(a)-'id')::text) FROM covenant_actions a),'[]'), 'holders',COALESCE((SELECT jsonb_agg(to_jsonb(h) ORDER BY covenant_id,owner_identifier,identifier_type) FROM kcc20_holders h),'[]'))")
        .fetch_one(pool).await.unwrap()
}

async fn interrupted_replacement(
    pool: PgPool,
    bodies: Vec<RestTransaction>,
    competing: bool,
    holders: bool,
) {
    use tn12_indexer_db::Persister;
    let mut replacement = bodies.clone();
    for (i, body) in replacement.iter_mut().enumerate() {
        body.accepting_block_hash = Some(hex::encode([0x90 + i as u8; 32]));
    }
    if competing {
        // Synthetic competing acceptance: same inputs, a distinct transaction.
        // This exercises persistence; it is not evidence of a valid signature.
        let last = replacement.last_mut().unwrap();
        last.transaction_id = "a9".repeat(32);
        for output in &mut last.outputs {
            output.transaction_id = last.transaction_id.clone();
        }
    }
    // Independent uninterrupted legacy replay through the actual persister.
    let reference = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    for body in &replacement {
        reference.persist_tx(body).await.unwrap();
    }
    let expected = recovery_state(&pool).await;
    assert!(!expected["utxos"].as_array().unwrap().is_empty());
    assert!(!expected["actions"].as_array().unwrap().is_empty());
    if holders {
        assert!(
            !expected["holders"].as_array().unwrap().is_empty(),
            "balance oracle must contain actual KCC20 holders"
        );
    }
    for body in replacement.iter().rev() {
        reference
            .revert_block(&hex::decode(body.accepting_block_hash.as_ref().unwrap()).unwrap())
            .await
            .unwrap();
    }
    drop(reference);
    setup_split(&pool).await;
    let mut writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    for body in &bodies {
        let (epoch, plan) = writer
            .admit_shadow_direct("ahead", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    let mut epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('remove')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps: Vec<_> = bodies.iter().rev().map(|b| json!({"kind":"remove","evidence":{"hash":b.accepting_block_hash,"direct_sync_rewind":true}})).collect();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,0,$3)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(json!(steps))
        .fetch_one(&pool)
        .await
        .unwrap();
    for cursor in 0..bodies.len() as i64 {
        assert!(writer.apply_shadow_step(epoch, plan, cursor).await.unwrap());
        let committed = recovery_state(&pool).await;
        let count_before: (i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM shadow_v2.undo), (SELECT count(*) FROM shadow_v2.acceptance_events)").fetch_one(&pool).await.unwrap();
        let progress: (i64,i64,bool) = sqlx::query_as("SELECT p.cursor,c.checkpoint_score,s.ready FROM shadow_v2.plans p CROSS JOIN shadow_v2.control c CROSS JOIN shadow_v2.serving s WHERE p.id=$1")
            .bind(plan).fetch_one(&pool).await.unwrap();
        assert_eq!(progress, (cursor + 1, 0, false));
        // Simulate process loss after each durable removal, including the last
        // removal before completion. A new client has no session authority.
        drop(writer);
        sqlx::query(
            "UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'",
        )
        .execute(&pool)
        .await
        .unwrap();
        let previous = epoch;
        epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('resumed')")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(epoch > previous);
        writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
        assert!(writer
            .apply_shadow_step(previous, plan, cursor)
            .await
            .is_err());
        assert!(
            !writer.apply_shadow_step(epoch, plan, cursor).await.unwrap(),
            "already committed removal must be a no-op"
        );
        assert_eq!(committed, recovery_state(&pool).await);
        let count_after: (i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM shadow_v2.undo), (SELECT count(*) FROM shadow_v2.acceptance_events)").fetch_one(&pool).await.unwrap();
        assert_eq!(count_before, count_after);
        if cursor + 1 < bodies.len() as i64 {
            let error = sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))")
                .bind(epoch).bind(plan).execute(&pool).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("verification revision or cursor mismatch"),
                "{error}"
            );
        }
    }
    finish(&pool, epoch, plan).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.direct_sync")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    for body in &replacement {
        let (epoch, plan) = writer
            .admit_shadow_direct("replacement", body, &anchor(body))
            .await
            .unwrap();
        finish(&pool, epoch, plan).await;
    }
    assert_eq!(
        expected,
        recovery_state(&pool).await,
        "recovered state must match uninterrupted replay"
    );
    // Catch-up consumes exactly these acceptances without decoding them twice.
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('history')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let target = replacement.last().unwrap();
    let steps: Vec<_> = replacement
        .iter()
        .map(|b| json!({"kind":"apply","evidence":b}))
        .collect();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$3,$4,$5)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(hex::decode(target.accepting_block_hash.as_ref().unwrap()).unwrap())
        .bind(target.accepting_block_blue_score.unwrap() as i64)
        .bind(json!(steps))
        .fetch_one(&pool)
        .await
        .unwrap();
    for cursor in 0..replacement.len() as i64 {
        writer.apply_shadow_step(epoch, plan, cursor).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT checkpoint_score FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
    }
    let repeated_effects: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
            .bind(plan)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        repeated_effects, 0,
        "historical duplicates must skip domain writes"
    );
    finish(&pool, epoch, plan).await;
    assert_eq!(expected, recovery_state(&pool).await);
    for body in &bodies {
        let counts: (i64,i64) = sqlx::query_as("SELECT count(*) FILTER(WHERE kind='accepted'),count(*) FILTER(WHERE kind='removed') FROM shadow_v2.acceptance_events WHERE block_hash=$1")
            .bind(hex::decode(body.accepting_block_hash.as_ref().unwrap()).unwrap()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            counts,
            (1, 1),
            "original acceptance and removal must remain recorded"
        );
    }
    let final_state: (i64,Option<i64>,bool,i64) = sqlx::query_as("SELECT c.checkpoint_score,c.active_plan,s.ready,(SELECT count(*) FROM shadow_v2.direct_sync) FROM shadow_v2.control c CROSS JOIN shadow_v2.serving s")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(
        final_state,
        (
            target.accepting_block_blue_score.unwrap() as i64,
            None,
            false,
            0
        )
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn split_interrupted_reorg_reaccepts_without_duplicate_history(pool: PgPool) {
    interrupted_replacement(pool, lineage(), false, false).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn split_interrupted_reorg_replaces_competing_spend(pool: PgPool) {
    interrupted_replacement(pool, lineage(), true, false).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn split_interrupted_token_reorg_preserves_holder_balances(pool: PgPool) {
    let token: Vec<RestTransaction> = serde_json::from_str(include_str!(
        "../../../fixtures/kcom-claim-tn10-live/ordered-token-and-main.json"
    ))
    .unwrap();
    interrupted_replacement(pool, token.into_iter().take(4).collect(), false, true).await;
}

async fn retained_input_admission(pool: PgPool, split: bool) {
    if split { setup_split(&pool).await; } else { setup(&pool).await; }
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let bodies = lineage();
    let (epoch,plan) = writer.admit_shadow_direct("seed",&bodies[0],&anchor(&bodies[0])).await.unwrap();
    finish(&pool,epoch,plan).await;
    let mut child = bodies[1].clone();
    let mut proofs = Vec::new();
    for input in &mut child.inputs {
        let proof: Option<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_object('txid',encode(txid,'hex'),'vout',vout, \
             'created_block',encode(created_block,'hex'),'covenant_id',encode(covenant_id,'hex'), \
             'amount',amount_sompi,'script',encode(script_pubkey,'hex'),'address',address) \
             FROM covenant_utxos WHERE txid=$1 AND vout=$2 AND status='active'",
        ).bind(hex::decode(&input.previous_outpoint_hash).unwrap())
            .bind(input.previous_outpoint_index.parse::<i32>().unwrap()).fetch_optional(&pool).await.unwrap();
        if let Some(proof) = proof {
            input.previous_outpoint_amount = proof["amount"].as_u64();
            input.previous_outpoint_script = proof["script"].as_str().map(str::to_owned);
            input.previous_outpoint_address = proof["address"].as_str().map(str::to_owned);
            proofs.push(proof);
        }
    }
    assert!(!proofs.is_empty());
    let mut evidence = anchor(&child);
    evidence["direct_stored_prevouts"] = json!(proofs);
    let before = domain_state(&pool).await;
    let mut bad = Vec::new();
    for key in ["covenant_id","created_block","txid"] {
        let mut changed = evidence.clone();
        changed["direct_stored_prevouts"][0][key] = json!("fe".repeat(32));
        bad.push(changed);
    }
    let mut changed = evidence.clone();
    changed["direct_stored_prevouts"][0]["amount"] = json!(proofs[0]["amount"].as_u64().unwrap()+1);
    bad.push(changed);
    let mut changed = evidence.clone();
    changed["direct_stored_prevouts"].as_array_mut().unwrap().push(proofs[0].clone());
    bad.push(changed);
    for bad_anchor in bad {
        let error = writer.admit_shadow_direct("bad-hint",&child,&bad_anchor).await.unwrap_err();
        assert!(format!("{error:#}").contains("retained"),"{error:#}");
        assert_eq!(before,domain_state(&pool).await);
        let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(active,None,"bad hints must not strand a plan");
    }
    // Simulate state changing after preparation. These are isolated fixtures;
    // production mutation always uses the normal fence and journal.
    for change in [
        "UPDATE covenant_utxos SET status='spent',spent_block=created_block,spent_by_txid=txid",
        "UPDATE blocks SET is_chain_block=false",
        "UPDATE covenant_utxos SET amount_sompi=amount_sompi+1",
    ] {
        let mut fixture = pool.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL session_replication_role=replica").execute(&mut *fixture).await.unwrap();
        sqlx::raw_sql(change).execute(&mut *fixture).await.unwrap();
        fixture.commit().await.unwrap();
        let stale_state = domain_state(&pool).await;
        let error = writer.admit_shadow_direct("stale-hint",&child,&evidence).await.unwrap_err();
        assert!(format!("{error:#}").contains("changed since preparation"),"{error:#}");
        assert_eq!(stale_state,domain_state(&pool).await);
        let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(active,None);
        let mut restore = pool.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL session_replication_role=replica").execute(&mut *restore).await.unwrap();
        sqlx::raw_sql("UPDATE covenant_utxos SET status='active',spent_block=NULL,spent_by_txid=NULL; UPDATE blocks SET is_chain_block=true")
            .execute(&mut *restore).await.unwrap();
        if change.contains("amount_sompi") {
            sqlx::raw_sql("UPDATE covenant_utxos SET amount_sompi=amount_sompi-1").execute(&mut *restore).await.unwrap();
        }
        restore.commit().await.unwrap();
    }
    assert_eq!(before,domain_state(&pool).await);
    let (epoch,plan) = writer.admit_shadow_direct("valid-hint",&child,&evidence).await.unwrap();
    finish(&pool,epoch,plan).await;
    let spent: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE spent_by_txid=$1")
        .bind(hex::decode(&child.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    assert!(spent>0,"valid retained inputs must support actual direct effects");
    let checkpoint: i64 = sqlx::query_scalar("SELECT checkpoint_score FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
    assert_eq!(checkpoint,0,"retained inputs must not skip historical catch-up");
}

#[sqlx::test(migrations = "./migrations")]
async fn direct_stored_prevouts_are_rechecked_before_any_effect(pool: PgPool) {
    retained_input_admission(pool,false).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn split_direct_stored_prevouts_are_rechecked_before_any_effect(pool: PgPool) {
    retained_input_admission(pool,true).await;
}
