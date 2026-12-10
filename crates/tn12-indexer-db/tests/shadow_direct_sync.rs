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
#[sqlx::test(migrations = "./migrations")]
async fn direct_sync_applies_before_history_and_replay_is_exact_noop(pool: PgPool) {
    let body = setup(&pool).await;
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10".into()).unwrap();
    let (epoch, plan) = writer.admit_shadow_direct("test", &body).await.unwrap();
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
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10".into()).unwrap();
    assert!(writer.admit_shadow_direct("test", &body).await.is_err());
    let active: Option<i64> = sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(active, None);
    body.is_accepted = true;
    writer.admit_shadow_direct("test", &body).await.unwrap();
}
