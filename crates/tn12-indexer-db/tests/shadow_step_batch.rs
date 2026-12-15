//! Real fenced persistence: grouped commits preserve scalar effects and rollback.
use serde_json::{json, Value};
use sqlx::PgPool;
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, Persister, PgPersister};

async fn setup(pool: &PgPool, steps: Value) -> (PgPersister, i64, i64) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1")
        .bind(vec![0u8; 32])
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('batch-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,10,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![1u8; 32])
    .bind(steps)
    .fetch_one(pool)
    .await
    .unwrap();
    (
        PgPersister::new(pool.clone()).with_bounded_writer_lock_wait(),
        epoch,
        plan,
    )
}
fn anchor(n: u8) -> Value {
    json!({"kind":"anchor","evidence":{"hash":format!("{n:02x}").repeat(32),"score":n,"time":1000,"daa":n,"parents":[]}})
}
async fn cursor(pool: &PgPool, p: i64) -> i64 {
    sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(p)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn bounded_batches_keep_exact_progress_and_replay_is_noop(pool: PgPool) {
    let (w, e, p) = setup(&pool, json!((1..=9).map(anchor).collect::<Vec<_>>())).await;
    assert!(w.apply_shadow_step_batch(e, p, 0, 0).await.is_err());
    assert!(w.apply_shadow_step_batch(e, p, 0, 5).await.is_err());
    assert!(w.apply_shadow_step_batch(e + 1, p, 0, 4).await.is_err());
    assert!(w.apply_shadow_step_batch(e, p, 1, 4).await.is_err());
    let mut c = 0;
    while c < 9 {
        let n = w.apply_shadow_step_batch(e, p, c, 4).await.unwrap();
        assert!((1..=4).contains(&n));
        c += n;
        assert_eq!(cursor(&pool, p).await, c);
    }
    let before: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(w.apply_shadow_step_batch(e, p, 0, 4).await.unwrap(), 0);
    let after: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, after);
    let cursors: Vec<i64> = sqlx::query_scalar(
        "SELECT cursor FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step' ORDER BY cursor",
    )
    .bind(p)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(cursors, (1..=9).collect::<Vec<_>>());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
            .bind(p)
            .fetch_one(&pool)
            .await
            .unwrap(),
        9
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn failed_group_rolls_back_effects_undo_and_progress(pool: PgPool) {
    let (w, e, p) = setup(&pool, json!([anchor(1), anchor(2), anchor(3), anchor(4)])).await;
    sqlx::raw_sql("CREATE FUNCTION reject_batch_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected commit failure'; END $$; CREATE CONSTRAINT TRIGGER reject_batch_commit AFTER INSERT ON blocks DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_batch_commit();").execute(&pool).await.unwrap();
    assert!(w.apply_shadow_step_batch(e, p, 0, 4).await.is_err());
    assert_eq!(cursor(&pool, p).await, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM blocks")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1")
            .bind(p)
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step'"
        )
        .bind(p)
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    sqlx::raw_sql("DROP TRIGGER reject_batch_commit ON blocks")
        .execute(&pool)
        .await
        .unwrap();
    assert!(w.apply_shadow_step(e, p, 0).await.unwrap());
    assert_eq!(cursor(&pool, p).await, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn slow_step_ends_group_before_next_step(pool: PgPool) {
    let (w, e, p) = setup(&pool, json!([anchor(1), anchor(2)])).await;
    sqlx::raw_sql("CREATE FUNCTION slow_batch_step() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.06); RETURN NEW; END $$; CREATE TRIGGER slow_batch_step BEFORE INSERT ON blocks FOR EACH ROW EXECUTE FUNCTION slow_batch_step();").execute(&pool).await.unwrap();
    assert_eq!(w.apply_shadow_step_batch(e, p, 0, 4).await.unwrap(), 1);
    assert_eq!(cursor(&pool, p).await, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn grouped_covenant_effects_match_scalar_persistence(pool: PgPool) {
    let fixture: Vec<RestTransaction> =
        serde_json::from_str(include_str!("fixtures/tn10-dense-generic-32.json")).unwrap();
    let mut bodies = Vec::new();
    for i in 1..=4 {
        let mut b = fixture[0].clone();
        b.inputs.clear();
        b.outputs.truncate(1);
        b.transaction_id = format!("{i:02x}").repeat(32);
        b.outputs[0].script_public_key = format!("aa20{}87", format!("{:02x}", i + 70).repeat(32));
        b.outputs[0].script_public_key_address = None;
        bodies.push(b);
    }
    let w = PgPersister::new(pool.clone());
    for b in &bodies {
        w.persist_tx(b).await.unwrap();
    }
    let expected: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    w.revert_block(&hex::decode(bodies[0].accepting_block_hash.as_ref().unwrap()).unwrap())
        .await
        .unwrap();
    let (w, e, p) = setup(
        &pool,
        json!(bodies
            .iter()
            .map(|b| json!({"kind":"apply","evidence":b}))
            .collect::<Vec<_>>()),
    )
    .await;
    let mut c = 0;
    while c < 4 {
        c += w.apply_shadow_step_batch(e, p, c, 4).await.unwrap();
    }
    let actual: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(u) ORDER BY txid,vout) FROM covenant_utxos u",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM shadow_v2.acceptance_events WHERE plan_id=$1"
        )
        .bind(p)
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );
}
