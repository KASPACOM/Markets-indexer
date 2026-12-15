//! Real PostgreSQL parity, fallback and atomicity for plain-transfer catch-up.
use serde_json::json;
use sqlx::PgPool;
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, Persister, PgPersister};

fn body(n: u64) -> RestTransaction {
    serde_json::from_value(json!({
        "transaction_id":format!("{n:064x}"),"subnetwork_id":"00".repeat(20),"version":0,
        "payload":"","is_accepted":true,"block_time":1000,
        "accepting_block_hash":"ab".repeat(32),"accepting_block_blue_score":10,"accepting_block_time":1000,
        "inputs":[{"previous_outpoint_hash":format!("{:064x}",n+10000),"previous_outpoint_index":"0","sig_op_count":"1","signature_script":format!("41{}","11".repeat(65))}],
        "outputs":[{"index":0,"amount":100,"script_public_key":format!("20{}ac","22".repeat(32))}]
    })).unwrap()
}
async fn block(pool: &PgPool) {
    sqlx::query("INSERT INTO blocks(hash,blue_score,timestamp_ms,is_chain_block,indexed_at_ms,daa_score,parent_hashes) VALUES($1,10,1000,true,1000,0,ARRAY[]::bytea[])")
        .bind(vec![0xabu8;32]).execute(pool).await.unwrap();
}
async fn setup(pool: &PgPool, bodies: &[RestTransaction]) -> (PgPersister, i64, i64) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=0,history_start_hash=$1,source_validated=true,seed_manifest='{}'")
        .bind(vec![0u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('plain-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let steps: Vec<_> = bodies
        .iter()
        .map(|b| json!({"kind":"apply","evidence":b}))
        .collect();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,10,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![0xabu8; 32])
    .bind(json!(steps))
    .fetch_one(pool)
    .await
    .unwrap();
    (
        PgPersister::new(pool.clone()).with_bounded_writer_lock_wait(),
        epoch,
        plan,
    )
}
async fn revision(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(pool)
        .await
        .unwrap()
}
async fn journal(pool: &PgPool, plan: i64) -> Vec<(i64, i64, i64, String)> {
    sqlx::query_as("SELECT cursor,revision,epoch,phase FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step' ORDER BY cursor").bind(plan).fetch_all(pool).await.unwrap()
}
async fn progress(pool: &PgPool, plan: i64) -> (i64, i64, i64) {
    sqlx::query_as("SELECT cursor,(SELECT count(*) FROM shadow_v2.acceptance_events WHERE plan_id=$1),(SELECT count(*) FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step') FROM shadow_v2.plans WHERE id=$1")
        .bind(plan).fetch_one(pool).await.unwrap()
}
async fn publish(pool: &PgPool, epoch: i64, plan: i64) {
    for c in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(c)
            .execute(pool)
            .await
            .unwrap();
    }
    let rev: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.publish($1,$2,$3)")
        .bind(epoch)
        .bind(plan)
        .bind(rev)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_preserves_scalar_effects_evidence_bounds_and_reorg(pool: PgPool) {
    block(&pool).await;
    let bodies: Vec<_> = (1..=130).map(body).collect();
    let scalar = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    let start = std::time::Instant::now();
    for b in &bodies {
        scalar.persist_tx(b).await.unwrap();
    }
    let scalar_time = start.elapsed();
    let expected:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM covenants),(SELECT count(*) FROM covenant_utxos),(SELECT count(*) FROM covenant_actions)").fetch_one(&pool).await.unwrap();
    let (writer, epoch, plan) = setup(&pool, &bodies).await;
    let start = std::time::Instant::now();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 0)
            .await
            .unwrap(),
        128
    );
    assert_eq!(progress(&pool, plan).await, (128, 128, 128));
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 128)
            .await
            .unwrap(),
        2
    );
    eprintln!(
        "plain batch 130: scalar={scalar_time:?}, batch={:?}",
        start.elapsed()
    );
    assert_eq!(progress(&pool, plan).await, (130, 130, 130));
    assert!(!writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(writer
        .apply_shadow_plain_batch(epoch, plan, 0)
        .await
        .is_err());
    let actual:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM covenants),(SELECT count(*) FROM covenant_utxos),(SELECT count(*) FROM covenant_actions)").fetch_one(&pool).await.unwrap();
    assert_eq!(actual, expected);
    let retained:i64=sqlx::query_scalar("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND evidence->>'transaction_id' IS NOT NULL").bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, 130);
    publish(&pool, epoch, plan).await;
    let e: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('remove')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let p: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,0,ARRAY['ingestor','projection'],$4)",
    )
    .bind(e)
    .bind(vec![0xabu8; 32])
    .bind(vec![0u8; 32])
    .bind(json!([{"kind":"remove","evidence":{"hash":"ab".repeat(32)}}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 0);
    writer.apply_shadow_step(e, p, 0).await.unwrap();
    let canonical: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM blocks WHERE hash=$1 AND is_chain_block)")
            .bind(vec![0xabu8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!canonical);
    assert_eq!(progress(&pool, plan).await, (130, 130, 130));
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_midway_failure_rolls_back_events_and_every_cursor(pool: PgPool) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &(1..=8).map(body).collect::<Vec<_>>()).await;
    let before_revision = revision(&pool).await;
    sqlx::raw_sql("CREATE FUNCTION reject_third_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='step' AND NEW.cursor=3 THEN RAISE EXCEPTION 'injected third cursor'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_third BEFORE INSERT ON shadow_v2.journal FOR EACH ROW EXECUTE FUNCTION reject_third_cursor();").execute(&pool).await.unwrap();
    assert!(format!(
        "{:#}",
        writer.apply_shadow_plain_batch(e, p, 0).await.unwrap_err()
    )
    .contains("injected third cursor"));
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(revision(&pool).await, before_revision);
    sqlx::query("DROP TRIGGER reject_third ON shadow_v2.journal")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 8);
    assert_eq!(progress(&pool, p).await, (8, 8, 8));
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_pending_nonidentity_parent_uses_scalar_path(pool: PgPool) {
    block(&pool).await;
    let b = body(1);
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status,decoder_revision) VALUES($1,$2,10,ARRAY[]::bytea[],$3,'unsupported_decoder','pending','test')")
        .bind(hex::decode(&b.inputs[0].previous_outpoint_hash).unwrap()).bind(vec![0xabu8;32]).bind(json!(b)).execute(&pool).await.unwrap();
    let (writer, e, p) = setup(&pool, &[b]).await;
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 0);
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    writer.apply_shadow_step(e, p, 0).await.unwrap();
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 2);
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_stored_covenant_input_cannot_be_hidden_by_standard_shape(pool: PgPool) {
    block(&pool).await;
    let mut parent = body(10001);
    parent.inputs.clear();
    parent.outputs[0].script_public_key = format!("aa20{}87", "33".repeat(32));
    PgPersister::new(pool.clone())
        .with_bounded_writer_lock_wait()
        .persist_tx(&parent)
        .await
        .unwrap();
    let (writer, e, p) = setup(&pool, &[body(1)]).await;
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 0);
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_missing_block_and_nonplain_evidence_fall_back(pool: PgPool) {
    let mut b = body(2);
    b.payload = Some("ff".repeat(5000));
    let (writer, e, p) = setup(&pool, &[body(1), b]).await;
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 0);
    writer.apply_shadow_step(e, p, 0).await.unwrap(); // creates the absent accepting block
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 1).await.unwrap(), 0);
    assert_eq!(progress(&pool, p).await, (1, 1, 1));
}
#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_historical_replacement_and_stale_owner_are_rejected(pool: PgPool) {
    block(&pool).await;
    sqlx::query("INSERT INTO canonical_block_replacements(old_hash,new_hash,evidence,source_tip) VALUES($1,$2,'{}',20)")
        .bind(vec![0xabu8; 32])
        .bind(vec![0xcdu8; 32])
        .execute(&pool)
        .await
        .unwrap();
    let (writer, e, p) = setup(&pool, &[body(1)]).await;
    assert!(writer.apply_shadow_plain_batch(e, p, 0).await.is_err());
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    sqlx::query("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'")
        .execute(&pool)
        .await
        .unwrap();
    let newer: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('new-owner')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(newer > e);
    assert!(writer.apply_shadow_plain_batch(e, p, 0).await.is_err());
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
}

#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_commits_only_the_consecutive_eligible_prefix(pool: PgPool) {
    block(&pool).await;
    let mut middle = body(2);
    middle.payload = Some("01".into());
    let (writer, e, p) = setup(&pool, &[body(1), middle, body(3)]).await;
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 1);
    assert_eq!(progress(&pool, p).await, (1, 1, 1));
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 1).await.unwrap(), 0);
    writer.apply_shadow_step(e, p, 1).await.unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 2).await.unwrap(), 1);
    assert_eq!(progress(&pool, p).await, (3, 3, 3));
}

#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_cancelled_during_progress_remains_atomic(pool: PgPool) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &(1..=8).map(body).collect::<Vec<_>>()).await;
    let before_revision = revision(&pool).await;
    sqlx::raw_sql("CREATE FUNCTION pause_third_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='step' AND NEW.cursor=3 THEN PERFORM pg_advisory_xact_lock(9001); END IF; RETURN NEW; END $$; CREATE TRIGGER pause_third BEFORE INSERT ON shadow_v2.journal FOR EACH ROW EXECUTE FUNCTION pause_third_cursor();").execute(&pool).await.unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(9001)")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let task = tokio::spawn(async move { writer.apply_shadow_plain_batch(e, p, 0).await });
    tokio::time::timeout(std::time::Duration::from_secs(5),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objid=9001 AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))").fetch_one(&pool).await.unwrap();
            if waiting {break;} tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(revision(&pool).await, before_revision);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    blocker.rollback().await.unwrap();
    // Queue behind the writer's held fence; observe only after rollback finishes.
    let mut check = pool.begin().await.unwrap();
    sqlx::query("SELECT epoch FROM shadow_v2.control FOR UPDATE")
        .execute(&mut *check)
        .await
        .unwrap();
    check.rollback().await.unwrap();
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(revision(&pool).await, before_revision);
}

#[sqlx::test(migrations = "./migrations")]
async fn bulk_progress_matches_scalar_journal_with_revision_offset_and_adjacent_batches(
    pool: PgPool,
) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &(1..=130).map(body).collect::<Vec<_>>()).await;
    sqlx::query("UPDATE shadow_v2.control SET revision=700")
        .execute(&pool)
        .await
        .unwrap();
    // Capture the existing scalar semantics, then roll back this comparison run.
    let mut baseline = pool.begin().await.unwrap();
    for cursor in 0i64..130 {
        sqlx::query("SELECT shadow_v2.finish_step($1,$2,$3)")
            .bind(e)
            .bind(p)
            .bind(cursor)
            .execute(&mut *baseline)
            .await
            .unwrap();
    }
    let expected: Vec<(i64,i64,i64,String)>=sqlx::query_as("SELECT cursor,revision,epoch,phase FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step' ORDER BY cursor").bind(p).fetch_all(&mut *baseline).await.unwrap();
    baseline.rollback().await.unwrap();
    // Start the bulk branch at a nonzero cursor after an actual scalar effect.
    writer.apply_shadow_step(e, p, 0).await.unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 1).await.unwrap(), 128);
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 129).await.unwrap(), 1);
    assert_eq!(journal(&pool, p).await, expected);
    assert_eq!(revision(&pool).await, 830);
    assert_eq!(progress(&pool, p).await, (130, 130, 130));
    for consumer in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(e)
            .bind(p)
            .bind(consumer)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,830)")
        .bind(e)
        .bind(p)
        .execute(&pool)
        .await
        .unwrap();
    assert!(writer.apply_shadow_plain_batch(e, p, 130).await.is_err());
    assert_eq!(revision(&pool).await, 830);
    assert_eq!(journal(&pool, p).await, expected);
}

#[sqlx::test(migrations = "./migrations")]
async fn bulk_progress_suppressed_journal_row_rolls_back_every_effect(pool: PgPool) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &(1..=8).map(body).collect::<Vec<_>>()).await;
    let before = revision(&pool).await;
    sqlx::raw_sql("CREATE FUNCTION suppress_third() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='step' AND NEW.cursor=3 THEN RETURN NULL; END IF; RETURN NEW; END $$; CREATE TRIGGER suppress_third BEFORE INSERT ON shadow_v2.journal FOR EACH ROW EXECUTE FUNCTION suppress_third();").execute(&pool).await.unwrap();
    let err = writer.apply_shadow_plain_batch(e, p, 0).await.unwrap_err();
    assert!(format!("{err:#}").contains("shadow plain progress update mismatch"));
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(revision(&pool).await, before);
    sqlx::query("DROP TRIGGER suppress_third ON shadow_v2.journal")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 8);
}

#[sqlx::test(migrations = "./migrations")]
async fn bulk_progress_suppressed_cursor_update_rolls_back_control_and_events(pool: PgPool) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &(1..=8).map(body).collect::<Vec<_>>()).await;
    let before = revision(&pool).await;
    sqlx::raw_sql("CREATE FUNCTION suppress_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.cursor <> OLD.cursor THEN RETURN NULL; END IF; RETURN NEW; END $$; CREATE TRIGGER suppress_cursor BEFORE UPDATE ON shadow_v2.plans FOR EACH ROW EXECUTE FUNCTION suppress_cursor();").execute(&pool).await.unwrap();
    let err = writer.apply_shadow_plain_batch(e, p, 0).await.unwrap_err();
    assert!(format!("{err:#}").contains("shadow plain progress update mismatch"));
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(revision(&pool).await, before);
    sqlx::query("DROP TRIGGER suppress_cursor ON shadow_v2.plans")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 8);
}

#[sqlx::test(migrations = "./migrations")]
async fn noncandidate_probe_does_not_acquire_mutation_fence(pool: PgPool) {
    block(&pool).await;
    let mut noncandidate = body(1);
    noncandidate.version = 1;
    let (writer, e, p) = setup(&pool, &[noncandidate]).await;
    let before: serde_json::Value =
        sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT epoch FROM shadow_v2.control FOR UPDATE")
        .execute(&mut *held)
        .await
        .unwrap();
    // The optimization probe performs no mutation and must not wait for this
    // lock. Scalar fallback still performs its own authoritative fence.
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        writer.apply_shadow_plain_batch(e, p, 0),
    )
    .await;
    held.rollback().await.unwrap();
    assert_eq!(
        result
            .expect("read-only batch probe waited for writer lock")
            .unwrap(),
        0
    );
    let after: serde_json::Value =
        sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after);
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(
        writer.apply_shadow_plain_batch(e + 1, p, 0).await.unwrap(),
        0
    );
    assert!(writer.apply_shadow_step(e + 1, p, 0).await.is_err());
    let after_stale: serde_json::Value =
        sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after_stale);
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
}

#[sqlx::test(migrations = "./migrations")]
async fn eligible_probe_still_requires_authoritative_fence(pool: PgPool) {
    block(&pool).await;
    let (writer, e, p) = setup(&pool, &[body(1)]).await;
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT epoch FROM shadow_v2.control FOR UPDATE")
        .execute(&mut *held)
        .await
        .unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        writer.apply_shadow_plain_batch(e, p, 0),
    )
    .await;
    held.rollback().await.unwrap();
    assert!(
        result.is_err() || result.unwrap().is_err(),
        "eligible batch bypassed locked fence"
    );
    assert_eq!(progress(&pool, p).await, (0, 0, 0));
    assert_eq!(writer.apply_shadow_plain_batch(e, p, 0).await.unwrap(), 1);
}
