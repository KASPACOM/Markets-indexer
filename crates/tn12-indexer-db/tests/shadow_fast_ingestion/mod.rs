mod prepared;
use super::*;

fn chain(count: u8) -> Vec<RestTransaction> {
    (1..=count)
        .map(|id| {
            let mut body = identity_body(id, id.checked_sub(1).filter(|p| *p > 0));
            body.version = 0;
            body.subnetwork_id = "00".repeat(20);
            body.accepting_block_hash = Some("01".repeat(32));
            body.accepting_block_blue_score = Some(1);
            body.accepting_block_time = Some(1001);
            body.outputs[0].script_public_key = format!("20{}ac", "71".repeat(32));
            for input in &mut body.inputs {
                input.previous_outpoint_script = None;
                input.signature_script = format!("41{}", "11".repeat(65));
                input.sig_op_count = "1".into();
            }
            body
        })
        .collect()
}

#[sqlx::test(migrations = "./migrations")]
async fn denied_window_processes_each_ordinal_before_probing_again(pool: PgPool) {
    let mut bodies = chain(130);
    for (index, body) in bodies.iter_mut().enumerate().skip(1) {
        body.inputs[0].previous_outpoint_hash = format!("{:064x}", 1000 + index);
    }
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_ingestion_window(epoch, plan, 1)
            .await
            .unwrap(),
        (128, 0),
        "missing parents must not cause 128 overlapping admission probes"
    );
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, 129);
    assert_eq!(
        PgPersister::new(pool.clone())
            .apply_shadow_ingestion_window(epoch, plan, 129)
            .await
            .unwrap(),
        (1, 0)
    );
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(receipts, 130);
}

#[sqlx::test(migrations = "./migrations")]
async fn denied_window_failure_resumes_after_last_scalar_commit(pool: PgPool) {
    let mut bodies = chain(5);
    bodies[4].inputs[0].previous_outpoint_hash = "99".repeat(32);
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.fail_test_step() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='step' AND NEW.cursor=3 THEN RAISE EXCEPTION 'injected commit failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_test_step BEFORE INSERT ON shadow_v2.journal FOR EACH ROW EXECUTE FUNCTION shadow_v2.fail_test_step();")
        .execute(&pool).await.unwrap();
    assert!(writer
        .apply_shadow_ingestion_window(epoch, plan, 1)
        .await
        .is_err());
    let progress: (i64, i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (2, 2));
    sqlx::query("DROP TRIGGER fail_test_step ON shadow_v2.journal")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        PgPersister::new(pool.clone())
            .apply_shadow_ingestion_window(epoch, plan, 2)
            .await
            .unwrap(),
        (3, 0)
    );
    let progress: (i64, i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (5, 5));
}

#[sqlx::test(migrations = "./migrations")]
async fn bounded_batches_resume_at_the_exact_next_ordinal(pool: PgPool) {
    let bodies = chain(130);
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        128
    );
    assert_eq!(
        PgPersister::new(pool.clone())
            .apply_shadow_plain_batch(epoch, plan, 129)
            .await
            .unwrap(),
        1
    );
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(receipts, 130);
}

#[sqlx::test(migrations = "./migrations")]
async fn deferred_root_does_not_stop_independent_plain_family(pool: PgPool) {
    let mut bodies = vec![identity_body(200, Some(201))];
    bodies.extend(chain(5));
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 2)
            .await
            .unwrap(),
        4
    );
    let pending: (String, Value) =
        sqlx::query_as("SELECT status,raw_transaction FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(vec![200u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pending,
        (
            "pending".to_owned(),
            serde_json::to_value(&bodies[0]).unwrap()
        )
    );
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, 6);
}

#[sqlx::test(migrations = "./migrations")]
async fn plain_batch_matches_reference_without_domain_writes(pool: PgPool) {
    let bodies = chain(5);
    let reference = PgPersister::new(pool.clone());
    for body in &bodies {
        reference.persist_tx(body).await.unwrap();
    }
    let expected = state(&pool).await;
    reference.revert_block(&[1u8; 32]).await.unwrap();
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        4
    );
    assert_eq!(state(&pool).await, expected);
    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.undo")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        before, after,
        "plain fast path must not write domain tables"
    );
    let progress:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events),(SELECT count(*) FROM shadow_v2.journal WHERE phase='step')")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (5, 5, 5));
    // A restarted scalar writer recognizes the already committed ordinal.
    assert!(!PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 1)
        .await
        .unwrap());
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 5)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn missing_parent_and_forged_prevout_hint_cannot_enter_fast_path(pool: PgPool) {
    let mut bodies = chain(2);
    bodies[1].inputs[0].previous_outpoint_hash = "99".repeat(32);
    bodies[1].inputs[0].previous_outpoint_script =
        Some(bodies[1].outputs[0].script_public_key.clone());
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        0
    );
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn unknown_script_and_unmarked_protocol_output_take_full_path(pool: PgPool) {
    let mut bodies = chain(3);
    bodies[2].outputs[0].script_public_key = format!("aa20{}87", "72".repeat(32));
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 2)
            .await
            .unwrap(),
        0
    );
    writer.apply_shadow_step(epoch, plan, 2).await.unwrap();
    let present: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=$1)")
            .bind(vec![3u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        present,
        "an unmarked output must still enter existing recognition"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn failed_batch_commit_rolls_back_receipts_and_progress(pool: PgPool) {
    let bodies = chain(4);
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.fail_test_step() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.phase='step' AND NEW.cursor=3 THEN RAISE EXCEPTION 'injected commit failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_test_step BEFORE INSERT ON shadow_v2.journal FOR EACH ROW EXECUTE FUNCTION shadow_v2.fail_test_step();")
        .execute(&pool).await.unwrap();
    assert!(writer
        .apply_shadow_plain_batch(epoch, plan, 1)
        .await
        .is_err());
    let progress:(i64,i64)=sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (1, 1));
    sqlx::query("DROP TRIGGER fail_test_step ON shadow_v2.journal")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        PgPersister::new(pool.clone())
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        3
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn reorg_invalidates_parent_proof_and_preserves_receipts(pool: PgPool) {
    let bodies = chain(3);
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 1)
            .await
            .unwrap(),
        2
    );
    finish_repair_fixture(&pool, epoch, plan).await;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('plain-reorg')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut next = chain(4).pop().unwrap();
    next.accepting_block_hash = Some("09".repeat(32));
    next.accepting_block_blue_score = Some(9);
    next.accepting_block_time = Some(1009);
    let steps = json!([
        {"kind":"remove","evidence":{"hash":"01".repeat(32)}},
        {"kind":"anchor","evidence":{"hash":"09".repeat(32),"score":9,"time":1009,"daa":9,"parents":[]}},
        {"kind":"apply","evidence":next}
    ]);
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,9,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![20u8; 32])
    .bind(vec![9u8; 32])
    .bind(steps)
    .fetch_one(&pool)
    .await
    .unwrap();
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
    assert_eq!(
        writer
            .apply_shadow_plain_batch(epoch, plan, 2)
            .await
            .unwrap(),
        0
    );
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.acceptance_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(receipts, 4);
}
