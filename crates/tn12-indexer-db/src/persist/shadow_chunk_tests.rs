use super::*;

fn body(id: u8, version: u16) -> Value {
    serde_json::json!({"transaction_id":hex::encode([id;32]),"version":version,"subnetwork_id":"00".repeat(20),"payload":"","is_accepted":true,"accepting_block_hash":"02".repeat(32),"accepting_block_blue_score":2,"accepting_block_time":2000,"inputs":[{"previous_outpoint_hash":"01".repeat(32),"previous_outpoint_index":"0","sig_op_count":"1","signature_script":format!("41{}","11".repeat(65)),"previous_outpoint_amount":10,"previous_outpoint_script":format!("20{}ac","22".repeat(32))}],"outputs":[{"index":0,"amount":10,"script_public_key":format!("20{}ac","22".repeat(32))}]})
}
async fn setup(pool: &PgPool, steps: Value) -> (PgPersister, i64, i64) {
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,2,2,'{}',2000,true,2000)").bind(vec![2u8;32]).execute(pool).await.unwrap();
    sqlx::raw_sql(crate::shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,source_validated=true").bind(vec![1u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch = sqlx::query_scalar("SELECT shadow_v2.acquire('chunks-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,2,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control").bind(epoch).bind(vec![2u8;32]).bind(steps).fetch_one(pool).await.unwrap();
    (PgPersister::new(pool.clone()), epoch, plan)
}
fn steps(bodies: Vec<Value>) -> Value {
    Value::Array(
        bodies
            .into_iter()
            .map(|b| serde_json::json!({"kind":"apply","evidence":b}))
            .collect(),
    )
}
async fn cursor(pool: &PgPool, plan: i64) -> i64 {
    sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_soft_bytes_never_reject_a_large_step(pool: PgPool) {
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 0), body(4, 0)])).await;
    let policy = ShadowChunkPolicy {
        max_bytes: 1,
        ..Default::default()
    };
    let a = writer
        .apply_shadow_chunk(epoch, plan, 0, policy)
        .await
        .unwrap();
    assert_eq!(a.steps(), 1);
    assert_eq!(cursor(&pool, plan).await, 1);
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 1, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(cursor(&pool, plan).await, 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_slow_step_commits_once_then_continues(pool: PgPool) {
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 1), body(4, 1)])).await;
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.test_delay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2.05); RETURN NEW; END $$; CREATE TRIGGER test_delay BEFORE INSERT ON shadow_v2.acceptance_events FOR EACH ROW EXECUTE FUNCTION shadow_v2.test_delay();").execute(&pool).await.unwrap();
    let policy = ShadowChunkPolicy {
        max_elapsed: Duration::from_millis(1),
        ..Default::default()
    };
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 0, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 0, policy)
            .await
            .unwrap()
            .steps(),
        0
    );
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 1, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.acceptance_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_failure_rolls_back_effects_and_cursor(pool: PgPool) {
    let mut invalid = body(4, 1);
    invalid["transaction_id"] = serde_json::json!("bad-id");
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 0), invalid])).await;
    let policy = ShadowChunkPolicy {
        max_elapsed: Duration::from_secs(30),
        ..Default::default()
    };
    assert!(writer
        .apply_shadow_chunk(epoch, plan, 0, policy)
        .await
        .is_err());
    assert_eq!(cursor(&pool, plan).await, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.acceptance_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert!(writer
        .apply_shadow_chunk(epoch + 1, plan, 0, policy)
        .await
        .is_err());
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_stops_before_a_different_acceptance_block(pool: PgPool) {
    let mut other = body(4, 0);
    other["accepting_block_hash"] = serde_json::json!("05".repeat(32));
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 0), other])).await;
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 0, ShadowChunkPolicy::default())
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(cursor(&pool, plan).await, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_plain_timeout_falls_back_to_one_valid_step(pool: PgPool) {
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 0), body(4, 0)])).await;
    // Per-statement setting is injected when the plain batch reads stored involvement.
    // No global environment mutation or other test interference.
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.test_delay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('statement_timeout','80ms',true); PERFORM pg_sleep(0.06); RETURN NEW; END $$; CREATE TRIGGER test_delay BEFORE INSERT ON shadow_v2.acceptance_events FOR EACH ROW EXECUTE FUNCTION shadow_v2.test_delay();").execute(&pool).await.unwrap();
    // PostgreSQL arms timeouts at statement entry: the trigger sets it for the
    // next command, so configure it at connection startup as well in this pool.
    // The writer's normal query-limit setup is preserved; a separate helper
    // trigger below arms the timeout before the acceptance INSERT.
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.test_arm_timeout() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('statement_timeout','80ms',true); RETURN NEW; END $$; CREATE TRIGGER test_arm AFTER UPDATE ON shadow_v2.control FOR EACH ROW EXECUTE FUNCTION shadow_v2.test_arm_timeout();").execute(&pool).await.unwrap();
    let policy = ShadowChunkPolicy {
        max_elapsed: Duration::from_millis(1),
        ..Default::default()
    };
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 0, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(cursor(&pool, plan).await, 1);
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 1, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.acceptance_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_step_limit_and_non_apply_boundary(pool: PgPool) {
    let mut input = steps((3..23).map(|id| body(id, 0)).collect());
    input.as_array_mut().unwrap().insert(17,serde_json::json!({"kind":"anchor","evidence":{"hash":"06".repeat(32),"score":3,"time":3000,"daa":3,"parents":[]}}));
    let (writer, epoch, plan) = setup(&pool, input).await;
    let policy = ShadowChunkPolicy {
        max_elapsed: Duration::from_secs(30),
        ..Default::default()
    };
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 0, policy)
            .await
            .unwrap()
            .steps(),
        16
    );
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 16, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 17, policy)
            .await
            .unwrap()
            .steps(),
        1
    );
    assert_eq!(
        writer
            .apply_shadow_chunk(epoch, plan, 18, policy)
            .await
            .unwrap()
            .steps(),
        3
    );
    assert_eq!(cursor(&pool, plan).await, 21);
}

async fn semantic_snapshot(conn: &mut sqlx::PgConnection) -> Vec<(String, Vec<String>)> {
    let mut result = vec![];
    for table in [
        "covenants",
        "covenant_utxos",
        "covenant_actions",
        "covenant_summaries",
        "covenant_template_summaries",
        "kcc20_holders",
        "indexer_deferred_decodes",
    ] {
        let query=format!("SELECT (to_jsonb(t)-'id'-'updated_at_ms'-'indexed_at_ms'-'updated_at'-'created_at')::text FROM {table} t ORDER BY 1");
        let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        result.push((table.into(), rows));
    }
    let undo=sqlx::query_scalar("SELECT jsonb_build_array(cursor,table_name,operation,before_row-'id'-'updated_at_ms'-'indexed_at_ms'-'updated_at'-'created_at',after_row-'id'-'updated_at_ms'-'indexed_at_ms'-'updated_at'-'created_at')::text FROM shadow_v2.undo ORDER BY id").fetch_all(&mut *conn).await.unwrap();
    // Participant rows are emitted from a HashMap. Preserve statement/cursor
    // ordering, but compare independent INSERT/DELETE rows within each contiguous
    // same-cursor/table/operation run as a set. UPDATE ordering is unchanged.
    let mut undo: Vec<Value> = undo
        .into_iter()
        .map(|row: String| serde_json::from_str(&row).unwrap())
        .collect();
    for row in &mut undo {
        if row[1] == "kcc20_projection_dirty" {
            for i in [3, 4] {
                if let Some(fields) = row[i].as_object_mut() {
                    if let Some(time) = fields.remove("created_at_ms") {
                        assert!(time.as_i64().is_some_and(|t| t > 0));
                    }
                }
            }
        }
    }
    let mut i = 0;
    while i < undo.len() {
        if undo[i][1] == "covenant_participants"
            && (undo[i][2] == "INSERT" || undo[i][2] == "DELETE")
        {
            let mut end = i + 1;
            while end < undo.len()
                && undo[end].as_array().unwrap()[0..3] == undo[i].as_array().unwrap()[0..3]
            {
                end += 1;
            }
            undo[i..end].sort_by_key(Value::to_string);
            i = end;
        } else {
            i += 1;
        }
    }
    result.push((
        "undo".into(),
        undo.into_iter().map(|row| row.to_string()).collect(),
    ));
    let journal = sqlx::query_scalar(
        "SELECT jsonb_build_array(cursor,revision,phase)::text FROM shadow_v2.journal ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    result.push(("journal".into(), journal));
    result
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_dependent_covenants_match_scalar_effects_undo_and_progress(pool: PgPool) {
    let mut first = shadow_history_scope_tests::fixture(&pool).await;
    first.accepting_block_time = Some(2000);
    let mut second = first.clone();
    second.transaction_id = hex::encode([4u8; 32]);
    let mut input = first.inputs[0].clone();
    input.previous_outpoint_hash = first.transaction_id.clone();
    input.previous_outpoint_index = "0".into();
    input.previous_outpoint_amount = Some(30);
    second.inputs = vec![input];
    let (writer, epoch, plan) = setup(
        &pool,
        steps(vec![
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(second).unwrap(),
        ]),
    )
    .await;
    let mut baseline = pool.begin().await.unwrap();
    writer
        .apply_shadow_step_in(&mut baseline, epoch, plan, 0)
        .await
        .unwrap();
    writer
        .apply_shadow_step_in(&mut baseline, epoch, plan, 1)
        .await
        .unwrap();
    let expected = semantic_snapshot(&mut baseline).await;
    assert!(!expected
        .iter()
        .find(|(t, _)| t == "undo")
        .unwrap()
        .1
        .is_empty());
    baseline.rollback().await.unwrap();
    let policy = ShadowChunkPolicy {
        max_elapsed: Duration::from_secs(30),
        ..Default::default()
    };
    let applied = writer
        .apply_shadow_chunk(epoch, plan, 0, policy)
        .await
        .unwrap();
    assert_eq!((applied.plain_steps, applied.scalar_steps), (0, 2));
    let actual = semantic_snapshot(&mut pool.acquire().await.unwrap()).await;
    assert_eq!(actual, expected);
    let active:(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(amount_sompi),0)::bigint FROM covenant_utxos WHERE status='active'").fetch_one(&pool).await.unwrap();
    assert_eq!(active, (1, 30));
    assert_eq!(cursor(&pool, plan).await, 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_uncommitted_work_is_invisible_and_cancel_rolls_back(pool: PgPool) {
    let (writer, epoch, plan) = setup(&pool, steps(vec![body(3, 0), body(4, 0)])).await;
    sqlx::raw_sql("CREATE FUNCTION shadow_v2.test_hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$; CREATE TRIGGER test_hold AFTER INSERT ON shadow_v2.acceptance_events FOR EACH ROW EXECUTE FUNCTION shadow_v2.test_hold();").execute(&pool).await.unwrap();
    let work = tokio::spawn(async move {
        writer
            .apply_shadow_chunk(epoch, plan, 0, ShadowChunkPolicy::default())
            .await
    });
    // Wait for observed database execution, not a timing-only orchestration.
    let start = std::time::Instant::now();
    loop {
        let sleeping:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep')").fetch_one(&pool).await.unwrap();
        if sleeping {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(cursor(&pool, plan).await, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.acceptance_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    work.abort();
    let _ = work.await;
    // Acquire the coordination lock to prove the abandoned transaction has
    // finished rolling back before checking its effects.
    let mut check = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM shadow_v2.control WHERE singleton FOR UPDATE")
        .execute(&mut *check)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.acceptance_events")
            .fetch_one(&mut *check)
            .await
            .unwrap(),
        0
    );
    check.rollback().await.unwrap();
    assert_eq!(cursor(&pool, plan).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn chunk_real_token_lineage_matches_scalar_balances(pool: PgPool) {
    let bodies: Vec<RestTransaction> = serde_json::from_str(include_str!(
        "../../../../fixtures/kcom-claim-tn10-live/ordered-token-and-main.json"
    ))
    .unwrap();
    let mut input = vec![];
    for body in bodies.into_iter().take(4) {
        input.push(serde_json::json!({"kind":"anchor","evidence":{"hash":body.accepting_block_hash,"score":body.accepting_block_blue_score,"time":body.accepting_block_time.unwrap_or(body.block_time),"daa":body.accepting_block_blue_score,"parents":[]}}));
        input.push(serde_json::json!({"kind":"apply","evidence":body}));
    }
    let count = input.len() as i64;
    let (writer, epoch, plan) = setup(&pool, Value::Array(input)).await;
    let mut baseline = pool.begin().await.unwrap();
    for at in 0..count {
        writer
            .apply_shadow_step_in(&mut baseline, epoch, plan, at)
            .await
            .unwrap();
    }
    let expected = semantic_snapshot(&mut baseline).await;
    assert!(
        !expected
            .iter()
            .find(|(t, _)| t == "kcc20_holders")
            .unwrap()
            .1
            .is_empty(),
        "must exercise real token balances, not only deferred evidence"
    );
    baseline.rollback().await.unwrap();
    let mut at = 0;
    while at < count {
        at += writer
            .apply_shadow_chunk(epoch, plan, at, Default::default())
            .await
            .unwrap()
            .steps();
    }
    assert_eq!(
        semantic_snapshot(&mut pool.acquire().await.unwrap()).await,
        expected
    );
}
