use super::*;
use axum::{body::to_bytes, http::Request};
use tower::ServiceExt;

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn shadow_current_read_contracts_match_and_recovery_rejects_reads(pool: PgPool) {
    let fixture: Vec<RestTransaction> = serde_json::from_str(include_str!(
        "../../tn12-indexer-db/tests/fixtures/tn10-dense-generic-32.json"
    ))
    .unwrap();
    let writer = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    let mut tx = fixture[0].clone();
    tx.inputs.clear();
    tx.outputs.truncate(1);
    writer.persist_tx(&tx).await.unwrap();
    let state = test_state(
        Some(pool.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
    );
    let app = Router::new()
        .route("/covenants", get(list_covenants))
        .route("/utxos", get(list_active_utxos))
        .with_state(state);
    let routes = ["/utxos?limit=1", "/utxos?limit=2&offset=0"];
    let mut before = Vec::new();
    for route in routes {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(route).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        before.push(to_bytes(response.into_body(), 1024 * 1024).await.unwrap());
    }
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000")
        .bind(vec![0u8;32]).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let app = app.layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone()).unwrap(),
        shadow::fence,
    ));
    for (route, expected) in routes.into_iter().zip(before) {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(route).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-shadow-generation"], "0");
        assert_eq!(
            to_bytes(response.into_body(), 1024 * 1024).await.unwrap(),
            expected
        );
    }
    for route in [
        "/covenants?from=1",
        "/covenants?%66rom=1",
        "/covenants",
        "/events",
        "/addresses/test/events",
        "/covenants/test/actions",
        "/kcc20/test/activity",
        "/events?from=1001",
    ] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(route).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.begin_plan($1,$2,$3,20,ARRAY['ingestor','projection'],'[]')")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(vec![1u8; 32])
        .execute(&pool)
        .await
        .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn dev_incomplete_reads_preserve_available_data_and_recovery_fences(pool: PgPool) {
    use tn12_indexer_core::{RestTxInput, RestTxOutput};
    let pending = RestTransaction {
        transaction_id: hex::encode([3u8; 32]),
        version: 1,
        is_accepted: true,
        accepting_block_hash: Some(hex::encode([3u8; 32])),
        accepting_block_blue_score: Some(15),
        accepting_block_time: Some(1500),
        inputs: vec![RestTxInput {
            previous_outpoint_hash: hex::encode([4u8; 32]),
            previous_outpoint_index: "0".into(),
            previous_outpoint_script: Some(format!("aa20{}87", "71".repeat(32))),
            ..Default::default()
        }],
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 1,
            script_public_key: format!("aa20{}87", "72".repeat(32)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut observed = pending.clone();
    observed.transaction_id = hex::encode([5u8; 32]);
    observed.accepting_block_hash = Some(hex::encode([5u8; 32]));
    observed.inputs.clear();
    PgPersister::new(pool.clone())
        .persist_tx(&observed)
        .await
        .unwrap();
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,history_start_score=100,history_start_ms=10000,source_validated=true,source_checked_at=clock_timestamp(),seed_manifest=$2")
        .bind(vec![0u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('partial-api-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,200,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![3u8; 32])
    .bind(json!([{"kind":"apply","evidence":pending}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    PgPersister::new(pool.clone())
        .apply_shadow_step(epoch, plan, 0)
        .await
        .unwrap();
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
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
    let base = Router::new()
        .route("/covenants", get(list_covenants))
        .route("/utxos", get(list_active_utxos))
        .route("/kcc20/discovery", get(kcc20_discovery))
        .route("/readyz", get(|| async { "inner" }))
        .route("/metrics", get(|| async { "inner" }))
        .route("/tx/{id}", get(|| async { "must not bypass acceptance" }))
        .route(
            "/payments/proof/kcc20-discovery",
            get(|| async { "must not enable payments" }),
        )
        .with_state(test_state(
            Some(pool.clone()),
            api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
        ));
    let strict = base.clone().layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone()).unwrap(),
        shadow::fence,
    ));
    let flagged = base.clone().layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone())
            .unwrap()
            .with_incomplete_reads("testnet-10", true)
            .unwrap(),
        shadow::fence,
    ));
    for path in [
        "/covenants?from=1&limit=1&offset=0&sort=created_desc",
        "/utxos?limit=1",
        "/kcc20/discovery?limit=5&sort=created_desc",
    ] {
        let strict_response = strict
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            strict_response.status(),
            StatusCode::SERVICE_UNAVAILABLE | StatusCode::CONFLICT
        ));
        let expected = base
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let response = flagged
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(response.headers()["x-indexer-coverage"], "incomplete");
        assert_eq!(response.headers()["x-indexer-read-mode"], "dev-incomplete");
        assert_eq!(response.headers()["cache-control"], "no-store");
        let mut actual: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        let mut expected: serde_json::Value =
            serde_json::from_slice(&to_bytes(expected.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        for value in [&mut actual, &mut expected] {
            if let Some(object) = value.as_object_mut() {
                object.remove("queryDurationMs");
            }
        }
        assert_eq!(
            actual, expected,
            "flag must not filter old rows or change sorting/pagination"
        );
    }
    // Source delay changes diagnostics, not the contents of published data.
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-interval '1 hour'").execute(&pool).await.unwrap();
    for path in ["/kcc20/discovery?limit=5&sort=created_desc"] {
        let response = flagged.clone().oneshot(Request::builder().uri(path).header("x-indexer-read-consistency","last-verified").body(Body::empty()).unwrap()).await.unwrap();
        let expected = base.clone().oneshot(Request::builder().uri(path).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK,"{path}");
        assert_eq!(response.headers()["x-indexer-source-freshness"],"stale-or-unknown");
        let mut actual: serde_json::Value = serde_json::from_slice(&to_bytes(response.into_body(),1024*1024).await.unwrap()).unwrap();
        let mut expected: serde_json::Value = serde_json::from_slice(&to_bytes(expected.into_body(),1024*1024).await.unwrap()).unwrap();
        for value in [&mut actual,&mut expected] {
            if let Some(object)=value.as_object_mut() { object.remove("queryDurationMs"); }
        }
        assert_eq!(actual,expected,"{path}");
    }
    let health = flagged.clone().oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(health.status(),StatusCode::SERVICE_UNAVAILABLE);
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()").execute(&pool).await.unwrap();
    for (path, method, status) in [
        ("/covenants".into(), "POST", StatusCode::METHOD_NOT_ALLOWED),
        (
            "/payments/proof/kcc20-discovery".into(),
            "GET",
            StatusCode::CONFLICT,
        ),
        (
            format!("/tx/%61{}", "a".repeat(62)),
            "GET",
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/tx/{}", "ff".repeat(32)),
            "GET",
            StatusCode::CONFLICT,
        ),
    ] {
        let response = flagged
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
    let response = flagged
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics.contains("shadow_allow_incomplete_reads 1"));
    assert!(metrics.contains("shadow_identity_pending 1"));
    assert!(shadow::ShadowApi::new(pool.clone())
        .unwrap()
        .with_incomplete_reads("mainnet", true)
        .is_err());
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-interval '2 minutes'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let response = flagged
        .clone()
        .oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('partial-api-recovery')")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,201,ARRAY['ingestor','projection'],'[]') FROM shadow_v2.control")
        .bind(epoch).bind(vec![6u8;32]).execute(&pool).await.unwrap();
    let response = flagged
        .oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "flag must not expose a recovery generation"
    );
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn current_import_incompleteness_survives_empty_pending_queue_and_recovery(pool: PgPool) {
    let fixture: Vec<RestTransaction> = serde_json::from_str(include_str!(
        "../../tn12-indexer-db/tests/fixtures/tn10-dense-generic-32.json"
    ))
    .unwrap();
    let mut observed = fixture[0].clone();
    observed.inputs.clear();
    observed.outputs.truncate(1);
    PgPersister::new(pool.clone())
        .persist_tx(&observed)
        .await
        .unwrap();
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$1,checkpoint_score=10,history_start_hash=$1,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![0u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false,"current_imports_incomplete":true}))
        .execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pending, 0,
        "coverage remains incomplete even without deferred decodes"
    );
    let base = Router::new()
        .route("/utxos", get(list_active_utxos))
        .route("/readyz", get(|| async { "inner" }))
        .with_state(test_state(
            Some(pool.clone()),
            api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
        ));
    let strict = base.clone().layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone()).unwrap(),
        shadow::fence,
    ));
    let flagged = base.clone().layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone())
            .unwrap()
            .with_incomplete_reads("testnet-10", true)
            .unwrap(),
        shadow::fence,
    ));
    let request = || {
        Request::builder()
            .uri("/utxos?limit=1")
            .body(Body::empty())
            .unwrap()
    };
    let rejected = strict.oneshot(request()).await.unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rejected.headers()["x-indexer-coverage"], "incomplete");
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(error["error"], "current_import_coverage_incomplete");
    let expected = base.oneshot(request()).await.unwrap();
    assert_eq!(expected.status(), StatusCode::OK);
    let response = flagged.clone().oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-coverage"], "incomplete");
    assert_eq!(response.headers()["x-indexer-read-mode"], "dev-incomplete");
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(
        to_bytes(response.into_body(), 1024 * 1024).await.unwrap(),
        to_bytes(expected.into_body(), 1024 * 1024).await.unwrap()
    );
    let health = flagged
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let health: serde_json::Value =
        serde_json::from_slice(&to_bytes(health.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    assert_eq!(health["currentImportsIncomplete"], true);
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('current-import-api-recovery')")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.begin_plan($1,$2,$3,11,ARRAY['ingestor','projection'],'[]')")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(vec![1u8; 32])
        .execute(&pool)
        .await
        .unwrap();
    let recovering = flagged.oneshot(request()).await.unwrap();
    assert_eq!(
        recovering.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "incomplete reads must still reject an unpublished recovery generation"
    );
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn shadow_current_read_contracts_bound_admission_and_release_timed_out_fences(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000")
        .bind(vec![0u8;32]).execute(&pool).await.unwrap();
    let small = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let (started, mut receiver) = tokio::sync::mpsc::channel(1);
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let handler_pool = small.clone();
    let handler_release = release.clone();
    let app = Router::new()
        .route(
            "/utxos",
            get(move || {
                let pool = handler_pool.clone();
                let started = started.clone();
                let release = handler_release.clone();
                async move {
                    // The handler must still get a connection while its read fence is held.
                    sqlx::query("SELECT 1").execute(&pool).await.unwrap();
                    started.send(()).await.unwrap();
                    let _permit = release.acquire_owned().await.unwrap();
                    "ok"
                }
            }),
        )
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(small.clone()).unwrap(),
            shadow::fence,
        ));
    let first = tokio::spawn(
        app.clone().oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        ),
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("shadow_api_busy"));
    release.add_permits(1);
    assert_eq!(first.await.unwrap().unwrap().status(), StatusCode::OK);

    let stalled = Router::new()
        .route(
            "/utxos",
            get(|| async { std::future::pending::<&'static str>().await }),
        )
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(small.clone())
                .unwrap()
                .with_test_deadline(std::time::Duration::from_millis(100)),
            shadow::fence,
        ));
    let response = stalled
        .oneshot(
            Request::builder()
                .uri("/utxos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    // A timeout must drop the SHARE lock, otherwise recovery cannot acquire it.
    let mut transaction = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout='2s'")
        .execute(&mut *transaction)
        .await
        .unwrap();
    sqlx::query("SELECT * FROM shadow_v2.control FOR UPDATE")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
    small.close().await;
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn shadow_current_read_contracts_transaction_paths_cannot_skip_evidence(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,history_start_ms=1000")
        .bind(vec![0u8;32]).execute(&pool).await.unwrap();
    // Typed Path uses the same percent decoding as events_by_txid. A sentinel
    // isolates middleware admission from the handler's database/JSON behavior.
    async fn echo(axum::extract::Path(txid): axum::extract::Path<String>) -> String {
        txid
    }
    let app = Router::new()
        .route("/tx/{txid}", get(echo))
        .route("/tx/{txid}/context", get(echo))
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let txid = "ab".repeat(32);
    let encoded = format!("%61{}", &txid[1..]);
    let fully_encoded = txid
        .bytes()
        .map(|b| format!("%{b:02x}"))
        .collect::<String>();
    let malformed = [
        encoded,
        fully_encoded,
        "ab".repeat(31),
        "ab".repeat(33),
        "g".repeat(64),
        "%zz".to_owned(),
        "%2f".to_owned(),
        "%2561".to_owned(),
    ];
    for suffix in ["", "/context"] {
        for id in &malformed {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/tx/{id}{suffix}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{id}{suffix}");
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], "invalid_transaction_id");
        }
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/tx/{txid}{suffix}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], "transaction_outside_verified_coverage");
    }
    let plan: i64 = sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,0) RETURNING id")
        .bind(vec![0u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,0,'accepted',$2,$3)")
        .bind(plan).bind(hex::decode(&txid).unwrap()).bind(vec![0u8;32]).execute(&pool).await.unwrap();
    for suffix in ["", "/context"] {
        for id in [&txid, &txid.to_uppercase()] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/tx/{id}{suffix}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["x-shadow-generation"], "0");
            assert_eq!(
                to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
                id.as_bytes()
            );
        }
    }
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn shadow_current_read_contracts_route_families_fail_closed(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,history_start_ms=1000")
        .bind(vec![0u8;32]).execute(&pool).await.unwrap();
    // A permissive handler must never be reached for unverified route families.
    let app = Router::new()
        .fallback(|| async { StatusCode::NO_CONTENT })
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let current = [
        "/utxos",
        "/covenant-templates",
        "/addresses/a/utxos",
        "/covenants/a/utxos",
        "/covenants/by-id/a/utxos",
        "/kcc20/a/utxos",
    ];
    for method in ["GET", "HEAD"] {
        for path in current {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{method} {path}");
        }
    }
    for path in ["/kcc20/a/activity", "/kcc20/a/candles"] {
        for (query, expected) in [
            ("", StatusCode::CONFLICT),
            ("?from=999", StatusCode::CONFLICT),
            ("?from=bad", StatusCode::CONFLICT),
            ("?from=", StatusCode::CONFLICT),
            ("?%66rom=999", StatusCode::CONFLICT),
            ("?from=1000", StatusCode::NO_CONTENT),
            ("?%66rom=1000", StatusCode::NO_CONTENT),
            ("?from=1001", StatusCode::NO_CONTENT),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("{path}{query}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{path}{query}");
        }
    }
    let denied = [
        "/events",
        "/addresses/a/events",
        "/covenants",
        "/covenants/a",
        "/covenants/a/actions",
        "/covenants/by-id/a",
        "/covenants/by-id/a/actions",
        "/addresses/a/covenants",
        "/explorer/summary",
        "/explorer/search",
        "/snapshot",
        "/swagger",
        "/docs",
        "/payments/pricing",
        "/payments/metrics",
        "/payments/debug",
        "/payments/direct-proofs/a",
        "/payments/receipts/a",
        "/payments/channels/a",
        "/payments/settlements/a",
        "/payments/proof/kcc20-discovery",
        "/kcom/campaigns/a",
        "/kcom/campaigns/a/participants/b",
        "/fomo/rounds",
        "/fomo/rounds/a",
        "/kcc20/wrappers",
        "/kcc20/wrappers/by-canonical/a",
        "/kcc20/fee-markets/by-canonical/a",
        "/kcc20/fee-markets/a/receipts",
        "/kcc20/snapshot/controllers/a/claims/b",
        "/kcc20/a/summary",
        "/kcc20/a/holders",
        "/kcc20/freshness",
        "/kcc20/markets",
        "/kcc20/discovery",
        "/kcc20/market-snapshots",
        "/kcc20/a/orderbook",
        "/kcc20/a/stats",
        "/kcc20/a/quote",
        "/kcc20/a/orders/b",
        "/kcc20/a/listings",
        "/kcc20/a/bids",
        "/kcc20/listings",
        "/kcc20/bids",
        "/kcc20/a/trades",
        "/addresses/a/kcc20/orders",
        "/addresses/a/kcc20/balances",
        "/addresses/a/kcc20/portfolio",
        "/addresses/a/kcc20/portfolio-assets",
        "/addresses/a/kcc20/trades",
        "/addresses/a/kcc20/actions",
        "/tx/a/settlement-status",
        "/utxos/extra",
        "/future-unreviewed-route",
    ];
    for path in denied {
        for query in ["", "?from=1000"] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("{path}{query}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CONFLICT, "{path}{query}");
            let body = to_bytes(response.into_body(), 2048).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], "history_outside_coverage");
        }
    }
    for method in ["POST", "PUT", "PATCH", "DELETE"] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/utxos")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    }
    sqlx::query("UPDATE shadow_v2.control SET ready=false")
        .execute(&pool)
        .await
        .unwrap();
    for path in current.into_iter().chain([
        "/kcc20/a/activity?from=1000",
        "/kcc20/a/candles?from=1000",
        "/events",
    ]) {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_read_scope_preserves_filters_and_recovery_fences(pool: PgPool) {
    let state = test_state(
        Some(pool.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
    );
    let app = Router::new()
        .route("/covenants", get(list_covenants))
        .route(
            "/payments/proof/kcc20-discovery",
            get(|| async { StatusCode::IM_A_TEAPOT }),
        )
        .with_state(state);
    let paths = [
        "/covenants?limit=1&offset=0&sort=created_desc&classification=covenant",
        "/covenants?limit=2&offset=1&sort=created_asc&active=true&q=dev",
    ];
    let mut expected = Vec::new();
    for path in paths {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        expected.push(to_bytes(response.into_body(), 1024 * 1024).await.unwrap());
    }
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let app = app.layer(middleware::from_fn_with_state(
        shadow::ShadowApi::new(pool.clone()).unwrap(),
        shadow::fence,
    ));
    for (path, body) in paths.into_iter().zip(expected) {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-history-source"], "fresh-dev-observed");
        assert_eq!(response.headers()["x-history-start-ms"], "1000");
        assert_eq!(
            to_bytes(response.into_body(), 1024 * 1024).await.unwrap(),
            body
        );
    }
    for (method, path, status) in [
        ("GET", "/covenants?from=999", StatusCode::CONFLICT),
        ("POST", "/covenants", StatusCode::METHOD_NOT_ALLOWED),
        (
            "GET",
            "/payments/proof/kcc20-discovery",
            StatusCode::CONFLICT,
        ),
        ("GET", "/unknown-new-route", StatusCode::CONFLICT),
        (
            "HEAD",
            "/payments/proof/kcc20-discovery",
            StatusCode::CONFLICT,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
    sqlx::query("UPDATE shadow_v2.control SET ready=false")
        .execute(&pool)
        .await
        .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/covenants")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_sync_queues_without_independent_canonical_writes(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$1,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let state = test_state(
        Some(pool.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
    );
    let app = Router::new()
        .route("/tx/{txid}/sync", post(tx_sync))
        .route("/readyz", get(readyz))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let id = "ab".repeat(32);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/tx/{id}/sync"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["pending"], true);
    assert_eq!(body["indexed"], false);
    assert_eq!(body["queued"], true);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT revision FROM shadow_v2.control")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tn10_direct_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    for path in [
        format!("/tx/{id}/sync?force=true"),
        format!("/tx/%61{}/sync", &id[1..]),
        "/tx/bad/sync".into(),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-interval '61 seconds'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp(),seed_manifest='{}'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/tx/{id}/sync"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_sync_distinguishes_decoded_deferred_and_removed(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],4,0) RETURNING id")
        .bind(vec![1u8;32]).fetch_one(&pool).await.unwrap();
    for id in 1u8..=4 {
        sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,10,10,'{}',1000,$2,1000)")
            .bind(vec![id;32]).bind(id != 3).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,$2,'accepted',$3,$3)")
            .bind(plan).bind(i64::from(id)-1).bind(vec![id;32]).execute(&pool).await.unwrap();
    }
    let removed:i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,0) RETURNING id").bind(vec![4u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,block_hash) VALUES($1,0,'removed',$2)").bind(removed).bind(vec![4u8;32]).execute(&pool).await.unwrap();
    // Restoring this block's header for another direct TX must not resurrect
    // the revoked processing receipt for TX 4.
    let restored:i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,0) RETURNING id").bind(vec![4u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,0,'accepted',$2,$3)").bind(restored).bind(vec![5u8;32]).bind(vec![4u8;32]).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$1,10,'{}','{}','missing preimage','pending')")
        .bind(vec![2u8;32]).execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$1,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let app = Router::new()
        .route("/tx/{txid}/sync", post(tx_sync))
        .with_state(test_state(
            Some(pool.clone()),
            api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
        ))
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    for (id, status, ingested, indexed) in [
        (1u8, StatusCode::OK, true, true),
        (2, StatusCode::ACCEPTED, true, false),
        (3, StatusCode::ACCEPTED, false, false),
        (4, StatusCode::ACCEPTED, false, false),
        (5, StatusCode::OK, true, true),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/tx/{}/sync", hex::encode([id; 32])))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(body["ingested"], ingested);
        assert_eq!(body["indexed"], indexed);
        assert_eq!(body["pending"], !indexed);
        assert_eq!(body["queued"], !indexed);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT revision FROM shadow_v2.control")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tn10_direct_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_reads_wait_for_short_publication_without_holding_writer_lock(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    let plan: i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],0,0) RETURNING id")
        .bind(vec![1u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=false,active_plan=$1,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$2,history_start_score=10,history_start_ms=1000,seed_manifest=$3")
        .bind(plan).bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let app = Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let request = tokio::spawn(
        app.clone().oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        ),
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !request.is_finished(),
        "an unpublished generation must not be served"
    );
    tokio::time::timeout(
        std::time::Duration::from_millis(500),
        sqlx::query("UPDATE shadow_v2.control SET active_plan=NULL,ready=true,generation=1")
            .execute(&pool),
    )
    .await
    .unwrap()
    .unwrap();
    let response = request.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["generation"], 1);
    sqlx::query("UPDATE shadow_v2.control SET active_plan=$1,ready=false")
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        app.oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_freshness_uses_vspc_without_fabricating_rest_observations(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    // Migrations enqueue projection bootstrap work. This fixture represents a
    // published generation after all five projection consumers have caught up.
    let dirty_target: i64 =
        sqlx::query_scalar("SELECT COALESCE(MAX(id), 0)::BIGINT FROM kcc20_projection_dirty")
            .fetch_one(&pool)
            .await
            .unwrap();
    for projection in [
        "market",
        "token_page",
        "activity_feed",
        "owner_orders",
        "owner_portfolio_assets",
    ] {
        repo::mark_kcc20_projection_refreshed_for(&pool, projection, dirty_target)
            .await
            .unwrap();
    }
    let app = Router::new()
        .route("/kcc20/freshness", get(kcc20_freshness))
        .with_state(test_state(
            Some(pool.clone()),
            api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
        ))
        .layer(tower_http::cors::CorsLayer::permissive())
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/kcc20/freshness")
                .header("Origin", "https://dev-markets.kaspa.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    assert_eq!(response.headers()["x-history-source"], "fresh-dev-observed");
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["stale"], false);
    assert_eq!(body["historyComplete"], false);
    assert_eq!(body["source"], "vspc-checkpoint");
    assert_eq!(body["scanner"]["cursorBlueScore"], 10);
    assert_eq!(body["scanner"]["restObservationFresh"], false);
    assert!(body["scanner"]["restDatabaseBlueScore"].is_null());
    sqlx::query("INSERT INTO kcc20_projection_dirty(reason, created_at_ms) VALUES ('freshness-regression', 1000)")
        .execute(&pool).await.unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/kcc20/freshness")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["stale"], true);
    assert_eq!(body["projections"]["ownerOrders"]["pending"], true);
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-interval '61 seconds'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/kcc20/freshness")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn identity_pending_fences_aggregates_but_allows_proven_later_native_genesis(pool: PgPool) {
    use tn12_indexer_core::{compute_genesis_covenant_id_for_output, RestTxInput, RestTxOutput};
    let mut body = RestTransaction {
        transaction_id: hex::encode([7u8; 32]),
        version: 1,
        is_accepted: true,
        accepting_block_hash: Some(hex::encode([7u8; 32])),
        accepting_block_blue_score: Some(20),
        accepting_block_time: Some(2000),
        inputs: vec![RestTxInput {
            previous_outpoint_hash: hex::encode([8u8; 32]),
            previous_outpoint_index: "0".into(),
            previous_outpoint_script: Some(format!("20{}ac", "71".repeat(32))),
            ..Default::default()
        }],
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 1,
            script_public_key: format!("aa20{}87", "72".repeat(32)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let family = compute_genesis_covenant_id_for_output(&body, 0).unwrap();
    body.outputs[0].covenant_id = Some(family.clone());
    let mut blocked = body.clone();
    blocked.transaction_id = hex::encode([3u8; 32]);
    blocked.accepting_block_hash = Some(hex::encode([3u8; 32]));
    blocked.accepting_block_blue_score = Some(15);
    blocked.inputs[0].previous_outpoint_script = Some(format!("aa20{}87", "71".repeat(32)));
    blocked.outputs[0].covenant_id = Some(hex::encode([4u8; 32]));
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,history_start_score=10,history_start_ms=1000,source_validated=true,source_checked_at=clock_timestamp(),seed_manifest=$2")
        .bind(vec![0u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('api-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,20,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0u8; 32])
    .bind(vec![7u8; 32])
    .bind(json!([{"kind":"apply","evidence":blocked},{"kind":"apply","evidence":body}]))
    .fetch_one(&pool)
    .await
    .unwrap();
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    writer.apply_shadow_step(epoch, plan, 1).await.unwrap();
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
    let app = Router::new()
        .route("/utxos", get(list_active_utxos))
        .route(
            "/covenants/{id}",
            get(|| async { Json(json!({"passedFence":true})) }),
        )
        .route("/metrics", get(|| async { "inner" }))
        .route("/readyz", get(|| async { "inner" }))
        .with_state(test_state(
            Some(pool.clone()),
            api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
        ))
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    for (path, status) in [
        ("/utxos".into(), StatusCode::SERVICE_UNAVAILABLE),
        (
            format!("/covenants/{}", hex::encode([4u8; 32])),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (format!("/covenants/{family}"), StatusCode::OK),
        (
            format!("/covenants/%{}{}", &family[..2], &family[2..]),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        ("/readyz".into(), StatusCode::OK),
    ] {
        let response = app
            .clone()
            .clone()
            .oneshot(Request::builder().uri(&path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
    }
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let text = String::from_utf8(
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(text.contains("shadow_identity_pending 1"));
    // A later unknown obligation removes the chronological disjointness proof.
    sqlx::query("UPDATE indexer_deferred_decodes SET blue_score=21 WHERE status='pending'")
        .execute(&pool)
        .await
        .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/covenants/{family}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_sync_wakes_writer_and_waits_without_holding_publication_fence(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
    let id = vec![7u8;32];
    let plan: i64 = sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,0) RETURNING id")
        .bind(&id).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,10,10,'{}',1000,true,1000)")
        .bind(&id).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,0,'accepted',$2,$2)")
        .bind(plan).bind(&id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=false,active_plan=$1,checkpoint_hash=$3,source_validated=true,source_checked_at=clock_timestamp(),seed_manifest=$2")
        .bind(plan).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).bind(&id).execute(&pool).await.unwrap();
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
    listener.listen("shadow_v2_tx_sync").await.unwrap();
    let publisher_pool = pool.clone();
    let publisher = tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(3), listener.recv()).await.unwrap().unwrap();
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests").fetch_one(&publisher_pool).await.unwrap(),1);
        let mut tx = publisher_pool.begin().await.unwrap();
        sqlx::query("SET LOCAL lock_timeout='500ms'").execute(&mut *tx).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET ready=true,active_plan=NULL,generation=42,source_checked_at=clock_timestamp()")
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    });
    let app = Router::new().route("/tx/{txid}/sync",post(tx_sync))
        .with_state(test_state(Some(pool.clone()),api_payments::ApiPaymentPolicyCatalog::new(false,"testnet-10",0)))
        .layer(middleware::from_fn_with_state(shadow::ShadowApi::new(pool.clone()).unwrap(),shadow::fence));
    let response = app.oneshot(Request::builder().method("POST").uri(format!("/tx/{}/sync",hex::encode(id))).body(Body::empty()).unwrap()).await.unwrap();
    publisher.await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    let body: serde_json::Value=serde_json::from_slice(&to_bytes(response.into_body(),1024*1024).await.unwrap()).unwrap();
    assert_eq!(body["indexed"],true);
    assert_eq!(body["queued"],false);
    assert_eq!(body["generation"],42);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn fresh_dev_sync_split_queues_on_canonical_and_pins_read_only_receipts(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("ALTER TABLE shadow_v2.control ADD COLUMN direct_verified_at timestamptz; ALTER TABLE shadow_v2.control ADD COLUMN direct_verified_epoch bigint; CREATE TABLE shadow_v2.direct_publications(txid bytea,block_hash bytea,plan_id bigint,actions jsonb); CREATE TABLE shadow_v2.completions(plan_id bigint,sequence bigint,reorg_epoch bigint); CREATE TABLE shadow_v2.serving(bank text, generation bigint, checkpoint_ms bigint, ready boolean, invalidation_pending boolean,sequence bigint,reorg_epoch bigint); INSERT INTO shadow_v2.serving VALUES('a',7,0,false,false,7,0)")
        .execute(&pool).await.unwrap();
    let plan: i64 = sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],2,0) RETURNING id")
        .bind(vec![1u8;32]).fetch_one(&pool).await.unwrap();
    for id in 1u8..=2 {
        sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,10,10,'{}',1000,true,1000)")
            .bind(vec![id;32]).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,$2,'accepted',$3,$3)")
            .bind(plan).bind(i64::from(id)-1).bind(vec![id;32]).execute(&pool).await.unwrap();
    }
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$1,10,'{}','{}','missing preimage','pending')")
        .bind(vec![2u8;32]).execute(&pool).await.unwrap();
    // Format-2 canonical control never publishes API readiness itself.
    sqlx::query("UPDATE shadow_v2.control SET ready=false,seed_manifest=$1")
        .bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let bank = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    assert!(
        sqlx::query("INSERT INTO shadow_v2.tx_sync_requests(txid) VALUES($1)")
            .bind(vec![9u8; 32])
            .execute(&bank)
            .await
            .is_err()
    );
    let mut state = test_state(
        Some(bank.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
    );
    state.channel_sync_guard = Arc::new(ApiPaymentChannelSyncGuard::new(
        Some("split-sync-fixture".into()),
        60,
    ));
    let inner = Router::new()
        .route("/tx/{txid}/sync", post(tx_sync))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(bank.clone())
                .unwrap()
                .as_serving_bank(),
            shadow::fence,
        ));
    let app = Router::new().fallback(serving::dispatch).with_state(
        serving::Serving::new(pool.clone(), [inner.clone(), inner])
            .with_sync_banks([bank.clone(), bank.clone()]),
    );
    let request = |id: u8, auth: bool| {
        let mut builder = Request::builder()
            .method("POST")
            .uri(format!("/tx/{}/sync", hex::encode([id; 32])));
        if auth {
            builder = builder.header("authorization", "Bearer split-sync-fixture");
        }
        builder.body(Body::empty()).unwrap()
    };
    assert_eq!(
        app.clone()
            .oneshot(request(1, false))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let response = app.clone().oneshot(request(1, true)).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["indexed"], false);
    assert_eq!(body["queued"], true);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint").execute(&pool).await.unwrap();
    let response = app.clone().oneshot(request(1, true)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-shadow-generation"], "7");
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["indexed"], true);
    assert_eq!(body["ingested"], true);
    assert_eq!(body["queued"], false);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let response = app.clone().oneshot(request(2, true)).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["ingested"], true);
    assert_eq!(body["indexed"], false);
    sqlx::query("UPDATE shadow_v2.serving SET invalidation_pending=true")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        app.clone()
            .oneshot(request(1, true))
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    sqlx::query("UPDATE shadow_v2.serving SET invalidation_pending=false,checkpoint_ms=0")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        app.clone().oneshot(request(1, true)).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT revision FROM shadow_v2.control")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tn10_direct_sync_requests")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    // A canonical commit is insufficient until its completion reaches the bank.
    sqlx::query("UPDATE shadow_v2.control SET active_plan=$1,owner_id='fixture',heartbeat_at=clock_timestamp(),epoch=1,direct_sync_verified=true,direct_verified_at=clock_timestamp(),direct_verified_epoch=0").bind(plan).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT shadow_v2.fence(1,$1)").bind(plan).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES($1,$1,100,'{}','fixture',$2)").bind(vec![1u8;32]).bind(plan).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET active_plan=NULL,owner_id=NULL,heartbeat_at=NULL").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.direct_publications VALUES($1,$1,$2,'[]')").bind(vec![1u8;32]).bind(plan).execute(&pool).await.unwrap();
    assert_eq!(app.clone().oneshot(request(1,true)).await.unwrap().status(), StatusCode::ACCEPTED);
    sqlx::query("INSERT INTO shadow_v2.completions VALUES($1,8,0)").bind(plan).execute(&pool).await.unwrap();
    // The global bank is still at sequence 7. Exact transaction publication
    // must not wait behind unrelated ordered projection backlog.

    let response = app.clone().oneshot(request(1,true)).await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&to_bytes(response.into_body(),1024*1024).await.unwrap()).unwrap();
    assert_eq!(body["verificationScope"], "accepted-transaction");
    assert_eq!(body["historicalCheckpointFresh"],false);
    assert_eq!(body["currentStateVerified"],false);
    // Later historical absorption retires the ahead obligation, not the proof.
    sqlx::query("UPDATE shadow_v2.control SET active_plan=$1,owner_id='fixture',heartbeat_at=clock_timestamp()").bind(plan).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT shadow_v2.fence(1,$1)").bind(plan).execute(&mut *tx).await.unwrap();
    sqlx::query("DELETE FROM shadow_v2.direct_sync").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET active_plan=NULL,owner_id=NULL,heartbeat_at=NULL").execute(&pool).await.unwrap();
    assert_eq!(app.clone().oneshot(request(1,true)).await.unwrap().status(),StatusCode::OK);
    // The real backend follows POST with GET /tx/{id}; it receives the same
    // accepted-action array without widening access to token/balance endpoints.
    let response = app.clone().oneshot(Request::builder().uri(format!("/tx/{}",hex::encode([1u8;32]))).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-verification-scope"],"accepted-transaction");
    assert_eq!(app.clone().oneshot(Request::builder().uri("/balances").body(Body::empty()).unwrap()).await.unwrap().status(),StatusCode::SERVICE_UNAVAILABLE);
    for query in [
        "UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()-interval '61 seconds'",
        "UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp(),direct_sync_verified=false",
        "UPDATE shadow_v2.control SET direct_sync_verified=true; UPDATE shadow_v2.serving SET reorg_epoch=1",
        "UPDATE shadow_v2.serving SET reorg_epoch=0,invalidation_pending=true",
    ] {
        sqlx::raw_sql(query).execute(&pool).await.unwrap();
        assert_eq!(app.clone().oneshot(request(1,true)).await.unwrap().status(),StatusCode::ACCEPTED);
    }
    bank.close().await;
}


#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn source_freshness_header_ages_during_handler_without_rejecting_data(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp()-interval '59 seconds',checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    let app = Router::new().route("/kcc20/markets",get(|| async {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        Json(json!({"utxos":["published-output"]}))
    })).layer(middleware::from_fn_with_state(shadow::ShadowApi::new(pool.clone()).unwrap(),shadow::fence));
    let response = app.oneshot(Request::builder().uri("/kcc20/markets").header("x-indexer-read-consistency","last-verified").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-source-freshness"],"stale-or-unknown");
    let body: serde_json::Value = serde_json::from_slice(&to_bytes(response.into_body(),1024).await.unwrap()).unwrap();
    assert_eq!(body,json!({"utxos":["published-output"]}));
}


#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn last_verified_source_policy_keeps_readiness_and_coverage_separate(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_validated=true,source_checked_at=clock_timestamp(),checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000,seed_manifest=$2")
        .bind(vec![1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","data_scope":"fresh-dev-observed","preexisting_state_complete":false})).execute(&pool).await.unwrap();
    sqlx::raw_sql("CREATE SCHEMA serving_v2; CREATE TABLE serving_v2.bank(verified boolean,building boolean); INSERT INTO serving_v2.bank VALUES(true,false)").execute(&pool).await.unwrap();
    let count=Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app=Router::new().route("/kcc20/markets",get({let count=count.clone();move || {count.fetch_add(1,std::sync::atomic::Ordering::SeqCst);async {Json(json!([]))}}}))
        .route("/readyz",get(|| async {"unexpected"}))
        .route("/health/live",get(|| async {"unexpected"}))
        .layer(middleware::from_fn_with_state(shadow::ShadowApi::new(pool.clone()).unwrap().as_serving_bank().with_incomplete_reads("testnet-10",true).unwrap(),shadow::fence));
    for age in [2_i64,10,60,600] {
        sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-make_interval(secs=>$1::double precision)").bind(age as f64).execute(&pool).await.unwrap();
        let request=|| Request::builder().uri("/kcc20/markets").header("x-indexer-read-consistency","last-verified").body(Body::empty()).unwrap();
        let before=count.load(std::sync::atomic::Ordering::SeqCst);
        let response=app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        assert_eq!(response.headers()["x-indexer-coverage"],"incomplete");
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst),before+1);
        let response=app.clone().oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        let body:serde_json::Value=serde_json::from_slice(&to_bytes(response.into_body(),4096).await.unwrap()).unwrap();
        assert_eq!(body["ready"],true);
        if age>=60 {
            for path in ["/health/live","/kcc20/markets"] {
                let response=app.clone().oneshot(Request::builder().uri(path).header("x-indexer-read-consistency","current").body(Body::empty()).unwrap()).await.unwrap();
                assert_eq!(response.status(),StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }
    for (verified,building) in [(false,false),(true,true)] {
        sqlx::query("UPDATE serving_v2.bank SET verified=$1,building=$2").bind(verified).bind(building).execute(&pool).await.unwrap();
        for path in ["/readyz","/kcc20/markets"] {
            let response=app.clone().oneshot(Request::builder().uri(path).header("x-indexer-read-consistency","last-verified").body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(),StatusCode::SERVICE_UNAVAILABLE);
        }
    }
}
