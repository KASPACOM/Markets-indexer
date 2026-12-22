use super::*;
use axum::{
    body::{to_bytes, Body},
    routing::get,
};
use sqlx::{Connection, PgConnection};
use std::sync::atomic::{AtomicUsize, Ordering};

async fn fixture(pool: &PgPool) {
    sqlx::raw_sql("CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.serving(bank text,generation bigint,sequence bigint,reorg_epoch bigint,ready boolean,checkpoint_ms bigint,invalidation_pending boolean NOT NULL DEFAULT false); INSERT INTO shadow_v2.serving(bank,generation,sequence,reorg_epoch,ready,checkpoint_ms) VALUES('a',1,1,0,false,(extract(epoch FROM clock_timestamp())*1000)::bigint)")
        .execute(pool).await.unwrap();
}

fn read(method: &str) -> Request {
    Request::builder()
        .method(method)
        .uri("/balances")
        .body(Body::empty())
        .unwrap()
}

fn state(pool: &PgPool, calls: Arc<AtomicUsize>) -> Serving {
    let a = Router::new().route(
        "/balances",
        get(|| async {
            panic!("unpublished bank used");
            #[allow(unreachable_code)]
            "a"
        }),
    );
    let b = Router::new().route(
        "/balances",
        get(move || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                "bank-b"
            }
        }),
    );
    Serving::new(pool.clone(), [a, b])
}

async fn monitor(pool: &PgPool) -> PgConnection {
    PgConnection::connect_with(&pool.connect_options())
        .await
        .unwrap()
}

// Observe actual blocked readers before releasing the recovery barrier.
async fn waiters(conn: &mut PgConnection, count: i64) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND objid=73421001 AND NOT granted")
                .fetch_one(&mut *conn).await.unwrap();
            if n == count { return; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap();
}

async fn publish(conn: &mut PgConnection) {
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,bank='b',generation=2,sequence=2,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint")
        .execute(conn).await.unwrap();
}

async fn delayed_publication(pool: PgPool, initial_age_ms: i64, method: &'static str) {
    fixture(&pool).await;
    if initial_age_ms > 0 {
        sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=checkpoint_ms-$1")
            .bind(initial_age_ms)
            .execute(&pool)
            .await
            .unwrap();
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let state = state(&pool, calls.clone());
    let mut observer = monitor(&pool).await;
    let mut barrier = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let task = tokio::spawn(pinned_with_selection_budget(
        state,
        read(method),
        Duration::from_secs(2),
    ));
    waiters(&mut observer, 1).await;
    barrier.commit().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !task.is_finished(),
        "temporary publication gap was returned to the caller"
    );
    // Reacquiring both pins proves waiting readers do not hold recovery or bank locks.
    let mut recovery = observer.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL lock_timeout='500ms'; SELECT pg_advisory_xact_lock(73421001); SELECT pg_advisory_xact_lock(73421003)")
        .execute(&mut *recovery).await.unwrap();
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,bank='b',generation=2,sequence=2,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint")
        .execute(&mut *recovery).await.unwrap();
    recovery.commit().await.unwrap();
    let response = task.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-serving-generation"], "2");
    assert_eq!(response.headers()["x-indexer-serving-bank"], "b");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
async fn unpublished_read_waits_and_recovery_can_publish(pool: PgPool) {
    delayed_publication(pool, 0, "GET").await;
}
#[sqlx::test(migrations = false)]
async fn published_lagged_reads_return_data_without_waiting(pool: PgPool) {
    fixture(&pool).await;
    for (age, expected) in [
        (4700_i64, "fresh"),
        (19000, "fresh"),
        (31000, "stale"),
        (3600000, "stale"),
    ] {
        for method in ["GET", "HEAD"] {
            sqlx::query("UPDATE shadow_v2.serving SET ready=true,bank='b',checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-$1")
                .bind(age).execute(&pool).await.unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let response = tokio::time::timeout(
                Duration::from_secs(1),
                pinned_with_selection_budget(
                    state(&pool, calls.clone()),
                    read(method),
                    Duration::from_secs(8),
                ),
            )
            .await
            .expect("published reads must not wait for catch-up")
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["x-indexer-serving-freshness"], expected);
            assert_eq!(response.headers()["cache-control"], "no-store");
            assert!(
                response.headers()["x-indexer-serving-age-ms"]
                    .to_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
                    >= age
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            if method == "GET" {
                assert_eq!(
                    to_bytes(response.into_body(), 1024).await.unwrap(),
                    "bank-b"
                );
            }
        }
    }
}
#[sqlx::test(migrations = false)]
async fn head_uses_the_same_publication_fence(pool: PgPool) {
    delayed_publication(pool, 0, "HEAD").await;
}

#[sqlx::test(migrations = false)]
async fn published_health_reports_age_without_cutoff_but_keeps_fences(pool: PgPool) {
    fixture(&pool).await;
    // Exercise both the outer bank selector and the real inner shadow health handler.
    sqlx::raw_sql("CREATE TABLE shadow_v2.control(ready boolean,generation bigint,active_plan bigint,checkpoint_score bigint,history_start_score bigint,history_start_ms bigint,seed_manifest jsonb,revision bigint,retained_bytes bigint,max_retained_bytes bigint,epoch bigint,source_checked_at timestamptz); INSERT INTO shadow_v2.control VALUES(true,1,NULL,1,1,1,'{}',1,0,100,1,clock_timestamp()-interval '1 hour')")
        .execute(&pool).await.unwrap();
    let bank = Router::new()
        .route(
            "/health",
            get(|| async {
                panic!("health must be handled by fence");
                #[allow(unreachable_code)]
                "unused"
            }),
        )
        .route("/health/live", get(|| async { "unused" }))
        .route("/readyz", get(|| async { "unused" }))
        .layer(axum::middleware::from_fn_with_state(
            crate::shadow::ShadowApi::new(pool.clone())
                .unwrap()
                .as_serving_bank(),
            crate::shadow::fence,
        ));
    let serving = Serving::new(pool.clone(), [bank.clone(), bank]);
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=checkpoint_ms-3600000")
        .execute(&pool)
        .await
        .unwrap();
    for path in ["/health", "/health/live", "/readyz"] {
        let req = || Request::builder().uri(path).body(Body::empty()).unwrap();
        let response =
            pinned_with_selection_budget(serving.clone(), req(), Duration::from_millis(150))
                .await
                .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-indexer-serving-freshness"], "stale");
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["ready"], true);
        assert_eq!(body["historyComplete"], false);
        assert!(body["sourceAgeSeconds"].as_f64().unwrap() >= 3600.0);
        for update in [
            "UPDATE shadow_v2.serving SET invalidation_pending=true",
            "UPDATE shadow_v2.serving SET invalidation_pending=false,ready=false",
            "UPDATE shadow_v2.serving SET ready=true; UPDATE shadow_v2.control SET ready=false",
        ] {
            sqlx::raw_sql(update).execute(&pool).await.unwrap();
            assert_eq!(
                pinned_with_selection_budget(serving.clone(), req(), Duration::from_millis(100))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
        }
        sqlx::query("UPDATE shadow_v2.control SET ready=true")
            .execute(&pool)
            .await
            .unwrap();
        let strict = Request::builder()
            .uri(path)
            .header("x-indexer-read-policy", "strict")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            pinned_with_selection_budget(serving.clone(), strict, Duration::from_millis(100))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}

#[sqlx::test(migrations = false)]
async fn timeout_never_invokes_handler_and_releases_pins(pool: PgPool) {
    fixture(&pool).await;
    let calls = Arc::new(AtomicUsize::new(0));
    for offset_ms in [60000_i64, 120000_i64] {
        sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint+$1")
        .bind(offset_ms)
        .execute(&pool)
        .await
        .unwrap();
        let start = tokio::time::Instant::now();
        let response = pinned_with_selection_budget(
            state(&pool, calls.clone()),
            read("GET"),
            Duration::from_millis(150),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &to_bytes(response.into_body(), 1024).await.unwrap()
            )
            .unwrap()["error"],
            "serving_publication_timeout"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        let mut recovery = pool.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL lock_timeout='500ms'; SELECT pg_advisory_xact_lock(73421001); SELECT pg_advisory_xact_lock(73421003)").execute(&mut *recovery).await.unwrap();
        recovery.commit().await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[sqlx::test(migrations = false)]
async fn deadline_includes_pool_acquisition(pool: PgPool) {
    fixture(&pool).await;
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let held = single.acquire().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let start = tokio::time::Instant::now();
    let response = pinned_with_selection_budget(
        state(&single, calls.clone()),
        read("GET"),
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(held);
    single.close().await;
}

#[sqlx::test(migrations = false)]
async fn waiting_readers_keep_admission_bounded_and_resume_after_publication(pool: PgPool) {
    fixture(&pool).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let state = state(&pool, calls.clone());
    let mut observer = monitor(&pool).await;
    let mut barrier = observer.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..4 {
        tasks.push(tokio::spawn(dispatch(State(state.clone()), read("GET"))));
    }
    let mut lock_monitor = monitor(&pool).await;
    waiters(&mut lock_monitor, 4).await;
    barrier.commit().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(tasks.iter().all(|t| !t.is_finished()));
    for _ in 0..32 {
        tasks.push(tokio::spawn(dispatch(State(state.clone()), read("GET"))));
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while state.waiting.available_permits() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(tasks.iter().all(|t| !t.is_finished()));
    for _ in 0..4 {
        let response = dispatch(State(state.clone()), read("GET")).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &to_bytes(response.into_body(), 1024).await.unwrap()
            )
            .unwrap()["error"],
            "shadow_api_busy"
        );
    }
    publish(&mut observer).await;
    for task in tasks {
        assert_eq!(task.await.unwrap().status(), StatusCode::OK);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 36);
    assert_eq!(state.admission.available_permits(), 4);
    assert_eq!(state.waiting.available_permits(), 32);
}

#[sqlx::test(migrations = false)]
async fn queued_reads_release_capacity_on_cancellation_and_deadline(pool: PgPool) {
    fixture(&pool).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let state = state(&pool, calls.clone());
    let active = state.admission.clone().acquire_many_owned(4).await.unwrap();
    let task = tokio::spawn(dispatch(State(state.clone()), read("GET")));
    tokio::time::timeout(Duration::from_secs(1), async {
        while state.waiting.available_permits() != 31 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(state.waiting.available_permits(), 32);

    let start = tokio::time::Instant::now();
    let response =
        dispatch_with_budget(state.clone(), read("HEAD"), Duration::from_millis(100)).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(state.waiting.available_permits(), 32);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Mutations retain fail-fast admission and are never queued or replayed.
    let response = tokio::time::timeout(
        Duration::from_millis(100),
        dispatch(State(state.clone()), read("POST")),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(state.waiting.available_permits(), 32);
    drop(active);
    let mut observer = monitor(&pool).await;
    publish(&mut observer).await;
    assert_eq!(
        dispatch(State(state.clone()), read("GET")).await.status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.admission.available_permits(), 4);
}

#[sqlx::test(migrations = false)]
async fn mutation_and_database_errors_are_not_retried(pool: PgPool) {
    fixture(&pool).await;
    let state = state(&pool, Arc::new(AtomicUsize::new(0)));
    let response = tokio::time::timeout(
        Duration::from_millis(500),
        pinned_with_selection_budget(state.clone(), read("POST"), Duration::from_secs(8)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(
            &to_bytes(response.into_body(), 1024).await.unwrap()
        )
        .unwrap()["error"],
        "serving_generation_not_ready"
    );
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,bank='wrong'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(tokio::time::timeout(
        Duration::from_millis(500),
        pinned(state.clone(), read("GET"))
    )
    .await
    .unwrap()
    .is_err());
    sqlx::query("DROP TABLE shadow_v2.serving")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), pinned(state, read("GET")))
            .await
            .unwrap()
            .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn expiry_during_handler_returns_data_and_does_not_repeat_the_handler(pool: PgPool) {
    fixture(&pool).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let route = Router::new().route(
        "/balances",
        get({
            let calls = calls.clone();
            move || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(1200)).await;
                    "old"
                }
            }
        }),
    );
    let state = Serving::new(pool.clone(), [route.clone(), route]);
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-29000").execute(&pool).await.unwrap();
    let response = pinned(state, read("GET")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-serving-freshness"], "stale");
    assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), "old");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
async fn cancelled_wait_releases_admission_and_recovery_pins(pool: PgPool) {
    fixture(&pool).await;
    let state = state(&pool, Arc::new(AtomicUsize::new(0)));
    let mut observer = monitor(&pool).await;
    let mut barrier = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let task = tokio::spawn(dispatch(State(state.clone()), read("GET")));
    waiters(&mut observer, 1).await;
    barrier.commit().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!task.is_finished());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(state.admission.available_permits(), 4);
    let mut recovery = observer.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL lock_timeout='500ms'; SELECT pg_advisory_xact_lock(73421001); SELECT pg_advisory_xact_lock(73421003)").execute(&mut *recovery).await.unwrap();
    recovery.commit().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn deadline_includes_recovery_lock_acquisition(pool: PgPool) {
    fixture(&pool).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut barrier = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let start = tokio::time::Instant::now();
    let response = pinned_with_selection_budget(
        state(&pool, calls.clone()),
        read("GET"),
        Duration::from_millis(150),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    barrier.commit().await.unwrap();
}

async fn display_fixture(pool: &PgPool, age: i64) -> Serving {
    fixture(pool).await;
    sqlx::raw_sql("CREATE TABLE shadow_v2.control(direct_sync_verified boolean,direct_verified_epoch bigint,direct_verified_at timestamptz,source_checked_at timestamptz); INSERT INTO shadow_v2.control VALUES(true,0,clock_timestamp(),clock_timestamp())")
        .execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.serving SET ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-$1")
        .bind(age).execute(pool).await.unwrap();
    let bank = Router::new().route("/covenants", get(|| async { Json(json!([{"id":"kept"}])) }));
    Serving::new(pool.clone(), [bank.clone(), bank]).with_display_reads(true)
}
fn display_request() -> Request {
    Request::builder()
        .uri("/covenants")
        .header("x-indexer-read-policy", "display")
        .body(Body::empty())
        .unwrap()
}
#[sqlx::test(migrations = false)]
async fn display_and_default_reads_keep_old_data_but_explicit_strict_waits(pool: PgPool) {
    let state = display_fixture(&pool, 3_600_000).await;
    for policy in [None, Some("display"), Some("strict")] {
        let mut req = Request::builder().uri("/covenants");
        if let Some(policy) = policy {
            req = req.header("x-indexer-read-policy", policy);
        }
        let response = pinned_with_selection_budget(
            state.clone(),
            req.body(Body::empty()).unwrap(),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        if policy == Some("strict") {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        } else {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["x-indexer-freshness"], "updating");
            assert_eq!(response.headers()["cache-control"], "no-store");
        }
    }
    sqlx::query("UPDATE shadow_v2.serving SET checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-19000").execute(&pool).await.unwrap();
    let strict = Request::builder()
        .uri("/covenants")
        .header("x-indexer-read-policy", "strict")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        pinned(state, strict).await.unwrap().status(),
        StatusCode::OK
    );
}
#[sqlx::test(migrations = false)]
async fn display_reads_keep_invalidation_and_readiness_fences(pool: PgPool) {
    let state = display_fixture(&pool, 3_600_000).await;
    for (change, restore) in [
        (
            "UPDATE shadow_v2.serving SET invalidation_pending=true",
            "UPDATE shadow_v2.serving SET invalidation_pending=false",
        ),
        (
            "UPDATE shadow_v2.serving SET ready=false",
            "UPDATE shadow_v2.serving SET ready=true",
        ),
    ] {
        sqlx::query(change).execute(&pool).await.unwrap();
        let response = pinned_with_selection_budget(
            state.clone(),
            display_request(),
            Duration::from_millis(75),
        )
        .await
        .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{change}"
        );
        sqlx::query(restore).execute(&pool).await.unwrap();
    }
}
#[sqlx::test(migrations = false)]
async fn display_source_age_is_informational_and_does_not_repeat_handler(pool: PgPool) {
    let mut state = display_fixture(&pool, 3_600_000).await;
    let writer = pool.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    state.banks[0]=Router::new().route("/covenants",get(move || {
        let writer=writer.clone(); let calls=calls.clone();
        async move {
            calls.fetch_add(1,Ordering::SeqCst);
            sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()-interval '1 hour'").execute(&writer).await.unwrap();
            "verified published data"
        }
    }));
    let response = pinned(state, display_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(observed.load(Ordering::SeqCst), 1);
}
#[sqlx::test(migrations = false)]
async fn display_rollout_is_disabled_by_default(pool: PgPool) {
    let state = display_fixture(&pool, 1000).await.with_display_reads(false);
    let response = pinned(state, display_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("display_reads_disabled"));
}

#[sqlx::test(migrations = false)]
async fn display_crossing_thirty_seconds_in_handler_returns_data(pool: PgPool) {
    let mut state = display_fixture(&pool, 28_000).await;
    state.banks[0] = Router::new().route(
        "/covenants",
        get(|| async {
            tokio::time::sleep(Duration::from_millis(2200)).await;
            "verified published data"
        }),
    );
    let response = pinned(state, display_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-indexer-freshness"], "updating");
}

#[sqlx::test(migrations = false)]
async fn explicit_strict_read_crossing_thirty_seconds_is_rejected(pool: PgPool) {
    let mut state = display_fixture(&pool, 28_000).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    state.banks[0] = Router::new().route(
        "/covenants",
        get(move || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(2200)).await;
                "expired strict data must not escape"
            }
        }),
    );
    let strict = Request::builder()
        .uri("/covenants")
        .header("x-indexer-read-policy", "strict")
        .body(Body::empty())
        .unwrap();
    let response = pinned(state, strict).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(observed.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
async fn capacity_metrics_are_canonical_even_when_serving_is_not_ready(pool: PgPool) {
    fixture(&pool).await;
    sqlx::raw_sql("ALTER TABLE shadow_v2.serving ADD COLUMN checkpoint_score bigint; CREATE TABLE shadow_v2.control(checkpoint_score bigint,revision bigint,epoch bigint,source_checked_at timestamptz,retained_bytes bigint,max_retained_bytes bigint); INSERT INTO shadow_v2.control VALUES(123,456,7,NULL,90,100)")
        .execute(&pool).await.unwrap();
    let serving = Serving::new(pool.clone(), [Router::new(), Router::new()]);
    let request = Request::builder().uri("/metrics").body(Body::empty()).unwrap();
    let response = pinned(serving, request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 16384).await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("shadow_retained_evidence_bytes 90\n"));
    assert!(text.contains("shadow_max_retained_evidence_bytes 100\n"));
    assert!(text.contains("markets_capacity_probe_checked_at_seconds "));
    assert!(text.contains("shadow_ready 0\n"));
}
