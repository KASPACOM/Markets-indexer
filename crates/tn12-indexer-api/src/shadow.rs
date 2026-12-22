//! Read fencing for an in-place V2 database. The coordination SHARE lock spans
//! the entire handler, including reads performed on other pooled connections.
use axum::{
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use sqlx::{PgPool, Row};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

#[derive(Clone)]
pub struct ShadowApi {
    pub pool: PgPool,
    admission: Arc<Semaphore>,
    deadline: Duration,
    allow_incomplete_reads: bool,
    serving_bank: bool,
}
impl ShadowApi {
    pub fn new(pool: PgPool) -> anyhow::Result<Self> {
        let capacity = pool.options().get_max_connections();
        anyhow::ensure!(
            capacity >= 2,
            "shadow API needs at least two database connections"
        );
        // Each admitted request holds a fence connection while its handler uses
        // another connection. Reserve capacity before taking the first lock.
        Ok(Self {
            pool,
            admission: Arc::new(Semaphore::new((capacity / 2).min(4) as usize)),
            deadline: Duration::from_secs(10),
            allow_incomplete_reads: false,
            serving_bank: false,
        })
    }
    /// Outer bank selector holds the cross-database read pin. Bank API roles
    /// have SELECT only, so they cannot take PostgreSQL row write locks.
    pub fn as_serving_bank(mut self) -> Self {
        self.serving_bank = true;
        self
    }
    pub fn with_incomplete_reads(mut self, network: &str, enabled: bool) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !enabled || network == "testnet-10",
            "incomplete reads are restricted to testnet-10"
        );
        self.allow_incomplete_reads = enabled;
        Ok(self)
    }
    #[cfg(test)]
    pub fn with_test_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }
}

pub async fn fence(State(state): State<ShadowApi>, request: Request, next: Next) -> Response {
    if request.method() == Method::OPTIONS {
        return next.run(request).await;
    }
    let _permit = match state.admission.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error":"shadow_api_busy"})),
            )
                .into_response()
        }
    };
    match tokio::time::timeout(state.deadline, fenced_read(state, request, next)).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({"error":"shadow_read_timeout"})),
        )
            .into_response(),
    }
}

async fn fenced_read(state: ShadowApi, request: Request, next: Next) -> Response {
    if request.method() == Method::OPTIONS {
        return next.run(request).await;
    }
    // Sync admission is operational metadata. Its handler takes a short read
    // fence for each observation and releases it before waiting for the writer.
    let parts: Vec<_> = request.uri().path().trim_matches('/').split('/').collect();
    if request.method() == Method::POST && matches!(parts.as_slice(), ["tx", _, "sync"]) {
        if parts[1].len() != 64 || hex::decode(parts[1]).is_err() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid_transaction_id"})),
            )
                .into_response();
        }
        return next.run(request).await;
    }
    // Normal catch-up batches also use a fenced plan. Give a short plan time
    // to publish, releasing the SHARE lock between attempts so the writer can
    // finish. The admission semaphore and outer deadline still bound resources.
    let publish_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let (mut tx, row) = loop {
        let mut tx = match state.pool.begin().await {
            Ok(tx) => tx,
            Err(_) => return unavailable(),
        };
        if sqlx::query("SET LOCAL lock_timeout='2s'")
            .execute(&mut *tx)
            .await
            .is_err()
        {
            return unavailable();
        }
        let query: &'static str = if state.serving_bank {
            "SELECT ready,generation,active_plan,checkpoint_score,history_start_score,history_start_ms,seed_manifest,revision,retained_bytes,max_retained_bytes,epoch,source_checked_at::text,extract(epoch FROM clock_timestamp()-source_checked_at)::float8 AS source_age_seconds FROM shadow_v2.control"
        } else {
            "SELECT ready,generation,active_plan,checkpoint_score,history_start_score,history_start_ms,seed_manifest,revision,retained_bytes,max_retained_bytes,epoch,source_checked_at::text,extract(epoch FROM clock_timestamp()-source_checked_at)::float8 AS source_age_seconds FROM shadow_v2.control FOR SHARE"
        };
        let row = match sqlx::query(query).fetch_one(&mut *tx).await {
            Ok(row) => row,
            Err(_) => return unavailable(),
        };
        let manifest = row.get::<Option<serde_json::Value>, _>("seed_manifest");
        let wait_for_publication = manifest.as_ref().is_some_and(|m| {
            m["format"] == "tn10-fresh-dev/1"
                && m["data_scope"] == "fresh-dev-observed"
                && m["preexisting_state_complete"] == false
        }) && row.get::<Option<i64>, _>("active_plan").is_some()
            && row
                .get::<Option<f64>, _>("source_age_seconds")
                .is_some_and(|age| (-5.0..=60.0).contains(&age))
            && !matches!(request.uri().path(), "/metrics" | "/livez")
            && tokio::time::Instant::now() < publish_deadline;
        if !wait_for_publication {
            break (tx, row);
        }
        if tx.rollback().await.is_err() {
            return unavailable();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let source_age = row.get::<Option<f64>, _>("source_age_seconds");
    let source_fresh = source_age.is_some_and(|age| (-5.0..=60.0).contains(&age));
    let consistent =
        row.get::<bool, _>("ready") && row.get::<Option<i64>, _>("active_plan").is_none();
    // A serving bank contains a historical copy of source_checked_at. Its age
    // is diagnostic, not a reason to reject health on a verified pinned bank.
    // Canonical health and explicit strict requests retain source freshness.
    let published_health = state.serving_bank
        && matches!(request.uri().path(), "/health" | "/health/live" | "/readyz")
        && request.headers().get("x-indexer-read-policy").is_none_or(|v| v != "strict");
    let ready = consistent && (source_fresh || published_health);
    let generation = row.get::<i64, _>("generation");
    let manifest = row.get::<Option<serde_json::Value>, _>("seed_manifest");
    let fresh_dev = manifest.as_ref().is_some_and(|m| {
        m["format"] == "tn10-fresh-dev/1"
            && m["data_scope"] == "fresh-dev-observed"
            && m["preexisting_state_complete"] == false
    });
    let imported_incomplete = manifest
        .as_ref()
        .is_some_and(|m| m["current_imports_incomplete"] == true);
    let history_source = if fresh_dev {
        "fresh-dev-observed"
    } else {
        "seeded-current-state-and-forward"
    };
    let start = row
        .get::<Option<i64>, _>("history_start_score")
        .unwrap_or(0);
    let start_ms = row
        .get::<Option<i64>, _>("history_start_ms")
        .unwrap_or(i64::MAX);
    let path = request.uri().path();
    let parts: Vec<_> = path.trim_matches('/').split('/').collect();
    let sync_post =
        request.method() == Method::POST && matches!(parts.as_slice(), ["tx", _, "sync"]);
    if request.method() != Method::GET
        && request.method() != Method::HEAD
        && !(fresh_dev && sync_post)
    {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            Json(json!({"error":"shadow_read_only"})),
        )
            .into_response();
    }
    if path == "/metrics" {
        let metrics=format!("shadow_ready {}\nshadow_generation {}\nshadow_epoch {}\nshadow_revision {}\nshadow_retained_evidence_bytes {}\n",u8::from(ready),generation,row.get::<i64,_>("epoch"),row.get::<i64,_>("revision"),row.get::<i64,_>("retained_bytes"));
        let metrics = format!("{metrics}shadow_source_age_seconds {}\nshadow_checkpoint_blue_score {}\nshadow_max_retained_evidence_bytes {}\nshadow_allow_incomplete_reads {}\n", source_age.unwrap_or(-1.0), row.get::<Option<i64>,_>("checkpoint_score").unwrap_or(0), row.get::<i64,_>("max_retained_bytes"),u8::from(state.allow_incomplete_reads));
        let identity: Result<(i64,i64),_> = sqlx::query_as("SELECT count(*),COALESCE(max((extract(epoch FROM clock_timestamp())*1000)::bigint-first_seen_at_ms)/1000,0)::bigint FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%'").fetch_one(&mut *tx).await;
        let metrics=match identity {
            Ok((pending,age))=>format!("{metrics}shadow_identity_pending {pending}\nshadow_identity_oldest_age_seconds {age}\n"),
            Err(_)=>return unavailable(),
        };
        return ([("content-type", "text/plain; version=0.0.4")], metrics).into_response();
    }
    if matches!(
        path,
        "/health" | "/health/live" | "/health/history" | "/readyz" | "/livez"
    ) {
        let status = if path == "/livez" || (ready && path != "/health/history") {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        return (
            status,
            Json(
                json!({"ready":ready,"generation":generation,"historyComplete":false,"incompleteReadsEnabled":state.allow_incomplete_reads,"currentImportsIncomplete":imported_incomplete,
            "historyStartBlueScore":start,"historySource":history_source,"historyStartMs":start_ms,"preexistingStateComplete":!fresh_dev,
            "checkpointBlueScore":row.get::<Option<i64>,_>("checkpoint_score"),
            "sourceAgeSeconds":source_age,
            "retainedEvidenceBytes":row.get::<i64,_>("retained_bytes"),
            "maxRetainedEvidenceBytes":row.get::<i64,_>("max_retained_bytes"),
            "reason":if ready {"ok"} else if !consistent {"recovery_in_progress"} else {"source_stale"}}),
            ),
        )
            .into_response();
    }
    if !consistent || (sync_post && !source_fresh) {
        return unavailable();
    }
    if imported_incomplete && !state.allow_incomplete_reads {
        let mut response = (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error":"current_import_coverage_incomplete", "coverage":"incomplete",
                "reason":"Current-output imports certify supplied outpoints, not complete holdings."
            })),
        )
            .into_response();
        response
            .headers_mut()
            .insert("x-indexer-coverage", HeaderValue::from_static("incomplete"));
        return response;
    }
    // Existing time-filtered contracts keep their JSON shape. Requests that
    // explicitly reach before the verified forward boundary fail, not truncate.
    let query =
        match axum::extract::Query::<std::collections::BTreeMap<String, String>>::try_from_uri(
            request.uri(),
        ) {
            Ok(query) => query.0,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error":"invalid_query"})),
                )
                    .into_response()
            }
        };
    if !state.allow_incomplete_reads
        && query
            .get("from")
            .and_then(|v| v.parse::<i64>().ok())
            .is_some_and(|v| v < start_ms)
    {
        return (StatusCode::CONFLICT,Json(json!({"error":"history_outside_coverage","historyStartBlueScore":start,"historyStartMs":start_ms}))).into_response();
    }
    // A missing lower bound is not proof of complete history. Keep the
    // current-state allowlist explicit so newly added routes fail closed.
    let current_only = matches!(
        parts.as_slice(),
        ["utxos"]
            | ["covenant-templates"]
            | ["addresses", _, "utxos"]
            | ["covenants", _, "utxos" | "evidence"]
            | ["covenants", "by-id", _, "utxos"]
            | ["kcc20", _, "utxos"]
    );
    let bounded_history = matches!(parts.as_slice(), ["kcc20", _, "activity" | "candles"])
        && query
            .get("from")
            .and_then(|v| v.parse::<i64>().ok())
            .is_some_and(|v| v >= start_ms);
    let transaction_lookup =
        sync_post || matches!(parts.as_slice(), ["tx", _] | ["tx", _, "context"]);
    if !((fresh_dev || state.allow_incomplete_reads) && fresh_dev_read_route(&parts))
        && !current_only
        && !bounded_history
        && !transaction_lookup
    {
        return (StatusCode::CONFLICT, Json(json!({"error":"history_outside_coverage",
            "historyStartBlueScore":start,"historyStartMs":start_ms,
            "reason":"route requires historical coverage not certified by the current-state seed"}))).into_response();
    }
    if transaction_lookup {
        // Axum decodes Path parameters after this middleware. Require a plain
        // 32-byte hex ID here so encoded or malformed paths cannot skip the
        // evidence check and resolve to an unverified transaction downstream.
        let id = if parts[1].len() == 64 {
            hex::decode(parts[1]).ok()
        } else {
            None
        };
        let Some(id) = id else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid_transaction_id"})),
            )
                .into_response();
        };
        let covered = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e WHERE e.txid=$1 AND e.kind='accepted' AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.kind='removed' AND r.block_hash=e.block_hash AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor)))",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .unwrap_or(false);
        if !covered && !sync_post {
            return (
                StatusCode::CONFLICT,
                Json(json!({"error":"transaction_outside_verified_coverage"})),
            )
                .into_response();
        }
    }
    match identity_read_complete(&mut tx, &parts, start).await {
        Ok(true) => {}
        Ok(false) if !state.allow_incomplete_reads => {
            let mut response=(StatusCode::SERVICE_UNAVAILABLE,Json(json!({"error":"identity_dependency_pending","coverage":"incomplete","reason":"This query overlaps unresolved transaction identity; ingestion continues."}))).into_response();
            response
                .headers_mut()
                .insert("cache-control", HeaderValue::from_static("no-store"));
            response.headers_mut().insert(
                "x-indexer-decoding-status",
                HeaderValue::from_static("pending"),
            );
            response
                .headers_mut()
                .insert("x-indexer-coverage", HeaderValue::from_static("incomplete"));
            response
                .headers_mut()
                .insert("access-control-allow-origin", HeaderValue::from_static("*"));
            return response;
        }
        Ok(false) => {}
        Err(_) => return unavailable(),
    }
    let mut response = next.run(request).await;
    // Measure the pinned observation again after the handler, without discarding
    // consistent data merely because time elapsed while it was being read.
    let source_fresh_at_response: bool = match sqlx::query_scalar(
        "SELECT COALESCE(extract(epoch FROM clock_timestamp()-$1::text::timestamptz) BETWEEN -5 AND 60,false)",
    )
    .bind(row.get::<Option<String>, _>("source_checked_at"))
    .fetch_one(&mut *tx)
    .await {
        Ok(fresh) => fresh,
        Err(_) => return unavailable(),
    };
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-indexer-source-freshness",
        HeaderValue::from_static(if source_fresh_at_response {
            "fresh"
        } else {
            "stale-or-unknown"
        }),
    );
    // Axum JSON handlers materialize their response before returning. Holding
    // this transaction prevents guarded state changes across all handler reads.
    if tx.commit().await.is_err() {
        return unavailable();
    }
    for (name, value) in [
        ("x-shadow-generation", generation.to_string()),
        ("x-history-start-blue-score", start.to_string()),
        ("x-history-start-ms", start_ms.to_string()),
        ("x-history-source", history_source.into()),
    ] {
        if let Ok(value) = HeaderValue::from_str(&value) {
            response.headers_mut().insert(name, value);
        }
    }
    if state.allow_incomplete_reads {
        response
            .headers_mut()
            .insert("x-indexer-coverage", HeaderValue::from_static("incomplete"));
        response.headers_mut().insert(
            "x-indexer-read-mode",
            HeaderValue::from_static("dev-incomplete"),
        );
        response
            .headers_mut()
            .insert("cache-control", HeaderValue::from_static("no-store"));
    }
    response
}
// Every added route needs review: some legacy GET handlers write payment state.
fn fresh_dev_read_route(parts: &[&str]) -> bool {
    matches!(
        parts,
        ["snapshot" | "covenants" | "events" | "docs" | "swagger"]
            | ["swagger-ui", ..]
            | ["api-docs", "openapi.json"]
            | ["explorer", "summary" | "search"]
            | ["covenants", _]
            | ["covenants", _, "actions" | "utxos" | "evidence"]
            | ["covenants", "by-id", _]
            | ["covenants", "by-id", _, "actions" | "utxos"]
            | ["addresses", _, "covenants" | "events" | "utxos"]
            | [
                "addresses",
                _,
                "kcc20",
                "orders" | "balances" | "portfolio" | "portfolio-assets" | "trades" | "actions"
            ]
            | [
                "kcc20",
                "wrappers"
                    | "freshness"
                    | "markets"
                    | "discovery"
                    | "market-snapshots"
                    | "listings"
                    | "bids"
            ]
            | [
                "kcc20",
                _,
                "summary"
                    | "holders"
                    | "utxos"
                    | "orderbook"
                    | "stats"
                    | "candles"
                    | "activity"
                    | "quote"
                    | "listings"
                    | "bids"
                    | "trades"
            ]
            | ["kcc20", _, "orders", _]
            | ["kcc20", "wrappers" | "fee-markets", "by-canonical", _]
            | ["kcc20", "fee-markets", _, "receipts"]
            | ["kcc20", "snapshot", "controllers", _, "claims", _]
            | ["kcom", "campaigns", _]
            | ["kcom", "campaigns", _, "participants", _]
            | ["fomo", "rounds"]
            | ["fomo", "rounds", _]
            | ["tx", _, "settlement-status"]
    )
}

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error":"shadow_recovery_in_progress"})),
    )
        .into_response()
}

/// Authenticated caller requests canonical progress; only the writer mutates
/// protocol state. Never hold a read fence while waiting for publication.
pub async fn validate_sync(pool: &PgPool, txid: &str, force: bool) -> Result<Vec<u8>, Response> {
    if force {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"forced_redecode_requires_operator"})),
        )
            .into_response());
    }
    let id = match hex::decode(txid) {
        Ok(id) if id.len() == 32 => id,
        _ => return Err(StatusCode::BAD_REQUEST.into_response()),
    };
    // Preserve the existing fresh-DEV scope. A sync hint cannot widen a seed's
    // history coverage or enable V1's independent REST writer.
    let allowed = sqlx::query_scalar::<_, bool>("SELECT COALESCE((seed_manifest->>'format'='tn10-fresh-dev/1' AND seed_manifest->>'data_scope'='fresh-dev-observed' AND seed_manifest->'preexisting_state_complete'='false'::jsonb) OR to_jsonb(c)->>'direct_sync_enabled'='true',false) FROM shadow_v2.control c")
        .fetch_one(pool).await;
    match allowed {
        Ok(true) => {}
        Ok(false) => {
            return Err((
                StatusCode::METHOD_NOT_ALLOWED,
                Json(json!({"error":"shadow_read_only"})),
            )
                .into_response())
        }
        Err(_) => return Err(unavailable()),
    }
    Ok(id)
}

pub async fn admit_sync(pool: &PgPool, txid: &str, force: bool) -> Result<Vec<u8>, Response> {
    let id = validate_sync(pool, txid, force).await?;
    let admitted = async {
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL lock_timeout='350ms'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT shadow_v2.request_tx_sync($1)")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    }
    .await;
    if let Err(error) = admitted {
        if error.as_database_error().and_then(|e| e.code()).as_deref() == Some("54000") {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"error":"shadow_sync_queue_full"})),
            )
                .into_response());
        }
        return Err(unavailable());
    }
    Ok(id)
}

pub async fn sync_status(pool: &PgPool, txid: &str, force: bool) -> Response {
    let id = match admit_sync(pool, txid, force).await {
        Ok(id) => id,
        Err(response) => return response,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut observed = None;
    loop {
        match tokio::time::timeout_at(deadline, sync_observation(pool, txid, &id)).await {
            Ok(Ok(value)) => observed = value,
            Ok(Err(error))
                if error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(|e| e.as_database_error())
                    .and_then(|e| e.code())
                    .as_deref()
                    == Some("55P03") =>
            {
                observed = None;
            }
            Ok(Err(_)) => return unavailable(),
            // The deadline ending does not invalidate the last completed
            // published observation. Its generation identifies that view;
            // it can only be pending here because success returns at once.
            Err(_) => {}
        };
        let decoded = observed.as_ref().is_some_and(|v| v["indexed"] == true);
        if decoded || tokio::time::Instant::now() >= deadline {
            let mut body = observed.unwrap_or_else(
                || json!({"indexed":false,"ingested":false,"actions":[],"actionCount":0}),
            );
            body["txidHex"] = json!(txid);
            body["pending"] = json!(!decoded);
            let queued = if decoded {
                false
            } else {
                match sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE txid=$1 AND expires_at>clock_timestamp())")
                    .bind(&id).fetch_one(pool).await {
                    Ok(queued) => queued,
                    Err(_) => return unavailable(),
                }
            };
            body["queued"] = json!(queued);
            body["syncMode"] = json!(if body["directSyncEnabled"] == true {
                "direct-transaction"
            } else {
                "canonical-feed-priority"
            });
            body["retryAfterMs"] = json!(1000);
            body["decodingStatus"] = json!(if decoded { "decoded" } else { "pending" });
            let generation = body["generation"].as_i64();
            let mut response = (
                if decoded {
                    StatusCode::OK
                } else {
                    StatusCode::ACCEPTED
                },
                [("cache-control", "no-store")],
                Json(body),
            )
                .into_response();
            if let Some(generation) = generation {
                if let Ok(value) = HeaderValue::from_str(&generation.to_string()) {
                    response.headers_mut().insert("x-shadow-generation", value);
                }
            }
            return response;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn sync_observation(
    pool: &PgPool,
    txid: &str,
    id: &[u8],
) -> anyhow::Result<Option<serde_json::Value>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET LOCAL lock_timeout='350ms'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout='2s'")
        .execute(&mut *tx)
        .await?;
    let (ready, generation, direct): (bool, i64, bool) = sqlx::query_as("SELECT ready AND active_plan IS NULL AND COALESCE(extract(epoch FROM clock_timestamp()-source_checked_at) BETWEEN -5 AND 60,false),generation,COALESCE(to_jsonb(c)->>'direct_sync_enabled'='true',false) FROM shadow_v2.control c FOR SHARE")
        .fetch_one(&mut *tx).await?;
    if !ready {
        tx.rollback().await?;
        return Ok(None);
    }
    let accepted: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e JOIN blocks b ON b.hash=e.block_hash WHERE e.txid=$1 AND e.kind='accepted' AND b.is_chain_block AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.kind='removed' AND r.block_hash=e.block_hash AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor)))")
        .bind(id).fetch_one(&mut *tx).await?;
    let actions = if accepted {
        tn12_indexer_db::repo::actions_by_txid_if_decoded(pool, txid).await?
    } else {
        None
    };
    let decoded = accepted && actions.is_some();
    let actions = actions.unwrap_or_default();
    if decoded {
        sqlx::query("DELETE FROM shadow_v2.tx_sync_requests WHERE txid=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(Some(
        json!({"indexed":decoded,"ingested":accepted,"generation":generation,"actionCount":actions.len(),"actions":actions,"directSyncEnabled":direct}),
    ))
}

/// Adapt the legacy freshness payload inside its normal handler so CORS and
/// the outer fence's coverage headers still finalize the response.
pub async fn adapt_freshness(pool: &PgPool, value: &mut serde_json::Value) -> anyhow::Result<()> {
    let exists: bool = sqlx::query_scalar("SELECT to_regnamespace('shadow_v2') IS NOT NULL")
        .fetch_one(pool)
        .await?;
    if !exists {
        return Ok(());
    }
    let row = sqlx::query("SELECT ready,active_plan,seed_manifest,generation,checkpoint_score,history_start_score,history_start_ms,extract(epoch FROM clock_timestamp()-source_checked_at)::float8 AS source_age_seconds FROM shadow_v2.control").fetch_one(pool).await?;
    let manifest = row.get::<Option<serde_json::Value>, _>("seed_manifest");
    if !manifest.as_ref().is_some_and(|m| {
        m["format"] == "tn10-fresh-dev/1"
            && m["data_scope"] == "fresh-dev-observed"
            && m["preexisting_state_complete"] == false
    }) {
        return Ok(());
    }
    let source_age = row.get::<Option<f64>, _>("source_age_seconds");
    let ready = row.get::<bool, _>("ready")
        && row.get::<Option<i64>, _>("active_plan").is_none()
        && source_age.is_some_and(|age| (-5.0..=60.0).contains(&age));
    let projections = &value["projections"];
    let counted: bool = sqlx::query_scalar("SELECT to_regclass('shadow_v2.identity_pending_count') IS NOT NULL")
        .fetch_one(pool).await?;
    let identity_pending: i64 = if counted {
        sqlx::query_scalar("SELECT pending FROM shadow_v2.identity_pending_count WHERE singleton")
            .fetch_one(pool).await?
    } else {
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%'")
            .fetch_one(pool).await?
    };
    let pending = [
        "market",
        "tokenPage",
        "activityFeed",
        "ownerOrders",
        "ownerPortfolioAssets",
    ]
    .iter()
    .any(|name| projections[*name]["pending"] != false);
    let pending = pending || identity_pending > 0;
    value["identityPending"] = json!(identity_pending);
    value["ok"] = json!(ready && !pending);
    value["stale"] = json!(!ready || pending);
    value["suggestedPollMs"] = json!(if ready && !pending { 5000 } else { 15000 });
    value["source"] = json!("vspc-checkpoint");
    value["sourceAgeSeconds"] = json!(source_age);
    value["generation"] = json!(row.get::<i64, _>("generation"));
    value["historyComplete"] = json!(false);
    value["historyStartBlueScore"] = json!(row.get::<Option<i64>, _>("history_start_score"));
    value["historyStartMs"] = json!(row.get::<Option<i64>, _>("history_start_ms"));
    value["scanner"]["cursorKey"] = json!("shadow_v2_checkpoint");
    value["scanner"]["cursorBlueScore"] = json!(row.get::<Option<i64>, _>("checkpoint_score"));
    // REST fields remain absent/false: V2 never observed a REST repair cursor.
    Ok(())
}

/// Raw-only obligations publish intake progress, never a false semantic snapshot.
/// Unknown families can only be excluded by a later, authenticated native genesis.
async fn identity_read_complete(
    conn: &mut sqlx::PgConnection,
    parts: &[&str],
    start_score: i64,
) -> anyhow::Result<bool> {
    // These routes report evidence/diagnostics or static schema, not current balances.
    if matches!(
        parts,
        ["tx", _]
            | ["kcc20", "freshness"]
            | ["tx", _, "sync"]
            | ["covenant-templates"]
            | ["covenants", _, "evidence"]
            | ["docs" | "swagger"]
            | ["swagger-ui", ..]
            | ["api-docs", "openapi.json"]
    ) {
        return Ok(true);
    }
    let last: Option<i64> = sqlx::query_scalar("SELECT max(blue_score) FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%'")
        .fetch_one(&mut *conn).await?;
    let Some(last) = last else {
        return Ok(true);
    };
    let id = match parts {
        ["covenants", id] | ["covenants", id, "utxos" | "actions"] => *id,
        ["covenants", "by-id", id] | ["covenants", "by-id", id, "utxos" | "actions"] => *id,
        ["kcc20", id, "utxos" | "activity" | "candles" | "orderbook"] => *id,
        _ => return Ok(false), // owner/global/indirect wrapper queries have broader scope
    };
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Ok(false);
    }
    let family = hex::decode(id)?;
    let pending:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE status='pending' AND covenant_ids @> ARRAY[$1]::bytea[])")
        .bind(&family).fetch_one(&mut *conn).await?;
    if pending {
        return Ok(false);
    }
    let genesis:Option<(Vec<u8>,i32,i64)>=sqlx::query_as("SELECT c.genesis_txid,c.genesis_vout,b.blue_score FROM covenants c JOIN blocks b ON b.hash=c.genesis_block WHERE c.covenant_id=$1 AND b.is_chain_block")
        .bind(&family).fetch_optional(&mut *conn).await?;
    let Some((txid, vout, score)) = genesis else {
        return Ok(false);
    };
    if score <= last || score <= start_score {
        return Ok(false);
    }
    let raw:Option<serde_json::Value>=sqlx::query_scalar("SELECT s.evidence FROM shadow_v2.acceptance_events a JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor WHERE a.txid=$1 AND a.kind='accepted' AND s.kind='apply' ORDER BY a.plan_id DESC,a.cursor DESC LIMIT 1")
        .bind(&txid).fetch_optional(&mut *conn).await?;
    let Some(raw) = raw else {
        return Ok(false);
    };
    let body: tn12_indexer_core::RestTransaction = serde_json::from_value(raw)?;
    if body.version == 0 || body.accepting_block_blue_score != Some(score as u64) {
        return Ok(false);
    }
    let Some(output) = body.outputs.iter().find(|o| o.index == vout as u64) else {
        return Ok(false);
    };
    let indexes: Vec<u64> = body
        .outputs
        .iter()
        .filter(|o| {
            o.canonical_covenant_id()
                .is_some_and(|x| x.eq_ignore_ascii_case(id))
        })
        .map(|o| o.index)
        .collect();
    let indexes = if indexes.is_empty() {
        vec![output.index]
    } else {
        indexes
    };
    let derived = tn12_indexer_core::compute_genesis_covenant_id_for_outputs_at_input(
        &body,
        output.covenant_authorizing_input().unwrap_or(0) as usize,
        &indexes,
    );
    Ok(derived.is_some_and(|x| x.eq_ignore_ascii_case(id)))
}

#[cfg(test)]
#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn evidence_identity_exemption_does_not_read_pending_queue(pool: PgPool) {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE indexer_deferred_decodes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut reader = pool.acquire().await.unwrap();
    sqlx::query("SET statement_timeout = '50ms'")
        .execute(&mut *reader)
        .await
        .unwrap();
    assert!(
        identity_read_complete(&mut reader, &["covenants", &"aa".repeat(32), "evidence"], 0)
            .await
            .unwrap()
    );
    // Ordinary reads still consult the identity gate and hit the held lock.
    assert!(identity_read_complete(&mut reader, &["kcc20", "tokens"], 0)
        .await
        .is_err());
    blocker.rollback().await.unwrap();
}
