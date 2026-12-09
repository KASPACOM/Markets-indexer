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
        })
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
        let row=match sqlx::query("SELECT ready,generation,active_plan,checkpoint_score,history_start_score,history_start_ms,seed_manifest,revision,retained_bytes,max_retained_bytes,epoch,source_checked_at::text,extract(epoch FROM clock_timestamp()-source_checked_at)::float8 AS source_age_seconds FROM shadow_v2.control FOR SHARE")
            .fetch_one(&mut *tx).await {Ok(row)=>row,Err(_)=>return unavailable()};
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
    let ready = row.get::<bool, _>("ready")
        && row.get::<Option<i64>, _>("active_plan").is_none()
        && source_fresh;
    let generation = row.get::<i64, _>("generation");
    let manifest = row.get::<Option<serde_json::Value>, _>("seed_manifest");
    let fresh_dev = manifest.as_ref().is_some_and(|m| {
        m["format"] == "tn10-fresh-dev/1"
            && m["data_scope"] == "fresh-dev-observed"
            && m["preexisting_state_complete"] == false
    });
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
        let metrics = format!("{metrics}shadow_source_age_seconds {}\nshadow_checkpoint_blue_score {}\nshadow_max_retained_evidence_bytes {}\n", source_age.unwrap_or(-1.0), row.get::<Option<i64>,_>("checkpoint_score").unwrap_or(0), row.get::<i64,_>("max_retained_bytes"));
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
                json!({"ready":ready,"generation":generation,"historyComplete":false,
            "historyStartBlueScore":start,"historySource":history_source,"historyStartMs":start_ms,"preexistingStateComplete":!fresh_dev,
            "checkpointBlueScore":row.get::<Option<i64>,_>("checkpoint_score"),
            "sourceAgeSeconds":source_age,
            "retainedEvidenceBytes":row.get::<i64,_>("retained_bytes"),
            "maxRetainedEvidenceBytes":row.get::<i64,_>("max_retained_bytes"),
            "reason":if !source_fresh {"source_stale"} else if ready {"ok"} else {"recovery_in_progress"}}),
            ),
        )
            .into_response();
    }
    if !ready {
        return unavailable();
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
    if query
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
            | ["covenants", _, "utxos"]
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
    if !(fresh_dev && fresh_dev_read_route(&parts))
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
            "SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events WHERE txid=$1)",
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
    let mut response = next.run(request).await;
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
            | ["covenants", _, "actions" | "utxos"]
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

/// Compatibility receipt for POST /tx/:id/sync. Canonical ingestion remains
/// exclusively owned by the node-following writer; this never queues or applies.
pub async fn sync_status(pool: &PgPool, txid: &str, force: bool) -> Response {
    if force {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"forced_redecode_requires_operator"})),
        )
            .into_response();
    }
    let id = match hex::decode(txid) {
        Ok(id) if id.len() == 32 => id,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let accepted = match sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e JOIN blocks b ON b.hash=e.block_hash WHERE e.txid=$1 AND e.kind='accepted' AND b.is_chain_block)")
        .bind(id).fetch_one(pool).await { Ok(v)=>v, Err(_)=>return unavailable() };
    let actions = if accepted {
        match tn12_indexer_db::repo::actions_by_txid_if_decoded(pool, txid).await {
            Ok(actions) => actions,
            Err(_) => return unavailable(),
        }
    } else {
        None
    };
    let decoded = accepted && actions.is_some();
    let actions = actions.unwrap_or_default();
    (
        if decoded {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        },
        Json(json!({
            "txidHex":txid,"indexed":decoded,"ingested":accepted,"pending":!decoded,
            "queued":false,"syncMode":"canonical-feed-observation","actionCount":actions.len(),
            "actions":actions,"retryAfterMs":1000,
            "decodingStatus":if decoded {"decoded"} else {"pending"}
        })),
    )
        .into_response()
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
    let pending = [
        "market",
        "tokenPage",
        "activityFeed",
        "ownerOrders",
        "ownerPortfolioAssets",
    ]
    .iter()
    .any(|name| projections[*name]["pending"] != false);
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
