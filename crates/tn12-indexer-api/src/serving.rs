//! Pin a verified bank for the complete request, including every pooled query.
use crate::read_policy::{ReadMetrics, ReadPolicy};
use axum::{
    extract::{Request, State},
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json, Router,
};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tower::ServiceExt;

#[derive(Clone)]
pub struct Serving {
    pub canonical: PgPool,
    pub banks: [Router; 2],
    admission: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
    sync: Option<SplitSync>,
    display_reads: bool,
    freshness_metrics: Arc<ReadMetrics>,
}

impl Serving {
    pub fn new(canonical: PgPool, banks: [Router; 2]) -> Self {
        Self {
            canonical,
            banks,
            admission: Arc::new(Semaphore::new(4)),
            waiting: Arc::new(Semaphore::new(32)),
            sync: None,
            display_reads: false,
            freshness_metrics: Arc::new(ReadMetrics::default()),
        }
    }
    pub fn with_display_reads(mut self, enabled: bool) -> Self {
        self.display_reads = enabled;
        self
    }
    pub fn with_sync_banks(mut self, banks: [PgPool; 2]) -> Self {
        self.sync = Some(SplitSync {
            canonical: self.canonical.clone(),
            banks,
        });
        self
    }
}

// Only immutable transaction evidence may use a historical bank. The fresh
// node check covers the current canonical prefix; exact acceptance, completion,
// removal and epoch checks bind this transaction to that prefix and bank.
const COMPLETED_ACCEPTANCE: &str = r#"
SELECT s.bank,s.generation,s.reorg_epoch,e.block_hash
FROM shadow_v2.acceptance_events e
JOIN shadow_v2.completions k ON k.plan_id=e.plan_id
JOIN blocks b ON b.hash=e.block_hash
CROSS JOIN shadow_v2.control c CROSS JOIN shadow_v2.serving s
WHERE e.txid=$1 AND e.kind='accepted' AND b.is_chain_block
  AND b.blue_score<=c.checkpoint_score AND k.sequence<=s.sequence
  AND s.ready AND NOT s.invalidation_pending AND c.direct_sync_verified
  AND c.direct_verified_epoch=s.reorg_epoch
  AND extract(epoch FROM clock_timestamp()-c.direct_verified_at) BETWEEN 0 AND 60
  AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r
                 WHERE r.kind='removed' AND r.block_hash=e.block_hash
                 AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor))
  AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events n
                 WHERE n.txid=e.txid AND n.kind='accepted' AND n.block_hash<>e.block_hash
                 AND (n.plan_id,n.cursor)>(e.plan_id,e.cursor))
  AND NOT EXISTS(SELECT 1 FROM indexer_deferred_decodes d WHERE d.txid=e.txid AND d.status='pending')
ORDER BY e.plan_id DESC,e.cursor DESC LIMIT 1
"#;

#[derive(Clone)]
pub struct SplitSync {
    canonical: PgPool,
    banks: [PgPool; 2],
}

impl SplitSync {
    /// Authorization stays in the normal tx-sync handler. Queue metadata lives
    /// on canonical; receipts use one pinned, verified bank without waiting on
    /// publication while holding a read lock. Pending callers poll normally.
    pub async fn receipt(&self, txid: &str, force: bool) -> Response {
        let id = match super::shadow::validate_sync(&self.canonical, txid, force).await {
            Ok(id) => id,
            Err(response) => return response,
        };
        let observed =
            match tokio::time::timeout(Duration::from_secs(2), self.observe(txid, &id)).await {
                Ok(Ok(value)) => value,
                Err(_) => None,
                Ok(Err(_)) => return unavailable("serving_sync_observation_unavailable"),
            };
        let mut body = observed.unwrap_or_else(
            || json!({"indexed":false,"ingested":false,"actions":[],"actionCount":0}),
        );
        let decoded = body["indexed"] == true;
        if !decoded {
            if let Err(response) = super::shadow::admit_sync(&self.canonical, txid, force).await {
                return response;
            }
        }
        if decoded {
            // Best-effort acknowledgement; an expired hint never certifies data.
            let _ = tokio::time::timeout(
                Duration::from_millis(350),
                sqlx::query("DELETE FROM shadow_v2.tx_sync_requests WHERE txid=$1")
                    .bind(&id)
                    .execute(&self.canonical),
            )
            .await;
        }
        body["txidHex"] = json!(txid);
        body["pending"] = json!(!decoded);
        body["queued"] = json!(!decoded);
        body["syncMode"] = json!(if body["verificationScope"] == "accepted-transaction" {
            "canonical-direct-transaction"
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
            response.headers_mut().insert(
                "x-shadow-generation",
                HeaderValue::from_str(&generation.to_string()).unwrap(),
            );
        }
        response
    }
    /// The backend follows sync with this existing immutable-action lookup.
    /// Reuse exactly the receipt proof; never authorize unrelated bank reads.
    pub async fn transaction(&self, txid: &str) -> Response {
        let id = match hex::decode(txid) {
            Ok(id) if id.len() == 32 => id,
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        match tokio::time::timeout(Duration::from_secs(2), self.observe(txid, &id)).await {
            Ok(Ok(Some(body))) if body["indexed"] == true => {
                let mut response = (
                    [("cache-control", "no-store")],
                    Json(body["actions"].clone()),
                )
                    .into_response();
                response.headers_mut().insert(
                    "x-indexer-verification-scope",
                    HeaderValue::from_static("accepted-transaction"),
                );
                response
            }
            _ => unavailable("transaction_proof_pending"),
        }
    }

    /// Immutable action publication is a transaction-scoped serving view. Its
    /// bounded snapshots commit with decoder effects and become visible only
    /// after exact canonical completion. Full banks keep independent progress.
    async fn observe_direct(
        &self,
        txid: &str,
        id: &[u8],
    ) -> anyhow::Result<Option<serde_json::Value>> {
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_publications') IS NOT NULL")
                .fetch_one(&self.canonical)
                .await?;
        if !installed {
            return Ok(None);
        }
        let mut tx = self.canonical.begin().await?;
        let pinned: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared(73421001)")
            .fetch_one(&mut *tx)
            .await?;
        if !pinned {
            return Ok(None);
        }
        let proof: Option<(serde_json::Value,i64,i64)> = sqlx::query_as("SELECT p.actions,k.sequence,s.reorg_epoch FROM shadow_v2.direct_publications p JOIN shadow_v2.completions k ON k.plan_id=p.plan_id JOIN blocks b ON b.hash=p.block_hash CROSS JOIN shadow_v2.control c CROSS JOIN shadow_v2.serving s WHERE p.txid=$1 AND b.is_chain_block AND c.direct_sync_verified AND NOT s.invalidation_pending AND c.direct_verified_epoch=s.reorg_epoch AND extract(epoch FROM clock_timestamp()-c.direct_verified_at) BETWEEN 0 AND 60 AND EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e WHERE e.plan_id=p.plan_id AND e.txid=p.txid AND e.block_hash=p.block_hash AND e.kind='accepted' AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.block_hash=e.block_hash AND r.kind='removed' AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor))) AND NOT EXISTS(SELECT 1 FROM indexer_deferred_decodes d WHERE d.txid=p.txid AND d.status='pending')")
            .bind(id).fetch_optional(&mut *tx).await?;
        let Some((actions, sequence, epoch)) = proof else {
            return Ok(None);
        };
        let valid: bool = sqlx::query_scalar("SELECT c.direct_sync_verified AND NOT s.invalidation_pending AND s.reorg_epoch=$1 AND c.direct_verified_epoch=s.reorg_epoch AND extract(epoch FROM clock_timestamp()-c.direct_verified_at) BETWEEN 0 AND 60 FROM shadow_v2.control c CROSS JOIN shadow_v2.serving s").bind(epoch).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        Ok(valid.then(||json!({"txidHex":txid,"indexed":true,"ingested":true,"actions":actions,"actionCount":actions.as_array().map_or(0,Vec::len),"generation":sequence,"canonicalCompletion":sequence,"verificationScope":"accepted-transaction","historicalCheckpointFresh":false,"currentStateVerified":false})))
    }

    /// An already-replayed transaction need not be re-ingested ahead of the
    /// checkpoint. Read its immutable actions from a verified bank, but require
    /// exact completed acceptance on canonical and a fresh node proof of that
    /// prefix. This never certifies current UTXOs, balances or claim history.
    async fn observe_completed(
        &self,
        txid: &str,
        id: &[u8],
    ) -> anyhow::Result<Option<serde_json::Value>> {
        let installed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='shadow_v2' AND table_name='control' AND column_name='direct_verified_at')")
            .fetch_one(&self.canonical).await?;
        if !installed {
            return Ok(None);
        }
        let mut tx = self.canonical.begin().await?;
        let pinned: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared(73421001)")
            .fetch_one(&mut *tx)
            .await?;
        if !pinned {
            return Ok(None);
        }
        let proof: Option<(String, i64, i64, Vec<u8>)> = sqlx::query_as(COMPLETED_ACCEPTANCE)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
        let Some((bank, generation, epoch, block)) = proof else {
            return Ok(None);
        };
        let index = match bank.as_str() {
            "a" => 0,
            "b" => 1,
            _ => anyhow::bail!("invalid serving bank"),
        };
        let pinned: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(73421003_i64 + index as i64)
            .fetch_one(&mut *tx)
            .await?;
        if !pinned {
            return Ok(None);
        }
        // Selector publication may race the bank pin, so recheck before reads.
        let same: bool =
            sqlx::query_scalar("SELECT ready AND bank=$1 AND generation=$2 FROM shadow_v2.serving")
                .bind(&bank)
                .bind(generation)
                .fetch_one(&mut *tx)
                .await?;
        if !same {
            return Ok(None);
        }
        let pool = &self.banks[index];
        let decoded: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e JOIN blocks b ON b.hash=e.block_hash WHERE e.txid=$1 AND e.block_hash=$2 AND e.kind='accepted' AND b.is_chain_block AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.block_hash=e.block_hash AND r.kind='removed' AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor))) AND NOT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE txid=$1 AND status='pending') AND (SELECT count(*) BETWEEN 1 AND 512 AND coalesce(sum(pg_column_size(a)),0)<=262144 AND bool_and(a.block_hash=$2) FROM covenant_actions a WHERE a.txid=$1)"
        ).bind(id).bind(&block).fetch_one(pool).await?;
        if !decoded {
            return Ok(None);
        }
        let actions = tn12_indexer_db::repo::actions_by_txid(pool, txid).await?;
        if actions.iter().any(|a| {
            a.block_hash_hex != hex::encode(&block) || !a.txid_hex.eq_ignore_ascii_case(txid)
        }) {
            return Ok(None);
        }
        let actions = serde_json::to_value(actions)?;
        if serde_json::to_vec(&actions)?.len() > 262144 {
            return Ok(None);
        }
        // Node proof can expire while a slow read runs. Re-evaluate acceptance
        // as well, under the same reorg lock, before returning any receipt.
        let after: Option<(String, i64, i64, Vec<u8>)> = sqlx::query_as(COMPLETED_ACCEPTANCE)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
        if after.as_ref().map(|(_, _, e, b)| (*e, b)) != Some((epoch, &block)) {
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(json!({"txidHex":txid,"indexed":true,"ingested":true,
            "actionCount":actions.as_array().map_or(0,Vec::len),"actions":actions,
            "generation":generation,"verificationScope":"accepted-transaction",
            "historicalCheckpointFresh":false,"currentStateVerified":false})))
    }

    async fn observe(&self, txid: &str, id: &[u8]) -> anyhow::Result<Option<serde_json::Value>> {
        if let Some(proof) = self.observe_direct(txid, id).await? {
            return Ok(Some(proof));
        }
        if let Some(proof) = self.observe_completed(txid, id).await? {
            return Ok(Some(proof));
        }
        let mut tx = self.canonical.begin().await?;
        // Sync is advisory: never wait behind recovery or bank reuse.
        let pin: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared(73421001)")
            .fetch_one(&mut *tx)
            .await?;
        if !pin {
            tx.rollback().await?;
            return Ok(None);
        }
        let selected:Option<(String,i64,i64)>=sqlx::query_as("SELECT bank,generation,checkpoint_ms FROM shadow_v2.serving WHERE ready AND NOT invalidation_pending AND checkpoint_ms BETWEEN (extract(epoch FROM clock_timestamp())*1000)::bigint-5000 AND (extract(epoch FROM clock_timestamp())*1000)::bigint+1000")
            .fetch_optional(&mut *tx).await?;
        let Some((bank, generation, checkpoint)) = selected else {
            tx.rollback().await?;
            return Ok(None);
        };
        let index = match bank.as_str() {
            "a" => 0,
            "b" => 1,
            _ => anyhow::bail!("invalid serving bank"),
        };
        let pin: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(73421003_i64 + index as i64)
            .fetch_one(&mut *tx)
            .await?;
        let same: bool =
            sqlx::query_scalar("SELECT ready AND bank=$1 AND generation=$2 FROM shadow_v2.serving")
                .bind(&bank)
                .bind(generation)
                .fetch_one(&mut *tx)
                .await?;
        if !pin || !same {
            tx.rollback().await?;
            return Ok(None);
        }
        let pool = &self.banks[index];
        let accepted:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e JOIN blocks b ON b.hash=e.block_hash WHERE e.txid=$1 AND e.kind='accepted' AND b.is_chain_block AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.kind='removed' AND r.block_hash=e.block_hash AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor)))").bind(id).fetch_one(pool).await?;
        let actions = if accepted {
            tn12_indexer_db::repo::actions_by_txid_if_decoded(pool, txid).await?
        } else {
            None
        };
        let decoded = accepted && actions.is_some();
        let actions = actions.unwrap_or_default();
        let fresh: bool = sqlx::query_scalar(
            "SELECT $1::bigint >= (extract(epoch FROM clock_timestamp())*1000)::bigint-5000",
        )
        .bind(checkpoint)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(fresh.then(||json!({"indexed":decoded,"ingested":accepted,"actions":actions,"actionCount":actions.len(),"generation":generation,"verificationScope":"historical-checkpoint","historicalCheckpointFresh":true})))
    }
}

fn unavailable(reason: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error":reason})),
    )
        .into_response()
}

pub async fn dispatch(State(state): State<Serving>, request: Request) -> Response {
    let policy = ReadPolicy::parse(request.method(), request.uri().path(), request.headers()).ok();
    let metrics = state.freshness_metrics.clone();
    let response = dispatch_with_budget(state, request, Duration::from_secs(10)).await;
    if let Some(policy) = policy {
        metrics.observe(policy, &response);
    }
    response
}

async fn dispatch_with_budget(state: Serving, request: Request, budget: Duration) -> Response {
    let work = async {
        let _permit = match state.admission.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                if !matches!(
                    request.method(),
                    &axum::http::Method::GET | &axum::http::Method::HEAD
                ) {
                    return Ok(unavailable("shadow_api_busy"));
                }
                let Ok(waiting) = state.waiting.clone().try_acquire_owned() else {
                    return Ok(unavailable("shadow_api_busy"));
                };
                // FIFO admission waits outside all DB transactions and pins.
                // Cancellation or the outer deadline releases both permits.
                let permit = state.admission.clone().acquire_owned().await?;
                drop(waiting);
                permit
            }
        };
        pinned(state, request).await
    };
    // One deadline covers queueing, publication selection and the handler.
    match tokio::time::timeout(budget, work).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => unavailable("serving_snapshot_unavailable"),
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({"error":"shadow_read_timeout"})),
        )
            .into_response(),
    }
}

async fn pinned(state: Serving, request: Request) -> anyhow::Result<Response> {
    pinned_with_selection_budget(state, request, Duration::from_secs(8)).await
}

async fn pinned_with_selection_budget(
    state: Serving,
    mut request: Request,
    selection_budget: Duration,
) -> anyhow::Result<Response> {
    let policy = match ReadPolicy::parse(request.method(), request.uri().path(), request.headers())
    {
        Ok(policy) => policy,
        Err(reason) => {
            return Ok((StatusCode::BAD_REQUEST, Json(json!({"error":reason}))).into_response())
        }
    };
    if policy == ReadPolicy::Display && !state.display_reads {
        return Ok(unavailable("display_reads_disabled"));
    }
    let parts: Vec<_> = request.uri().path().trim_matches('/').split('/').collect();
    if request.method() == axum::http::Method::POST && matches!(parts.as_slice(), ["tx", _, "sync"])
    {
        let sync = state
            .sync
            .clone()
            .ok_or_else(|| anyhow::anyhow!("sync metadata is not configured"))?;
        request.extensions_mut().insert(sync);
        return Ok(state.banks[0].clone().oneshot(request).await?);
    }
    if request.method() == axum::http::Method::GET && matches!(parts.as_slice(), ["tx", _]) {
        if let Some(sync) = state.sync.as_ref() {
            return Ok(sync.transaction(parts[1]).await);
        }
    }
    if request.uri().path() == "/livez" {
        return Ok(Json(json!({"live":true})).into_response());
    }
    if request.uri().path() == "/health/history" {
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.history_control') IS NOT NULL")
                .fetch_one(&state.canonical)
                .await?;
        let value: Value = if installed {
            sqlx::query_scalar("SELECT shadow_v2.history_status()")
                .fetch_one(&state.canonical)
                .await?
        } else {
            json!({"mode":"not_installed","coverageStatus":"incomplete"})
        };
        return Ok(Json(value).into_response());
    }
    if request.uri().path() == "/metrics" {
        let row = sqlx::query("SELECT c.checkpoint_score,c.revision,c.epoch,extract(epoch FROM clock_timestamp()-c.source_checked_at)::float8 AS source_age,s.sequence,s.checkpoint_score AS serving_score,(s.ready AND NOT s.invalidation_pending AND s.checkpoint_ms BETWEEN (extract(epoch FROM clock_timestamp())*1000)::bigint-30000 AND (extract(epoch FROM clock_timestamp())*1000)::bigint+1000) AS ready,s.generation FROM shadow_v2.control c CROSS JOIN shadow_v2.serving s")
            .fetch_one(&state.canonical).await?;
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.history_control') IS NOT NULL")
                .fetch_one(&state.canonical)
                .await?;
        let history: String = if installed {
            let status: Value = sqlx::query_scalar("SELECT shadow_v2.history_status()")
                .fetch_one(&state.canonical)
                .await?;
            let mut metrics = format!("shadow_history_retained_bytes {}\nshadow_history_committed_total {}\nshadow_history_oldest_eligible_seconds {}\n",
                status["retainedBytes"].as_i64().unwrap_or(0),status["committed"].as_i64().unwrap_or(0),status["oldestEligibleAgeSeconds"].as_f64().unwrap_or(0.0));
            for name in [
                "pending",
                "preparing",
                "prepared",
                "retry",
                "needs_review",
                "complete",
                "superseded",
            ] {
                metrics.push_str(&format!(
                    "shadow_history_jobs{{state=\"{}\"}} {}\n",
                    name,
                    status["states"][name].as_i64().unwrap_or(0)
                ));
            }
            metrics
        } else {
            "shadow_history_installed 0\n".into()
        };
        return Ok(([("content-type","text/plain; version=0.0.4")],format!(
            "shadow_ready {}\nshadow_checkpoint_blue_score {}\nshadow_source_age_seconds {}\nshadow_generation {}\nshadow_epoch {}\nshadow_revision {}\nshadow_serving_checkpoint_blue_score {}\nshadow_projection_sequence {}\n",
            u8::from(row.get::<bool,_>("ready")),row.get::<Option<i64>,_>("checkpoint_score").unwrap_or(0),
            row.get::<Option<f64>,_>("source_age").unwrap_or(-1.0),row.get::<i64,_>("generation"),row.get::<i64,_>("epoch"),
            row.get::<i64,_>("revision"),row.get::<Option<i64>,_>("serving_score").unwrap_or(0),row.get::<i64,_>("sequence"))+&history+&state.freshness_metrics.render()).into_response());
    }
    // READ COMMITTED deliberately rechecks the selector after acquiring a bank
    // lock. A stale snapshot must never pin a bank that has since been reused.
    let wait_for_publication = matches!(
        request.method(),
        &axum::http::Method::GET | &axum::http::Method::HEAD
    );
    // Published reads retain develop's availability semantics. Explicit
    // strict reads always win; compatibility display selectors are audited.
    let allow_lagged_read = wait_for_publication
        && policy != ReadPolicy::Strict
        && (request.uri().path() == "/readyz"
            || last_verified_browsing(&request)
            || (!request.headers().contains_key("x-indexer-read-consistency")
                && !matches!(request.uri().path(), "/health" | "/health/live")));
    // One deadline includes pool acquisition, lock acquisition, queries and waits.
    let selection_deadline = tokio::time::Instant::now() + selection_budget;
    let selection = async {
        loop {
            let mut tx = state.canonical.begin().await?;
            sqlx::query("SET LOCAL lock_timeout='2s'")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SELECT pg_advisory_xact_lock_shared(73421001)")
                .execute(&mut *tx)
                .await?;
            let row = sqlx::query("SELECT bank,generation,sequence,reorg_epoch,ready,invalidation_pending,checkpoint_ms FROM shadow_v2.serving")
            .fetch_one(&mut *tx).await?;
            if !row.get::<bool, _>("ready") || row.get::<bool, _>("invalidation_pending") {
                tx.rollback().await?;
                if wait_for_publication {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                return Ok::<_, anyhow::Error>(Err("serving_generation_not_ready"));
            }
            let bank = row
                .get::<Option<String>, _>("bank")
                .ok_or_else(|| anyhow::anyhow!("no active bank"))?;
            let index = match bank.as_str() {
                "a" => 0,
                "b" => 1,
                _ => anyhow::bail!("invalid bank"),
            };
            let generation: i64 = row.get("generation");
            let sequence: i64 = row.get("sequence");
            // Never wait on a builder while holding the reorg read pin: a queued
            // exclusive reorg lock would otherwise form a three-party deadlock.
            let pinned: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
                .bind(73421003_i64 + index as i64)
                .fetch_one(&mut *tx)
                .await?;
            let unchanged: bool = sqlx::query_scalar(
                "SELECT ready AND NOT invalidation_pending AND bank=$1 AND generation=$2 AND sequence=$3 FROM shadow_v2.serving",
            )
            .bind(&bank)
            .bind(generation)
            .bind(sequence)
            .fetch_one(&mut *tx)
            .await?;
            if !pinned || !unchanged {
                tx.rollback().await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            // Keep health/mutation freshness checks and reject invalid timestamps.
            // Ordinary reads do not wait for a newer checkpoint.
            let max_selection_age_ms: i64 = if wait_for_publication { 29_500 } else { 30_000 };
            let selectable: bool = sqlx::query_scalar("SELECT COALESCE($1::bigint > 0 AND $1 <= (extract(epoch FROM clock_timestamp())*1000)::bigint+1000 AND ($3::boolean OR $1 >= (extract(epoch FROM clock_timestamp())*1000)::bigint-$2),false)")
            .bind(row.get::<Option<i64>,_>("checkpoint_ms")).bind(max_selection_age_ms).bind(allow_lagged_read).fetch_one(&mut *tx).await?;
            if !selectable {
                tx.rollback().await?;
                if wait_for_publication {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                return Ok(Err("serving_snapshot_stale"));
            }
            return Ok(Ok((tx, row, bank, index, generation, sequence)));
        }
    };
    let selected = if wait_for_publication {
        match tokio::time::timeout_at(selection_deadline, selection).await {
            Ok(result) => result?,
            Err(_) => return Ok(unavailable("serving_publication_timeout")),
        }
    } else {
        selection.await?
    };
    let (mut tx, row, bank, index, generation, sequence) = match selected {
        Ok(selected) => selected,
        Err(reason) => return Ok(unavailable(reason)),
    };
    let mut response = state.banks[index].clone().oneshot(request).await?;
    let checkpoint_ms: i64 = row.get("checkpoint_ms");
    // Use one database clock sample for the decision and returned metadata.
    let observed_age: i64 =
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint-$1")
            .bind(checkpoint_ms)
            .fetch_one(&mut *tx)
            .await?;
    if observed_age < -1000 || (!allow_lagged_read && observed_age > 30_000) {
        return Ok(unavailable("serving_snapshot_stale"));
    }
    let age_ms = observed_age.max(0);
    for (name, value) in [
        ("x-indexer-checkpoint-ms", checkpoint_ms),
        ("x-indexer-age-ms", age_ms),
        ("x-indexer-serving-age-ms", age_ms),
    ] {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_str(&value.to_string())?);
    }
    response.headers_mut().insert(
        "x-indexer-freshness",
        HeaderValue::from_static(if age_ms > 30_000 { "updating" } else { "fresh" }),
    );
    response.headers_mut().insert(
        "x-indexer-serving-freshness",
        HeaderValue::from_static(if age_ms > 30_000 { "stale" } else { "fresh" }),
    );
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-indexer-serving-checkpoint-ms",
        HeaderValue::from_str(&checkpoint_ms.to_string())?,
    );
    response.headers_mut().insert(
        "x-indexer-serving-generation",
        HeaderValue::from_str(&generation.to_string())?,
    );
    response.headers_mut().insert(
        "x-indexer-serving-sequence",
        HeaderValue::from_str(&sequence.to_string())?,
    );
    response
        .headers_mut()
        .insert("x-indexer-serving-bank", HeaderValue::from_str(&bank)?);
    tx.commit().await?;
    Ok(response)
}

/// Only audited presentation reads may opt into the last published bank.
/// Fee dashboard inputs are display-only; builders must request current state.
pub(crate) fn last_verified_browsing(request: &Request) -> bool {
    if request.headers().get("x-indexer-read-policy").is_some_and(|v| v == "strict") {
        return false;
    }
    if !matches!(
        request.method(),
        &axum::http::Method::GET | &axum::http::Method::HEAD
    ) || request
        .headers()
        .get_all("x-indexer-read-consistency")
        .iter()
        .count()
        != 1
        || request
            .headers()
            .get("x-indexer-read-consistency")
            .and_then(|v| v.to_str().ok())
            != Some("last-verified")
    {
        return false;
    }
    let parts: Vec<_> = request.uri().path().split('/').collect();
    // Identity and mint discovery omit current spendable outputs. Repeated
    // selector keys are rejected so parser precedence cannot broaden the read.
    if matches!(parts.as_slice(), ["", "covenants"] | ["", "covenants", _]) {
        let Ok(axum::extract::Query(query)) =
            axum::extract::Query::<Vec<(String, String)>>::try_from_uri(request.uri())
        else {
            return false;
        };
        let exactly = |key: &str, value: &str| {
            let values: Vec<_> = query.iter().filter(|(k, _)| k == key).collect();
            values.len() == 1 && values[0].1 == value
        };
        return match parts.as_slice() {
            ["", "covenants"] => exactly("template", "KCC20") && exactly("verified_only", "true"),
            ["", "covenants", id] => {
                id.len() == 64 && hex::decode(id).is_ok() && exactly("limit", "0")
            }
            _ => false,
        };
    }
    // These raw reads are needed only to display a fee market/account. The
    // backend opt-in is scoped to dashboard requests, never claim construction.
    if let ["", "kcc20", id, "utxos"] | ["", "kcc20", "fee-markets", id, "receipts"] =
        parts.as_slice()
    {
        return id.len() == 64 && hex::decode(id).is_ok();
    }
    matches!(
        parts.as_slice(),
        ["", "explorer", "summary" | "search"]
            | [
                "",
                "kcc20",
                "markets" | "discovery" | "market-snapshots" | "wrappers" | "listings" | "bids"
            ]
            | ["", "kcc20", "wrappers" | "fee-markets", "by-canonical", _]
            | [
                "",
                "kcc20",
                _,
                "summary"
                    | "holders"
                    | "orderbook"
                    | "stats"
                    | "candles"
                    | "activity"
                    | "listings"
                    | "bids"
                    | "trades"
            ]
            | [
                "",
                "addresses",
                _,
                "kcc20",
                "orders" | "balances" | "portfolio" | "portfolio-assets" | "trades" | "actions"
            ]
    )
}

/// Verify effective privileges, including ownership and inherited roles.
pub async fn require_read_only(pool: &PgPool, bank: &str) -> anyhow::Result<()> {
    let valid: bool = sqlx::query_scalar("SELECT bank=$1 FROM serving_v2.bank")
        .bind(bank)
        .fetch_one(pool)
        .await?;
    anyhow::ensure!(valid, "serving bank label mismatch");
    let writable: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_tables t WHERE schemaname IN ('public','shadow_v2','serving_v2') AND has_table_privilege(current_user,format('%I.%I',schemaname,tablename),'INSERT,UPDATE,DELETE,TRUNCATE'))")
        .fetch_one(pool).await?;
    anyhow::ensure!(
        !writable,
        "serving API requires read-only database credentials"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        routing::get,
    };
    use tokio::sync::Notify;

    async fn fixture(pool: &PgPool) {
        sqlx::raw_sql("CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.serving(bank text,generation bigint,sequence bigint,reorg_epoch bigint,ready boolean,checkpoint_ms bigint,invalidation_pending boolean NOT NULL DEFAULT false); INSERT INTO shadow_v2.serving(bank,generation,sequence,reorg_epoch,ready,checkpoint_ms) VALUES('a',1,1,0,true,(extract(epoch FROM clock_timestamp())*1000)::bigint)")
            .execute(pool).await.unwrap();
    }

    fn request() -> Request {
        Request::builder()
            .uri("/balances")
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn browsing_policy_is_explicit_and_route_limited() {
        assert!(!last_verified_browsing(&Request::builder()
            .uri("/kcc20/markets")
            .header("x-indexer-read-policy", "strict")
            .header("x-indexer-read-consistency", "last-verified")
            .body(Body::empty()).unwrap()));

        for path in [
            "/kcc20/markets",
            "/kcc20/a/orderbook",
            "/addresses/a/kcc20/portfolio",
            "/kcc20/wrappers/by-canonical/a",
        ] {
            for policy in [
                None,
                Some("current"),
                Some("unknown"),
                Some("last-verified"),
            ] {
                let mut builder = Request::builder().uri(path);
                if let Some(policy) = policy {
                    builder = builder.header("x-indexer-read-consistency", policy);
                }
                assert_eq!(
                    last_verified_browsing(&builder.body(Body::empty()).unwrap()),
                    policy == Some("last-verified")
                );
            }
        }
        for path in [
            "/unknown",
            "/utxos",
            "/kcc20/a/utxos",
            "/kcc20/a/quote",
            "/tx/a",
            "/tx/a/sync",
            "/tx/a/settlement-status",
            "/kcc20/freshness",
            "/health/live",
            "/kcc20/fee-markets/a/receipts",
            "/kcc20/snapshot/controllers/a/claims/b",
            "/kcc20/markets/",
        ] {
            assert!(
                !last_verified_browsing(
                    &Request::builder()
                        .uri(path)
                        .header("x-indexer-read-consistency", "last-verified")
                        .body(Body::empty())
                        .unwrap()
                ),
                "{path}"
            );
        }
        for path in [
            format!("/kcc20/{}/utxos", "ab".repeat(32)),
            format!("/kcc20/fee-markets/{}/receipts", "ab".repeat(32)),
        ] {
            for policy in ["current", "last-verified"] {
                assert_eq!(
                    last_verified_browsing(
                        &Request::builder()
                            .uri(&path)
                            .header("x-indexer-read-consistency", policy)
                            .body(Body::empty())
                            .unwrap()
                    ),
                    policy == "last-verified"
                );
            }
        }
        for method in ["POST", "PUT", "DELETE"] {
            assert!(!last_verified_browsing(
                &Request::builder()
                    .method(method)
                    .uri("/kcc20/markets")
                    .header("x-indexer-read-consistency", "last-verified")
                    .body(Body::empty())
                    .unwrap()
            ));
        }
        assert!(!last_verified_browsing(
            &Request::builder()
                .uri("/kcc20/markets")
                .header("x-indexer-read-consistency", "last-verified")
                .header("x-indexer-read-consistency", "current")
                .body(Body::empty())
                .unwrap()
        ));
    }

    #[test]
    fn identity_display_requires_bounded_verified_queries() {
        let id = "ab".repeat(32);
        for (path, allowed) in [
            (
                "/covenants?template=KCC20&verified_only=true&limit=20".to_owned(),
                true,
            ),
            (format!("/covenants/{id}?limit=0"), true),
            ("/covenants".to_owned(), false),
            ("/covenants?template=KCC20".to_owned(), false),
            (
                "/covenants?template=KCC20&verified_only=false".to_owned(),
                false,
            ),
            (
                "/covenants?template=OTHER&verified_only=true".to_owned(),
                false,
            ),
            (
                "/covenants?template=KCC20&template=OTHER&verified_only=true".to_owned(),
                false,
            ),
            (
                "/covenants?template=KCC20&verified_only=true&verified_only=false".to_owned(),
                false,
            ),
            (format!("/covenants/{id}"), false),
            (format!("/covenants/{id}?limit=1"), false),
            (format!("/covenants/{id}?limit=0&limit=10"), false),
            ("/covenants/not-an-id?limit=0".to_owned(), false),
        ] {
            for method in ["GET", "HEAD", "POST"] {
                for policy in ["current", "last-verified"] {
                    let req = Request::builder()
                        .method(method)
                        .uri(&path)
                        .header("x-indexer-read-consistency", policy)
                        .body(Body::empty())
                        .unwrap();
                    assert_eq!(
                        last_verified_browsing(&req),
                        allowed && method != "POST" && policy == "last-verified",
                        "{method} {path} {policy}"
                    );
                }
            }
        }
    }

    #[sqlx::test(migrations = false)]
    async fn last_verified_age_matrix_keeps_explicit_strict_and_readiness(pool: PgPool) {
        fixture(&pool).await;
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let router = Router::new().fallback({
            let count = count.clone();
            move || {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { "verified-data" }
            }
        });
        let state = Serving::new(pool.clone(), [router.clone(), router]);
        for age in [2_i64, 10, 60, 600] {
            let checkpoint: i64 = sqlx::query_scalar("UPDATE shadow_v2.serving SET checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-$1 RETURNING checkpoint_ms").bind(age*1000).fetch_one(&pool).await.unwrap();
            for (path, policy, accepts_old) in [
                ("/kcc20/markets", Some("last-verified"), true),
                ("/kcc20/markets", None, true),
                ("/kcc20/markets", Some("current"), false),
                ("/unknown", Some("last-verified"), false),
                ("/health/live", Some("last-verified"), false),
                ("/kcc20/freshness", Some("last-verified"), false),
                ("/readyz", None, true),
            ] {
                let mut req = Request::builder().uri(path);
                if let Some(policy) = policy {
                    req = req.header("x-indexer-read-consistency", policy);
                }
                let before = count.load(std::sync::atomic::Ordering::SeqCst);
                let response = pinned_with_selection_budget(
                    state.clone(),
                    req.body(Body::empty()).unwrap(),
                    Duration::from_millis(75),
                )
                .await
                .unwrap();
                let allowed = age <= 10 || accepts_old;
                assert_eq!(
                    response.status(),
                    if allowed {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    },
                    "{age} {path} {policy:?}"
                );
                assert_eq!(
                    count.load(std::sync::atomic::Ordering::SeqCst) - before,
                    usize::from(allowed)
                );
                if allowed {
                    assert_eq!(
                        response.headers()["x-indexer-serving-checkpoint-ms"],
                        checkpoint.to_string()
                    );
                    assert_eq!(
                        response.headers()["x-indexer-serving-freshness"],
                        if age <= 10 { "fresh" } else { "stale" }
                    );
                }
            }
        }
        for (ready, invalidating) in [(false, false), (true, true)] {
            sqlx::query("UPDATE shadow_v2.serving SET ready=$1,invalidation_pending=$2")
                .bind(ready)
                .bind(invalidating)
                .execute(&pool)
                .await
                .unwrap();
            for path in ["/kcc20/markets", "/readyz"] {
                let before = count.load(std::sync::atomic::Ordering::SeqCst);
                let response = pinned_with_selection_budget(
                    state.clone(),
                    Request::builder()
                        .uri(path)
                        .header("x-indexer-read-consistency", "last-verified")
                        .body(Body::empty())
                        .unwrap(),
                    Duration::from_millis(75),
                )
                .await
                .unwrap();
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), before);
            }
        }
    }

    #[sqlx::test(migrations = false)]
    async fn request_stays_on_pinned_bank_while_selector_advances(pool: PgPool) {
        fixture(&pool).await;
        let started = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let a = Router::new().route(
            "/balances",
            get({
                let started = started.clone();
                let finish = finish.clone();
                move || {
                    let started = started.clone();
                    let finish = finish.clone();
                    async move {
                        started.notify_one();
                        finish.notified().await;
                        "bank-a"
                    }
                }
            }),
        );
        let b = Router::new().route("/balances", get(|| async { "bank-b" }));
        let state = Serving::new(pool.clone(), [a, b]);
        let first = tokio::spawn(pinned(state.clone(), request()));
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .unwrap();
        let rewrite: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(73421003)")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!rewrite, "pinned bank must not be rewritten");
        let reorg: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(73421001)")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!reorg, "reorg must wait for current verified reads");
        sqlx::query("UPDATE shadow_v2.serving SET bank='b',generation=2,sequence=2")
            .execute(&pool)
            .await
            .unwrap();
        let second = pinned(state, request()).await.unwrap();
        assert_eq!(second.headers()["x-indexer-serving-generation"], "2");
        assert_eq!(to_bytes(second.into_body(), 1024).await.unwrap(), "bank-b");
        finish.notify_one();
        let first = first.await.unwrap().unwrap();
        assert_eq!(first.headers()["x-indexer-serving-generation"], "1");
        assert_eq!(to_bytes(first.into_body(), 1024).await.unwrap(), "bank-a");
    }

    #[sqlx::test(migrations = false)]
    async fn unpublished_reorg_never_serves_a_bank(pool: PgPool) {
        fixture(&pool).await;
        let a = Router::new().route(
            "/balances",
            get(|| async {
                panic!("stale handler executed");
                #[allow(unreachable_code)]
                "bad"
            }),
        );
        let state = Serving::new(pool.clone(), [a.clone(), a]);
        sqlx::query("UPDATE shadow_v2.serving SET ready=false,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint").execute(&pool).await.unwrap();
        assert_eq!(
            pinned(state, request()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn completed_transaction_receipt_survives_stale_bank_without_reingestion(pool: PgPool) {
        let id = vec![0xabu8; 32];
        let block = vec![0x71u8; 32];
        let covenant = vec![0x72u8; 32];
        let txid = hex::encode(&id);
        let score = 10i64;
        sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,10,10,'{}',1000,true,1000)")
            .bind(&block).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,template_name,genesis_txid,genesis_vout,genesis_block,created_at_ms,classification_kind,classification_status) VALUES($1,'kaspatest:fixture',0,$1,'fixture',$2,0,$3,1000,'covenant','matched')")
            .bind(&covenant).bind(&id).bind(&block).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO covenant_actions(covenant_id,txid,block_hash,block_time_ms,action,outputs) VALUES($1,$2,$3,1000,'deploy','{}')")
            .bind(&covenant).bind(&id).bind(&block).execute(&pool).await.unwrap();
        let expected = tn12_indexer_db::repo::actions_by_txid(&pool, &txid)
            .await
            .unwrap();
        assert_eq!(expected.len(), 1);
        sqlx::raw_sql(r#"
            CREATE SCHEMA shadow_v2;
            CREATE TABLE shadow_v2.control(checkpoint_score bigint,seed_manifest jsonb,direct_sync_enabled boolean,direct_sync_verified boolean,direct_verified_at timestamptz,direct_verified_epoch bigint);
            INSERT INTO shadow_v2.control VALUES(0,'{}',true,true,clock_timestamp(),0);
            CREATE TABLE shadow_v2.serving(bank text,generation bigint,sequence bigint,reorg_epoch bigint,ready boolean,invalidation_pending boolean,checkpoint_ms bigint);
            INSERT INTO shadow_v2.serving VALUES('a',7,7,0,true,false,0);
            CREATE TABLE shadow_v2.completions(plan_id bigint,sequence bigint,reorg_epoch bigint);
            INSERT INTO shadow_v2.completions VALUES(1,1,0);
            CREATE TABLE shadow_v2.acceptance_events(plan_id bigint,cursor bigint,kind text,txid bytea,block_hash bytea);
            CREATE TABLE shadow_v2.tx_sync_requests(txid bytea);
        "#).execute(&pool).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=$1")
            .bind(score + 1)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events VALUES(1,0,'accepted',$1,$2)")
            .bind(&id)
            .bind(&block)
            .execute(&pool)
            .await
            .unwrap();
        // No direct publication and no queue-admission function: success must
        // use the completed historical proof, never re-run ahead persistence.
        let sync = SplitSync {
            canonical: pool.clone(),
            banks: [pool.clone(), pool.clone()],
        };
        let response = sync.receipt(&txid, false).await;
        assert_eq!(response.status(), StatusCode::OK);
        let receipt: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(receipt["actions"], serde_json::to_value(expected).unwrap());
        assert_eq!(receipt["verificationScope"], "accepted-transaction");
        assert_eq!(receipt["currentStateVerified"], false);
        assert_eq!(receipt["historicalCheckpointFresh"], false);
        assert_eq!(receipt["queued"], false);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.tx_sync_requests")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(sync.transaction(&txid).await.status(), StatusCode::OK);
        assert_eq!(
            sync.transaction(&txid.to_ascii_uppercase()).await.status(),
            StatusCode::OK
        );
        // Existing scope checks apply even when a decoded receipt is available.
        assert_eq!(
            sync.receipt(&txid, true).await.status(),
            StatusCode::BAD_REQUEST
        );
        sqlx::query("UPDATE shadow_v2.control SET direct_sync_enabled=false")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            sync.receipt(&txid, false).await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        sqlx::query("UPDATE shadow_v2.control SET direct_sync_enabled=true")
            .execute(&pool)
            .await
            .unwrap();
        let state = Serving::new(pool.clone(), [Router::new(), Router::new()]);
        assert_eq!(
            pinned(state, request()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        // Completed actions cannot escape any evidence or reorg boundary.
        for (invalid,restore) in [
            ("UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()-interval '61 seconds'", "UPDATE shadow_v2.control SET direct_verified_at=clock_timestamp()"),
            ("UPDATE shadow_v2.control SET direct_sync_verified=false", "UPDATE shadow_v2.control SET direct_sync_verified=true"),
            ("UPDATE shadow_v2.serving SET reorg_epoch=1", "UPDATE shadow_v2.serving SET reorg_epoch=0"),
            ("UPDATE shadow_v2.serving SET invalidation_pending=true", "UPDATE shadow_v2.serving SET invalidation_pending=false"),
            ("UPDATE shadow_v2.serving SET sequence=0", "UPDATE shadow_v2.serving SET sequence=7"),
            ("UPDATE shadow_v2.control SET checkpoint_score=0", "UPDATE shadow_v2.control SET checkpoint_score=9223372036854775807"),
            ("UPDATE shadow_v2.acceptance_events SET kind='removed'", "UPDATE shadow_v2.acceptance_events SET kind='accepted'"),
            ("UPDATE blocks SET is_chain_block=false", "UPDATE blocks SET is_chain_block=true"),
        ] {
            sqlx::raw_sql(invalid).execute(&pool).await.unwrap();
            assert!(sync.observe_completed(&txid,&id).await.unwrap().is_none(),"{invalid}");
            sqlx::raw_sql(restore).execute(&pool).await.unwrap();
            assert!(sync.observe_completed(&txid,&id).await.unwrap().is_some(),"{restore}");
        }
        sqlx::query("INSERT INTO shadow_v2.acceptance_events VALUES(2,0,'removed',NULL,$1)")
            .bind(&block)
            .execute(&pool)
            .await
            .unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        sqlx::query("DELETE FROM shadow_v2.acceptance_events WHERE plan_id=2")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events VALUES(2,0,'accepted',$1,$2)")
            .bind(&id)
            .bind(vec![3u8; 32])
            .execute(&pool)
            .await
            .unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        sqlx::query("DELETE FROM shadow_v2.acceptance_events WHERE plan_id=2")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$2,10,'{}','{}','fixture','pending')")
            .bind(&id).bind(&block).execute(&pool).await.unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        sqlx::query("DELETE FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(&id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE covenant_actions SET decoded_args=jsonb_build_object('oversize',repeat('x',262145)) WHERE txid=$1")
            .bind(&id).execute(&pool).await.unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        sqlx::query("UPDATE covenant_actions SET decoded_args=NULL WHERE txid=$1")
            .bind(&id)
            .execute(&pool)
            .await
            .unwrap();
        let mut bank_lock = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(73421003)")
            .execute(&mut *bank_lock)
            .await
            .unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        bank_lock.rollback().await.unwrap();
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
            .execute(&mut *lock)
            .await
            .unwrap();
        assert!(sync.observe_completed(&txid, &id).await.unwrap().is_none());
        lock.rollback().await.unwrap();
    }
}

#[cfg(test)]
#[path = "serving_reorg_tests.rs"]
mod recovery_tests;

#[cfg(test)]
#[path = "serving_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "serving_history_tests.rs"]
mod history_tests;
