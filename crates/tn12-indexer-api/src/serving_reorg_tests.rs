//! Real canonical removal/completion with synchronized HTTP read admission.
//! Bank routes are fixed snapshots here; Python's real-builder regression
//! separately verifies projection and stale-target publication.
use super::*;
use axum::{
    body::{to_bytes, Body},
    routing::get,
};
use serde_json::Value;
use tn12_indexer_core::RestTransaction;
use tn12_indexer_db::{shadow, PgPersister};
use tokio::sync::Notify;

async fn complete(pool: &PgPool, epoch: i64, plan: i64) {
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))",
    )
    .bind(epoch)
    .bind(plan)
    .execute(pool)
    .await
    .unwrap();
}
async fn fresh_proof(pool: &PgPool) {
    // Mock successful node verification, without claiming current-state coverage.
    sqlx::query("UPDATE shadow_v2.control SET direct_sync_enabled=true,direct_sync_verified=true,direct_verified_at=clock_timestamp(),direct_verified_epoch=(SELECT reorg_epoch FROM shadow_v2.serving)").execute(pool).await.unwrap();
}
async fn assert_receipt(serving: &Serving, txid: &str, indexed: bool) {
    let response = serving.sync.as_ref().unwrap().receipt(txid, false).await;
    assert_eq!(
        response.status(),
        if indexed {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        }
    );
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["indexed"], indexed);
    assert_eq!(body["pending"], !indexed);
    if indexed {
        assert_eq!(body["verificationScope"], "accepted-transaction");
        assert_eq!(body["currentStateVerified"], false);
        assert!(!body["actions"].as_array().unwrap().is_empty());
    } else {
        assert_eq!(body["actions"], json!([]));
    }
}

fn read(path: &str) -> Request {
    Request::builder().uri(path).body(Body::empty()).unwrap()
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn split_reorg_revokes_receipts_and_fences_balances_until_publication(pool: PgPool) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,checkpoint_score=0,source_validated=true,seed_manifest='{}'")
        .bind(vec![0u8;32]).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture')").execute(&pool).await.unwrap();
    for migration in [
        include_str!("../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/008_split_direct.sql"),
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    }
    let mut body: RestTransaction = serde_json::from_str(include_str!(
        "../../tn12-indexer-db/tests/fixtures/tn10-identity-genesis.json"
    ))
    .unwrap();
    let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
    let anchor = |b: &RestTransaction| json!({"hash":b.accepting_block_hash,"score":b.accepting_block_blue_score,"time":b.accepting_block_time,"daa":0,"parents":[]});
    let (epoch, plan) = writer
        .admit_shadow_direct("original", &body, &anchor(&body))
        .await
        .unwrap();
    complete(&pool, epoch, plan).await;
    fresh_proof(&pool).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let old = Router::new().route(
        "/balances",
        get({
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Json(json!({"snapshot":"before-reorg"}))
                }
            }
        }),
    );
    let new = Router::new().route(
        "/balances",
        get(|| async { Json(json!({"snapshot":"replacement"})) }),
    );
    let serving =
        Serving::new(pool.clone(), [old, new]).with_sync_banks([pool.clone(), pool.clone()]);
    let tx_path = format!("/tx/{}", body.transaction_id);
    assert_receipt(&serving, &body.transaction_id, true).await;
    let response = pinned(serving.clone(), read(&tx_path)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let actions: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert!(!actions.as_array().unwrap().is_empty());
    // Simulate the already published old bank, then hold a real HTTP read pin.
    sqlx::query("UPDATE shadow_v2.serving SET bank='a',sequence=1,generation=1,ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint").execute(&pool).await.unwrap();
    let reader = tokio::spawn(pinned(serving.clone(), read("/balances")));
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('reorg')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps = json!([{"kind":"remove","evidence":{"hash":body.accepting_block_hash,"direct_sync_rewind":true}}]);
    let mut blocked = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout='100ms'")
        .execute(&mut *blocked)
        .await
        .unwrap();
    let error = sqlx::query("SELECT shadow_v2.begin_canonical($1,$2,$2,0,$3)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(&steps)
        .execute(&mut *blocked)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55P03")
    );
    blocked.rollback().await.unwrap();
    release.notify_one();
    let response = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(response.headers()["x-indexer-serving-generation"], "1");
    let old: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
    assert_eq!(old["snapshot"], "before-reorg");
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,0,$3)")
        .bind(epoch)
        .bind(vec![0u8; 32])
        .bind(&steps)
        .fetch_one(&pool)
        .await
        .unwrap();
    for removed in [false, true] {
        if removed {
            writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
        }
        assert_receipt(&serving, &body.transaction_id, false).await;
        assert_eq!(
            pinned(serving.clone(), read(&tx_path))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            pinned(serving.clone(), read("/balances"))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    complete(&pool, epoch, plan).await;
    fresh_proof(&pool).await;
    assert_receipt(&serving, &body.transaction_id, false).await;
    // Even fresh verification cannot resurrect the removed immutable snapshot.
    assert_eq!(
        pinned(serving.clone(), read(&tx_path))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    body.accepting_block_hash = Some("91".repeat(32));
    let (epoch, plan) = writer
        .admit_shadow_direct("replacement", &body, &anchor(&body))
        .await
        .unwrap();
    assert_eq!(
        pinned(serving.clone(), read(&tx_path))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    complete(&pool, epoch, plan).await;
    fresh_proof(&pool).await;
    assert_receipt(&serving, &body.transaction_id, true).await;
    let response = pinned(serving.clone(), read(&tx_path)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["x-indexer-verification-scope"],
        "accepted-transaction"
    );
    assert_eq!(
        pinned(serving.clone(), read("/balances"))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Only the independently published bank reopens current-state routes.
    sqlx::query("UPDATE shadow_v2.serving SET bank='b',generation=3,sequence=3,ready=true,checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint").execute(&pool).await.unwrap();
    let response = pinned(serving, read("/balances")).await.unwrap();
    assert_eq!(response.headers()["x-indexer-serving-generation"], "3");
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
    assert_eq!(result["snapshot"], "replacement");
}
