use super::*;
use axum::body::{to_bytes,Body};

fn history_request(path: &str) -> Request {
    Request::builder().uri(path).body(Body::empty()).unwrap()
}

#[sqlx::test(migrations = false)]
async fn history_health_is_available_before_installation_without_a_serving_bank(pool: PgPool) {
    let state=Serving::new(pool,[Router::new(),Router::new()]);
    let response=pinned(state,history_request("/health/history")).await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    let value:Value=serde_json::from_slice(&to_bytes(response.into_body(),4096).await.unwrap()).unwrap();
    assert_eq!(value["mode"],"not_installed");
    assert_eq!(value["coverageStatus"],"incomplete");
}

#[sqlx::test(migrations = false)]
async fn empty_history_queue_does_not_certify_coverage_or_require_fresh_serving(pool: PgPool) {
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001'); UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=10,source_validated=true,seed_manifest='{\"decoder_revision\":\"fixture\"}'; CREATE TABLE blocks(hash bytea PRIMARY KEY,blue_score bigint,timestamp_ms bigint,is_chain_block boolean); CREATE TABLE indexer_deferred_decodes(sequence bigint,txid bytea,block_hash bytea,raw_transaction jsonb,status text,reason text,attempts integer,last_error text)").execute(&pool).await.unwrap();
    let mut tx=pool.begin().await.unwrap();
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/003_worker_split.sql")).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/012_independent_history.sql")).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET retained_bytes=256,max_retained_bytes=320").execute(&pool).await.unwrap();
    let state=Serving::new(pool.clone(),[Router::new(),Router::new()]);
    let response=pinned(state.clone(),history_request("/health/history")).await.unwrap();
    assert_eq!(response.status(),StatusCode::OK);
    let value:Value=serde_json::from_slice(&to_bytes(response.into_body(),4096).await.unwrap()).unwrap();
    assert_eq!(value["states"],json!({}));
    assert_eq!(value["coverageStatus"],"incomplete");
    let response=pinned(state,history_request("/metrics")).await.unwrap();
    let metrics=String::from_utf8(to_bytes(response.into_body(),16384).await.unwrap().to_vec()).unwrap();
    assert!(metrics.contains("shadow_history_committed_total 0"));
    assert!(metrics.lines().any(|line| line == "shadow_retained_evidence_bytes 256"));
    assert!(metrics.lines().any(|line| line == "shadow_max_retained_evidence_bytes 320"));
    assert!(metrics.contains("shadow_history_jobs{state=\"needs_review\"} 0"));
    assert!(!sqlx::query_scalar::<_,bool>("SELECT ready FROM shadow_v2.serving").fetch_one(&pool).await.unwrap());
}
