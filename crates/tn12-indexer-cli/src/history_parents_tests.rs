use super::*;
use tokio::io::{AsyncReadExt,AsyncWriteExt};

async fn source(status: &str, body: String) -> (RestClient,tokio::task::JoinHandle<()>) {
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest=RestClient::new(format!("http://{}",listener.local_addr().unwrap())).unwrap();
    let response=format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
    let handle=tokio::spawn(async move {
        let (mut socket,_)=listener.accept().await.unwrap();let mut request=[0;8192];socket.read(&mut request).await.unwrap();
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    (rest,handle)
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn collector_fetches_once_and_reuses_authenticated_body_after_restart(pool: PgPool) {
    let (writer,job)=crate::independent_history::admission_tests::claim_preparation_fixture(&pool).await;
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    let body=include_str!("../../tn12-indexer-crawl/tests/fixtures/pruned_funding_parent.json");
    let parent:RestTransaction=serde_json::from_str(body).unwrap();
    let mut raw:Value=sqlx::query_scalar("SELECT raw_transaction FROM indexer_deferred_decodes WHERE sequence=$1").bind(job.2).fetch_one(&pool).await.unwrap();
    raw["inputs"][0]["previous_outpoint_hash"]=serde_json::json!(parent.transaction_id);
    raw["inputs"][0]["previous_outpoint_index"]=serde_json::json!("4");
    sqlx::query("UPDATE indexer_deferred_decodes SET raw_transaction=$2 WHERE sequence=$1").bind(job.2).bind(raw).execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(job.2,&job.3).await.unwrap().is_none());
    let (rest,server)=source("200 OK",body.into()).await;
    collect(&pool,&rest,"test-source","pace",&job).await.unwrap();server.await.unwrap();
    assert!(writer.prepare_history_job(job.2,&job.3).await.unwrap().is_some());
    // The server is gone. A new collector invocation must use durable evidence.
    collect(&pool,&rest,"test-source","pace",&job).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_parent_bodies").fetch_one(&pool).await.unwrap(),1);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn absent_parent_remains_unverified_and_does_not_acquire_canonical_owner(pool: PgPool) {
    let (_,job)=crate::independent_history::admission_tests::claim_preparation_fixture(&pool).await;
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    let (rest,server)=source("404 Not Found","{}".into()).await;
    collect(&pool,&rest,"test-source","pace",&job).await.unwrap();server.await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_parent_bodies").fetch_one(&pool).await.unwrap(),0);
    assert!(sqlx::query_scalar::<_,bool>("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
}
