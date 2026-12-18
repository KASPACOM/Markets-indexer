use super::*;
use tokio::io::{AsyncReadExt,AsyncWriteExt};

async fn source(status: &str, body: String) -> (RestClient,tokio::task::JoinHandle<()>) {
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest=RestClient::new(format!("http://{}",listener.local_addr().unwrap())).unwrap();
    let date=chrono::Utc::now().to_rfc2822();
    let response=format!("HTTP/1.1 {status}\r\nDate: {date}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
    let handle=tokio::spawn(async move {
        let (mut socket,_)=listener.accept().await.unwrap();let mut request=[0;8192];socket.read(&mut request).await.unwrap();
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    (rest,handle)
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn collector_fetches_once_and_reuses_authenticated_body_after_restart(pool: PgPool) {
    let body=include_str!("../../tn12-indexer-crawl/tests/fixtures/pruned_funding_parent.json");
    let parent:RestTransaction=serde_json::from_str(body).unwrap();
    let (writer,job)=crate::independent_history::admission_tests::claim_preparation_fixture_with_reference(&pool,Some((parent.transaction_id.clone(),"4".into()))).await;
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    assert!(writer.prepare_history_job(job.2,&job.3).await.unwrap().is_none());
    let mut response:Value=serde_json::from_str(body).unwrap();
    // Parent acceptance is not evidence for the child; only immutable bytes are cached.
    response["is_accepted"]=serde_json::json!(false);
    for output in response["outputs"].as_array_mut().unwrap() {output.as_object_mut().unwrap().remove("index");}
    let (rest,server)=source("200 OK",response.to_string()).await;
    collect(&pool,&rest,"test-source","pace",&job).await.unwrap();server.await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_parent_bodies").fetch_one(&pool).await.unwrap(),1);
    assert!(writer.prepare_history_job(job.2,&job.3).await.unwrap().is_some());
    // A restart must use durable evidence without making another source request.
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let restarted=RestClient::new(format!("http://{}",listener.local_addr().unwrap())).unwrap();
    tokio::select! {
        result=collect(&pool,&restarted,"test-source","pace",&job) => {result.unwrap();},
        _=listener.accept() => panic!("cached parent triggered another REST request"),
    }
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_parent_bodies").fetch_one(&pool).await.unwrap(),1);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn absent_parent_remains_unverified_and_does_not_acquire_canonical_owner(pool: PgPool) {
    let (_,job)=crate::independent_history::admission_tests::claim_preparation_fixture_with_reference(&pool,Some(("ff".repeat(32),"0".into()))).await;
    sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql")).execute(&pool).await.unwrap();
    let (rest,server)=source("404 Not Found","{}".into()).await;
    collect(&pool,&rest,"test-source","pace",&job).await.unwrap();server.await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_parent_bodies").fetch_one(&pool).await.unwrap(),0);
    assert!(sqlx::query_scalar::<_,bool>("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control").fetch_one(&pool).await.unwrap());
}

#[test]
fn known_sibling_does_not_suppress_parent_fetch() {
    let mut seen=std::collections::BTreeSet::new();
    let parent="ff".repeat(32);
    // The first input's output exists locally; the second sibling is missing.
    assert!(!should_collect_parent(true,&parent,&mut seen));
    assert!(should_collect_parent(false,&parent,&mut seen));
    // A third missing sibling shares the same whole-body fetch.
    assert!(!should_collect_parent(false,&parent,&mut seen));
}
