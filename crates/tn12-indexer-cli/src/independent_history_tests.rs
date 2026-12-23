use super::*;
use borsh::{BorshDeserialize, BorshSerialize};
use futures::{SinkExt, StreamExt};
use kaspa_rpc_core::api::ops::RpcApiOps;
use kaspa_wrpc_client::prelude::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tn12_indexer_core::{RestTransaction, RestTxInput, RestTxOutput};
use tn12_indexer_db::Persister;
use tokio_tungstenite::tungstenite::Message;
use workflow_rpc::messages::borsh::{BorshReqHeader, BorshServerMessageHeader, ServerMessageKind};
use workflow_serializer::prelude::Serializable;

fn response<R: BorshSerialize>(
    id: u64,
    op: RpcApiOps,
    body: std::result::Result<R, workflow_rpc::error::ServerError>,
) -> Vec<u8> {
    let mut bytes = borsh::to_vec(&BorshServerMessageHeader::new(
        Some(id),
        ServerMessageKind::Success,
        Some(op),
    ))
    .unwrap();
    bytes.extend(borsh::to_vec(&body).unwrap());
    bytes
}

async fn pruned_node(
    mismatch: bool,
) -> (
    String,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let headers = Arc::new(AtomicUsize::new(0));
    let outputs = Arc::new(AtomicUsize::new(0));
    let h = headers.clone();
    let o = outputs.clone();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
            let mut wire = bytes.as_slice();
            let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
            let id = header.id.unwrap();
            let op = header.op;
            let bytes = match op {
                RpcApiOps::GetServerInfo => response(
                    id,
                    op,
                    Ok(Serializable(GetServerInfoResponse {
                        rpc_api_version: 1,
                        rpc_api_revision: 0,
                        server_version: "history-fixture".into(),
                        network_id: "testnet-10".parse().unwrap(),
                        has_utxo_index: true,
                        is_synced: true,
                        virtual_daa_score: 2000,
                    })),
                ),
                RpcApiOps::GetBlock => {
                    h.fetch_add(1, Ordering::SeqCst);
                    response::<Serializable<GetBlockResponse>>(
                        id,
                        op,
                        Err(workflow_rpc::error::ServerError::Text(
                            "cannot find header: pruned".into(),
                        )),
                    )
                }
                RpcApiOps::GetUtxosByAddresses => {
                    o.fetch_add(1, Ordering::SeqCst);
                    let script = hex::decode(format!("aa20{}87", "71".repeat(32))).unwrap();
                    response(
                        id,
                        op,
                        Ok(Serializable(GetUtxosByAddressesResponse::new(vec![
                            RpcUtxosByAddressesEntry {
                                address: None,
                                outpoint: RpcTransactionOutpoint {
                                    transaction_id: hex::encode([2u8; 32]).parse().unwrap(),
                                    index: 0,
                                },
                                utxo_entry: RpcUtxoEntry::new(
                                    if mismatch { 2 } else { 1 },
                                    kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, script),
                                    0,
                                    false,
                                    None,
                                ),
                            },
                        ]))),
                    )
                }
                _ => panic!("unexpected history source operation {op:?}"),
            };
            socket.send(Message::Binary(bytes)).await.unwrap();
        }
    });
    (url, headers, outputs, task)
}

async fn prepared_fixture(pool: &PgPool) -> (PgPersister,i64) {prepared_fixture_with_reference(pool,None).await}
async fn prepared_fixture_with_reference(pool: &PgPool, reference: Option<(String,String)>) -> (PgPersister, i64) {
    prepared_fixture_with_input_count(pool, reference, 1).await
}

// The parent-retry fixture needs a second, locally retained input.
async fn prepared_fixture_with_extra_input(pool: &PgPool, reference: Option<(String,String)>, extra_input: bool) -> (PgPersister, i64) {
    prepared_fixture_with_input_count(pool, reference, if extra_input { 2 } else { 1 }).await
}

async fn prepared_fixture_with_input_count(pool: &PgPool, reference: Option<(String,String)>, count: usize) -> (PgPersister, i64) {
    prepared_fixture_with_layout(pool, reference, count, false).await
}

async fn prepared_fixture_with_layout(pool: &PgPool, reference: Option<(String,String)>, count: usize, distinct: bool) -> (PgPersister, i64) {
    prepared_fixture_with_pending(pool, reference, count, distinct, false).await
}

async fn prepared_fixture_with_pending(pool: &PgPool, reference: Option<(String,String)>, count: usize, distinct: bool, pending_parents: bool) -> (PgPersister, i64) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,source_validated=true")
        .bind(vec![0u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let mut parent = RestTransaction {
        transaction_id: hex::encode([1u8; 32]),
        version: 0,
        is_accepted: true,
        subnetwork_id: "0100000000000000000000000000000000000000".into(),
        accepting_block_hash: Some(hex::encode([1u8; 32])),
        accepting_block_blue_score: Some(1),
        accepting_block_time: Some(1001),
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 1,
            script_public_key: format!("20{}ac", "71".repeat(32)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut child = RestTransaction {
        transaction_id: hex::encode([2u8; 32]),
        version: 1,
        is_accepted: true,
        accepting_block_hash: Some(hex::encode([2u8; 32])),
        accepting_block_blue_score: Some(2),
        accepting_block_time: Some(1002),
        inputs: vec![RestTxInput {
            previous_outpoint_hash: parent.transaction_id.clone(),
            previous_outpoint_index: "0".into(),
            ..Default::default()
        }],
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 1,
            script_public_key: format!("aa20{}87", "71".repeat(32)),
            ..Default::default()
        }],
        ..Default::default()
    };
    parent.outputs = (0..count).map(|index| RestTxOutput {
        index: index as u64, ..parent.outputs[0].clone()
    }).collect();
    child.inputs = (0..count).map(|index| RestTxInput {
        previous_outpoint_index: index.to_string(), ..child.inputs[0].clone()
    }).collect();
    if let Some((id,vout))=&reference {child.inputs[0].previous_outpoint_hash=id.clone();child.inputs[0].previous_outpoint_index=vout.clone();}
    let parents = if distinct {
        (0..count).map(|index| {
            let mut p = parent.clone();
            p.transaction_id = format!("{:064x}", index + 100);
            p.outputs.truncate(1);
            if pending_parents {
                p.version = 1;
                p.subnetwork_id = "00".repeat(20);
                // The unresolved contract output keeps parent ancestry pending;
                // the child references only the separate ordinary change output.
                p.outputs.push(RestTxOutput {
                    index: 1, amount: 1,
                    script_public_key: format!("aa20{}87", "72".repeat(32)),
                    ..Default::default()
                });
                p.inputs = vec![RestTxInput {
                    previous_outpoint_hash: format!("{:064x}", index + 1000),
                    previous_outpoint_index: "0".into(), ..Default::default()
                }];
            }
            child.inputs[index].previous_outpoint_hash = p.transaction_id.clone();
            child.inputs[index].previous_outpoint_index = "0".into();
            p
        }).collect::<Vec<_>>()
    } else { vec![parent] };
    let child_step = serde_json::json!({"kind":"apply","evidence":child});
    let mut steps = parents.into_iter().map(|p| serde_json::json!({"kind":"apply","evidence":p})).collect::<Vec<_>>();
    if pending_parents { steps.push(child_step); } else { steps.insert(0, child_step); }
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('fixture')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,20,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![20u8;32]).bind(serde_json::json!(steps)).fetch_one(pool).await.unwrap();
    let writer = PgPersister::new(pool.clone());
    for ordinal in 0..steps.len() {
        writer.apply_shadow_step(epoch, plan, ordinal as i64).await.unwrap();
    }
    if pending_parents {
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending' AND txid<>$1")
            .bind(vec![2u8;32]).fetch_one(pool).await.unwrap(), count as i64,
            "fixture must retain genuinely unresolved contract parents");
    }
    for consumer in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(consumer)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest='{\"decoder_revision\":\"fixture\"}'")
        .execute(pool)
        .await
        .unwrap();
    for migration in [
        include_str!("../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/003_tx_sync.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/008_split_direct.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/012_independent_history.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/014_history_ready_claim.sql"),
    ] {
        sqlx::raw_sql(migration).execute(pool).await.unwrap();
    }
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000,direct_sync_verified=true,direct_verified_epoch=0,direct_verified_at=clock_timestamp(),source_checked_at=clock_timestamp()").execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_control SET mode='apply',decoder_revision=$1")
        .bind(shadow::repair_decoder_revision())
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.history_discover($1,16)")
        .bind(shadow::repair_decoder_revision())
        .execute(pool)
        .await
        .unwrap();
    if pending_parents {
        for _ in 0..(count / 16 + 1) {
            sqlx::query("SELECT shadow_v2.history_discover($1,16)")
                .bind(shadow::repair_decoder_revision()).execute(pool).await.unwrap();
        }
        sqlx::query("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 day' WHERE txid<>$1")
            .bind(vec![2u8;32]).execute(pool).await.unwrap();
    }
    let (job, lease, sequence): (i64, i64, i64) = sqlx::query_as(
        "SELECT id,lease_epoch,obligation_sequence FROM shadow_v2.history_claim('fixture',1)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if reference.is_some() {return (writer,job);}
    let (evidence, affected, epoch) = writer
        .prepare_history_job(sequence, shadow::repair_decoder_revision())
        .await
        .unwrap()
        .unwrap();
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'fixture',$3,$4,$5)")
        .bind(job)
        .bind(lease)
        .bind(evidence)
        .bind(affected)
        .bind(epoch)
        .execute(pool)
        .await
        .unwrap();
    (writer, job)
}

async fn admission_case(pool: PgPool, mismatch: bool) {
    let (writer, job) = prepared_fixture(&pool).await;
    let (url, headers, outputs, task) = pruned_node(mismatch).await;
    let mut admission = Admission::default();
    let mut committed = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            committed |= apply_one(
                &pool,
                &writer,
                "history-test",
                "testnet-10",
                &url,
                &mut admission,
            )
            .await
            .unwrap();
            let state: String =
                sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
                    .bind(job)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if state != "prepared" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(committed, !mismatch);
    assert_eq!(
        writer.has_utxo(&hex::encode([2u8; 32]), 0).await.unwrap(),
        !mismatch
    );
    let receipts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(receipts, if mismatch { 0 } else { 1 });
    assert_eq!(
        headers.load(Ordering::SeqCst),
        0,
        "pruned headers are not the historical acceptance authority"
    );
    assert_eq!(
        outputs.load(Ordering::SeqCst),
        1,
        "fresh current outputs must be checked"
    );
    drop(admission);
    task.await.unwrap();
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn admission_commits_retained_history_after_header_pruning(pool: PgPool) {
    admission_case(pool, false).await;
}
#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn admission_rejects_mismatched_current_output_after_header_pruning(pool: PgPool) {
    admission_case(pool, true).await;
}

pub(crate) async fn claim_preparation_fixture(pool: &PgPool) -> (PgPersister, (i64, i64, i64, String)) {
    claim_preparation_fixture_with_reference(pool,None).await
}
pub(crate) async fn claim_preparation_fixture_with_reference(pool: &PgPool,reference:Option<(String,String)>) -> (PgPersister,(i64,i64,i64,String)) {
    claim_preparation_fixture_with_extra_input(pool,reference,false).await
}
pub(crate) async fn claim_preparation_fixture_with_extra_input(pool: &PgPool,reference:Option<(String,String)>,extra_input:bool) -> (PgPersister,(i64,i64,i64,String)) {
    let (writer, id) = prepared_fixture_with_extra_input(pool,reference,extra_input).await;
    sqlx::query("UPDATE shadow_v2.history_jobs SET state='pending',evidence=NULL,affected=NULL,lease_owner=NULL,lease_until=NULL WHERE id=$1")
        .bind(id).execute(pool).await.unwrap();
    let job = sqlx::query_as("SELECT id,lease_epoch,obligation_sequence,decoder_revision FROM shadow_v2.history_claim('pace',1)")
        .fetch_one(pool).await.unwrap();
    (writer, job)
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn preparation_success_is_counted_for_fast_pacing(pool: PgPool) {
    let (writer, job) = claim_preparation_fixture(&pool).await;
    assert!(prepare_one(&pool, &writer, "pace", Some(&job), None, None).await.unwrap());
    let state: String = sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap();
    assert_eq!(state, "prepared");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn unavailable_preparation_is_not_counted_as_success(pool: PgPool) {
    let (writer, job) = claim_preparation_fixture(&pool).await;
    // The retained obligation is no longer mature enough for preparation.
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=0").execute(&pool).await.unwrap();
    assert!(!prepare_one(&pool, &writer, "pace", Some(&job), None, None).await.unwrap());
    let state: String = sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap();
    assert_eq!(state, "retry");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn preparation_error_and_lost_lease_are_not_counted_as_success(pool: PgPool) {
    let (writer, mut job) = claim_preparation_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.history_jobs SET lease_epoch=lease_epoch+1 WHERE id=$1")
        .bind(job.0).execute(&pool).await.unwrap();
    assert!(!prepare_one(&pool, &writer, "pace", Some(&job), None, None).await.unwrap());
    job.1 += 1;
    job.3 = "unapproved-decoder".into();
    assert!(!prepare_one(&pool, &writer, "pace", Some(&job), None, None).await.unwrap());
    let state: String = sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap();
    assert_eq!(state, "needs_review");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn locally_supported_history_does_not_wait_for_rest(pool: PgPool) {
    let (writer,job)=claim_preparation_fixture(&pool).await;
    let rest=tn12_indexer_crawl::RestClient::new("http://127.0.0.1:9".to_string()).unwrap();
    // No parent-evidence table is installed. A local repair must neither query
    // that optional cache nor require the configured network source to work.
    assert!(prepare_one(&pool,&writer,"pace",Some(&job),Some(&rest),Some("offline")).await.unwrap());
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn eighty_input_history_prepares_complete_snapshot_and_commits_once(pool: PgPool) {
    let (writer, job) = prepared_fixture_with_input_count(&pool, None, 80).await;
    let snapshot: Value = sqlx::query_scalar("SELECT affected FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job).fetch_one(&pool).await.unwrap();
    assert_eq!(snapshot["outpoints"].as_array().unwrap().len(), 81);
    // An absent row at the end of the last page must remain part of the proof.
    assert!(snapshot["outpoints"].as_array().unwrap().iter()
        .any(|r| r["vout"] == 79 && r["row"].is_null()));
    let mut tx = pool.begin().await.unwrap();
    let (epoch, plan) = writer.apply_history_job_in(&mut tx, job, "large-history").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx, job, epoch, plan).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
        .bind(job).fetch_one(&pool).await.unwrap(), 1);
    let mut tx = pool.begin().await.unwrap();
    assert!(writer.apply_history_job_in(&mut tx, job, "large-history").await.unwrap().is_none());
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn eighty_distinct_funding_parents_are_all_retained_in_history_proof(pool: PgPool) {
    let (writer, job) = prepared_fixture_with_layout(&pool, None, 80, true).await;
    let evidence: Value = sqlx::query_scalar("SELECT evidence FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job).fetch_one(&pool).await.unwrap();
    assert_eq!(evidence["evidence"]["parents"].as_array().unwrap().len(), 80);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts")
        .fetch_one(&pool).await.unwrap(), 0, "preparation must not certify coverage");
    let mut tx = pool.begin().await.unwrap();
    let (epoch, plan) = writer.apply_history_job_in(&mut tx, job, "many-parents").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx, job, epoch, plan).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
        .bind(job).fetch_one(&pool).await.unwrap(), 1);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn missing_last_page_outpoint_cannot_be_certified(pool: PgPool) {
    let (writer, job) = prepared_fixture_with_input_count(&pool, None, 80).await;
    sqlx::query("UPDATE shadow_v2.history_jobs SET affected=affected #- '{outpoints,79}' WHERE id=$1")
        .bind(job).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let error = writer.apply_history_job_in(&mut tx, job, "large-history").await.unwrap_err();
    assert!(error.to_string().contains("affected state"), "{error:#}");
    tx.rollback().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts")
        .fetch_one(&pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn tampered_parent_on_last_page_rejects_admission_without_receipt(pool: PgPool) {
    let (writer, job) = prepared_fixture_with_layout(&pool, None, 80, true).await;
    // Retained acceptance is append-only. Corrupt the untrusted preparation
    // artifact instead; admission must compare the last page with its source.
    let changed = sqlx::query("UPDATE shadow_v2.history_jobs SET evidence=jsonb_set(evidence,'{evidence,parents,79,outputs,0,amount}','999') WHERE id=$1 AND jsonb_array_length(evidence->'evidence'->'parents')=80")
        .bind(job).execute(&pool).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let mut tx = pool.begin().await.unwrap();
    let error = writer.apply_history_job_in(&mut tx, job, "many-parents").await.unwrap_err();
    assert!(error.to_string().contains("dependency proof"), "{error:#}");
    tx.rollback().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts")
        .fetch_one(&pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn eighty_pending_parents_do_not_block_verified_ordinary_change(pool: PgPool) {
    let (writer, job) = prepared_fixture_with_pending(&pool, None, 80, true, true).await;
    let mut tx = pool.begin().await.unwrap();
    let (epoch, plan) = writer.apply_history_job_in(&mut tx, job, "pending-parents").await.unwrap().unwrap();
    writer.finish_history_job_in(&mut tx, job, epoch, plan).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
        .fetch_one(&pool).await.unwrap(), 80, "parent ancestry must remain unverified");
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
        .bind(job).fetch_one(&pool).await.unwrap(), 1);
    assert!(!writer.has_utxo(&format!("{:064x}", 179), 0).await.unwrap(),
        "ordinary parent evidence must not import parent state");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn history_source_check_can_commit_before_the_next_dense_window(pool: PgPool) {
    let (writer, job) = prepared_fixture(&pool).await;
    let (url, _, outputs, task) = pruned_node(false).await;
    let mut admission = Admission::default();
    assert!(apply_one(
        &pool,
        &writer,
        "same-boundary",
        "testnet-10",
        &url,
        &mut admission
    )
    .await
    .unwrap());
    assert!(admission.pending.is_none());
    assert!(outputs.load(Ordering::SeqCst) > 0);
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    task.abort();
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn history_stale_check_refreshes_in_the_current_boundary(pool: PgPool) {
    let (writer, job) = prepared_fixture(&pool).await;
    let (url, _, outputs, task) = pruned_node(false).await;
    let stale = std::time::Instant::now() - Duration::from_secs(60);
    let handle = tokio::spawn(async move { (job, Ok(stale)) });
    while !handle.is_finished() {
        tokio::task::yield_now().await;
    }
    let mut admission = Admission {
        pending: Some(handle),
    };
    assert!(apply_one(
        &pool,
        &writer,
        "stale-boundary",
        "testnet-10",
        &url,
        &mut admission
    )
    .await
    .unwrap());
    assert!(
        outputs.load(Ordering::SeqCst) > 0,
        "stale observation must be replaced with fresh node evidence"
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    task.abort();
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn history_slow_check_yields_without_cancelling_or_committing(pool: PgPool) {
    let (writer, job) = prepared_fixture(&pool).await;
    let before: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c").fetch_one(&pool).await.unwrap();
    let (send, receive) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        receive.await.unwrap();
        (job, Ok(std::time::Instant::now()))
    });
    let mut admission = Admission {
        pending: Some(handle),
    };
    assert!(!apply_one(
        &pool,
        &writer,
        "slow-boundary",
        "testnet-10",
        "unused",
        &mut admission
    )
    .await
    .unwrap());
    assert!(!admission.pending.as_ref().unwrap().is_finished());
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    let after: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c").fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
    assert!(!writer.has_utxo(&hex::encode([2u8;32]),0).await.unwrap());
    let state: String = sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1").bind(job).fetch_one(&pool).await.unwrap();
    assert_eq!(state, "prepared");
    send.send(()).unwrap();
    while !admission.pending.as_ref().unwrap().is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(apply_one(
        &pool,
        &writer,
        "slow-boundary",
        "testnet-10",
        "unused",
        &mut admission
    )
    .await
    .unwrap());
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn history_failed_boundary_check_isolated_from_canonical_state(pool: PgPool) {
    let (writer, job) = prepared_fixture(&pool).await;
    let before: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    let (url, _, _, task) = pruned_node(true).await;
    let mut admission = Admission::default();
    assert!(!apply_one(
        &pool,
        &writer,
        "bad-boundary",
        "testnet-10",
        &url,
        &mut admission
    )
    .await
    .unwrap());
    let after: Value = sqlx::query_scalar("SELECT to_jsonb(c) FROM shadow_v2.control c")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, after);
    assert!(!writer.has_utxo(&hex::encode([2u8; 32]), 0).await.unwrap());
    let state: String = sqlx::query_scalar("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "needs_review");
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM shadow_v2.history_receipts WHERE job_id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    // Failed history leaves canonical ownership available to the live writer.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT shadow_v2.acquire('next-live-writer')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    task.abort();
}


async fn install_retention_policy(pool: &PgPool) {
    for migration in [
        include_str!("../../tn12-indexer-db/shadow-migrations/016_history_evidence_backoff.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql"),
        include_str!("../../tn12-indexer-db/shadow-migrations/027_history_retention_policy.sql"),
    ] {
        sqlx::raw_sql(migration).execute(pool).await.unwrap();
    }
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn seven_day_policy_keeps_old_scheduling_yield_retryable_until_checkpoint_advances(pool: PgPool) {
    let (writer, job) = claim_preparation_fixture(&pool).await;
    install_retention_policy(&pool).await;
    // Fixture block timestamps are old but every required body is available.
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=0").execute(&pool).await.unwrap();
    assert!(!prepare_one(&pool,&writer,"pace",Some(&job),None,None).await.unwrap());
    let state: (String,String) = sqlx::query_as("SELECT state,error_kind FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap();
    assert_eq!(state,("retry".into(),"evidence_pending".into()));
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000").execute(&pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()").execute(&pool).await.unwrap();
    let resumed = sqlx::query_as("SELECT id,lease_epoch,obligation_sequence,decoder_revision FROM shadow_v2.history_claim('pace',1)")
        .fetch_one(&pool).await.unwrap();
    assert!(prepare_one(&pool,&writer,"pace",Some(&resumed),None,None).await.unwrap());
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT state FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap(),"prepared");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn seven_day_policy_requires_real_missing_parent_response_and_preserves_unverified_state(pool: PgPool) {
    use tokio::io::{AsyncReadExt,AsyncWriteExt};
    let (writer,job)=claim_preparation_fixture_with_reference(&pool,Some(("ff".repeat(32),"0".into()))).await;
    install_retention_policy(&pool).await;
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest=tn12_indexer_crawl::RestClient::new(format!("http://{}",listener.local_addr().unwrap())).unwrap();
    let server=tokio::spawn(async move {
        let (mut socket,_)=listener.accept().await.unwrap();
        let mut request=[0;8192];socket.read(&mut request).await.unwrap();
        socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
    });
    assert!(!prepare_one(&pool,&writer,"pace",Some(&job),Some(&rest),Some("test-source")).await.unwrap());
    server.await.unwrap();
    let state:(String,String)=sqlx::query_as("SELECT state,error_kind FROM shadow_v2.history_jobs WHERE id=$1")
        .bind(job.0).fetch_one(&pool).await.unwrap();
    assert_eq!(state,("needs_review".into(),"outside_retention".into()));
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM shadow_v2.history_receipts").fetch_one(&pool).await.unwrap(),0);
    assert_eq!(sqlx::query_scalar::<_,String>("SELECT status FROM indexer_deferred_decodes WHERE sequence=$1")
        .bind(job.2).fetch_one(&pool).await.unwrap(),"pending");
    assert!(sqlx::query_scalar::<_,bool>("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control")
        .fetch_one(&pool).await.unwrap());
}
