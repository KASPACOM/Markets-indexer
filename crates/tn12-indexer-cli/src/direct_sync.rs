//! Priority direct TX lane for both canonical formats. Protocol effects still
//! have one writer; a queued TX never jumps an unfinished plan.
use super::*;
use tn12_indexer_crawl::RestClient;

// A normally replayed transaction needs publication, not another node fetch.
// Keep its hint intact: after a removal or checkpoint rewind it can be prepared
// again. This optimization does not publish or certify any receipt.
const NEXT_REQUEST: &str = r#"
UPDATE shadow_v2.tx_sync_requests SET attempted_at=clock_timestamp()
WHERE txid=(
    SELECT r.txid FROM shadow_v2.tx_sync_requests r
    WHERE expires_at>clock_timestamp()
      AND (attempted_at IS NULL OR attempted_at<clock_timestamp()-interval '2 seconds')
      AND NOT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.txid=r.txid)
      AND NOT EXISTS(
          SELECT 1 FROM shadow_v2.acceptance_events e
          JOIN shadow_v2.plans p ON p.id=e.plan_id
          JOIN blocks b ON b.hash=e.block_hash
          CROSS JOIN shadow_v2.control c
          WHERE e.txid=r.txid AND e.kind='accepted' AND p.status='completed'
            AND b.is_chain_block AND b.blue_score<=c.checkpoint_score
            AND NOT EXISTS(
                SELECT 1 FROM shadow_v2.acceptance_events removed
                WHERE removed.kind='removed' AND removed.block_hash=e.block_hash
                  AND (removed.plan_id,removed.cursor)>(e.plan_id,e.cursor)))
    ORDER BY attempted_at NULLS FIRST,requested_at,txid LIMIT 1
) RETURNING txid
"#;

pub struct PreparedDirect {
    ready: tokio::sync::mpsc::Receiver<(
        tn12_indexer_core::RestTransaction,
        Value,
        std::time::Instant,
    )>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for PreparedDirect {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl PreparedDirect {
    pub(super) fn take(&mut self) -> Option<(tn12_indexer_core::RestTransaction, Value)> {
        let (body, anchor, prepared_at) = self.ready.try_recv().ok()?;
        // Immutable evidence can wait behind a long historical plan. Publication
        // rechecks node membership while fenced, so age alone must not starve it.
        tracing::debug!(
            wait_ms = prepared_at.elapsed().as_millis(),
            "direct evidence admitted for fresh verification"
        );
        Some((body, anchor))
    }
    pub fn spawn(
        pool: PgPool,
        rest: RestClient,
        network: String,
        endpoint: String,
        confirmations: u64,
        parent_archive: Option<std::path::PathBuf>,
    ) -> Self {
        let (sender, ready) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(async move {
            loop {
                let Ok(slot) = sender.reserve().await else {
                    return;
                };
                let candidate: Result<Option<Vec<u8>>, sqlx::Error> =
                    sqlx::query_scalar(NEXT_REQUEST).fetch_optional(&pool).await;
                let txid = match candidate {
                    Ok(Some(id)) => hex::encode(id),
                    Ok(None) => {
                        drop(slot);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(%error,"direct sync request scan failed");
                        drop(slot);
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                };
                let fetch = async {
                    let mut source = ShadowSource::connect(&endpoint, &network).await?;
                    source
                        .direct_transaction_with_archive(
                            &rest,
                            &txid,
                            confirmations,
                            parent_archive.as_deref(),
                        )
                        .await
                };
                match tokio::time::timeout(Duration::from_secs(8), fetch).await {
                    Ok(Ok((body, anchor))) => slot.send((body, anchor, std::time::Instant::now())),
                    other => {
                        tracing::info!(%txid,result=?other,"direct sync pending; historical scanner continues");
                        drop(slot);
                    }
                }
            }
        });
        Self { ready, task }
    }
}

pub async fn tick(
    url: &str,
    pool: &PgPool,
    owner: &str,
    network: &str,
    endpoint: &str,
    _confirmations: u64,
    prepared: Option<&mut PreparedDirect>,
    allow_request: bool,
) -> Result<bool> {
    let direct_sync_enabled = prepared.is_some();
    let format: i32 =
        sqlx::query_scalar("SELECT COALESCE((SELECT format_version FROM shadow_v2.identity),1)")
            .fetch_one(pool)
            .await?;
    let (active,installed):(Option<i64>,bool)=sqlx::query_as("SELECT active_plan,to_regclass('shadow_v2.direct_sync') IS NOT NULL FROM shadow_v2.control").fetch_one(pool).await?;
    if active.is_some() || !installed {
        return Ok(false);
    }
    let tracked:Vec<(Vec<u8>,i64)>=sqlx::query_as("SELECT block_hash,max(score) FROM shadow_v2.direct_sync GROUP BY block_hash ORDER BY max(score) DESC,block_hash DESC LIMIT 129").fetch_all(pool).await?;
    ensure!(tracked.len() <= 128, "direct acceptance bound exceeded");
    if !tracked.is_empty() {
        let mut source = ShadowSource::connect(endpoint, network).await?;
        let mut invalid = Vec::new();
        for (hash, score) in &tracked {
            if !source
                .direct_block_is_canonical(&hex::encode(hash), *score as u64)
                .await?
            {
                // Revoke reads before any later RPC can fail or time out.
                revoke(pool, format).await?;
                invalid.push(hex::encode(hash));
            }
        }
        if !invalid.is_empty() {
            // Rewind the whole bounded ahead set. Descendants precede parents
            // because accepting-chain scores increase with causal order.
            let hashes: Vec<_> = tracked.iter().map(|(h, _)| hex::encode(h)).collect();
            let mut tx = pool.begin().await?;
            let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
                .bind(owner)
                .fetch_one(&mut *tx)
                .await?;
            let current:Vec<(Vec<u8>,i64)>=sqlx::query_as("SELECT block_hash,max(score) FROM shadow_v2.direct_sync GROUP BY block_hash ORDER BY max(score) DESC,block_hash DESC").fetch_all(&mut *tx).await?;
            ensure!(
                current == tracked,
                "ahead ledger changed during reorg verification"
            );
            let steps:Vec<_>=hashes.iter().map(|hash|serde_json::json!({"kind":"remove","evidence":{"hash":hash,"direct_sync_rewind":true,"source_removed":invalid}})).collect();
            let admission = if format == 2 {
                "SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,$2) FROM shadow_v2.control"
            } else {
                "SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],$2) FROM shadow_v2.control"
            };
            let plan: i64 = sqlx::query_scalar(admission)
                .bind(epoch)
                .bind(serde_json::json!(steps))
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            complete(
                format,
                url,
                pool,
                network,
                epoch,
                plan,
                Some(endpoint),
                Some(direct_sync_enabled),
            )
            .await?;
            return Ok(true);
        }
    }
    if !allow_request {
        return Ok(false);
    }
    let Some(prepared) = prepared else {
        return Ok(false);
    };
    let Some((body, anchor)) = prepared.take() else {
        return Ok(false);
    };
    let txid = &body.transaction_id;
    let wanted:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE txid=$1 AND expires_at>clock_timestamp())").bind(hex::decode(txid)?).fetch_one(pool).await?;
    if !wanted {
        return Ok(false);
    }
    let writer =
        PgPersister::for_wrpc(pool.clone(), network.to_owned())?.with_bounded_writer_lock_wait();
    let (epoch, plan) = match writer.admit_shadow_direct(owner, &body, &anchor).await {
        Ok(ids) => ids,
        Err(error) => {
            tracing::warn!(%txid,error=%format!("{error:#}"),"direct sync admission pending; no active plan retained");
            return Ok(false);
        }
    };
    // Effects are durable, but no receipt or query can see them as verified
    // until the normal projector, publication and release complete.
    complete(
        format,
        url,
        pool,
        network,
        epoch,
        plan,
        Some(endpoint),
        Some(direct_sync_enabled),
    )
    .await?;
    Ok(true)
}

/// Revoke split receipts under the same read pin as reorg publication. Ordinary
/// history freshness remains independent of this transaction proof state.
async fn revoke(pool: &PgPool, format: i32) -> Result<()> {
    let mut tx = pool.begin().await?;
    if format == 2 {
        sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,reorg_epoch=reorg_epoch+1").execute(&mut *tx).await?;
    }
    sqlx::query("UPDATE shadow_v2.control SET ready=false,direct_sync_verified=false,source_checked_at=NULL").execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

async fn complete(
    format: i32,
    url: &str,
    pool: &PgPool,
    network: &str,
    epoch: i64,
    plan: i64,
    endpoint: Option<&str>,
    enabled: Option<bool>,
) -> Result<()> {
    if format == 2 {
        let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?
            .with_bounded_writer_lock_wait();
        super::split_runtime::apply_with_mode(
            pool,
            &writer,
            network,
            endpoint.context("split direct requires node")?,
            epoch,
            plan,
            enabled,
        )
        .await
    } else {
        apply_plan_with_sync_mode(url, pool, network, epoch, plan, endpoint, enabled).await
    }
}

/// Bind readiness to current node membership, including blocks ahead of the
/// historical cursor. Failure leaves reads fenced but allows the writer to
/// release and construct a durable rewind on its next cycle.
pub async fn verify_for_publication(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    network: &str,
    endpoint: Option<&str>,
    plan: i64,
) -> Result<()> {
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    if !installed {
        return Ok(());
    }
    let ahead: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_sync)")
        .fetch_one(&mut **tx)
        .await?;
    if endpoint.is_none() && !ahead {
        // Ordinary offline replay keeps its existing archive verification contract.
        return Ok(());
    }
    let blocks:Vec<(Vec<u8>,i64)>=sqlx::query_as("SELECT block_hash,score FROM shadow_v2.direct_sync UNION SELECT target_hash,target_score FROM shadow_v2.plans WHERE id=$1")
        .bind(plan).fetch_all(&mut **tx).await?;
    let check = async {
        let mut source = ShadowSource::connect(
            endpoint.context("direct verification needs a node")?,
            network,
        )
        .await?;
        ensure!(
            blocks.len() <= 129,
            "direct verification block bound exceeded"
        );
        for (hash, score) in blocks {
            ensure!(
                source
                    .direct_block_is_canonical(&hex::encode(hash), u64::try_from(score)?)
                    .await?,
                "direct proof is no longer canonical"
            );
        }
        Ok::<_, anyhow::Error>(())
    };
    let valid = matches!(
        tokio::time::timeout(Duration::from_secs(8), check).await,
        Ok(Ok(()))
    );
    sqlx::query("UPDATE shadow_v2.control SET direct_sync_verified=$1,source_checked_at=CASE WHEN $1 THEN clock_timestamp() ELSE NULL END")
        .bind(valid).execute(&mut **tx).await?;
    let split: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='shadow_v2' AND table_name='control' AND column_name='direct_verified_at')").fetch_one(&mut **tx).await?;
    if split {
        if !valid {
            // An unverified completion must never escape through the historical
            // freshness branch. Revoke before completing, and retain the old
            // plan epoch so completion cannot clear this invalidation.
            sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
                .execute(&mut **tx)
                .await?;
            sqlx::query("UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,reorg_epoch=reorg_epoch+1").execute(&mut **tx).await?;
        }
        sqlx::query("UPDATE shadow_v2.control SET direct_verified_at=CASE WHEN $1 THEN clock_timestamp() ELSE NULL END,direct_verified_epoch=CASE WHEN $1 THEN (SELECT reorg_epoch FROM shadow_v2.serving) ELSE NULL END").bind(valid).execute(&mut **tx).await?;
    }
    if !valid {
        tracing::warn!(
            plan,
            "publication retained with reads fenced; source reconciliation required"
        );
    }
    Ok(())
}

/// The prepared node window can discover a new acceptance after the earlier
/// membership check. Put the rewind in this immutable plan before its effects,
/// so acceptance mismatch cannot strand a half-applied historical plan.
pub async fn reconcile_prepared(
    pool: &PgPool,
    plan: &mut tn12_indexer_crawl::shadow_source::ShadowPlan,
) -> Result<()> {
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL")
            .fetch_one(pool)
            .await?;
    if !installed {
        return Ok(());
    }
    let tracked:Vec<(String,String)>=sqlx::query_as("SELECT encode(txid,'hex'),encode(block_hash,'hex') FROM shadow_v2.direct_sync ORDER BY score DESC,ordinal DESC LIMIT 129").fetch_all(pool).await?;
    ensure!(tracked.len() <= 128, "ahead ledger bound exceeded");
    let inputs:Vec<(String,String,String)>=sqlx::query_as("SELECT encode(d.txid,'hex'),i->>0,i->>1 FROM shadow_v2.direct_sync d CROSS JOIN LATERAL jsonb_array_elements(d.identity->'inputs') i LIMIT 4097").fetch_all(pool).await?;
    ensure!(inputs.len() <= 4096, "ahead input bound exceeded");
    let owners: std::collections::BTreeMap<_, _> = inputs
        .into_iter()
        .map(|(txid, parent, vout)| ((parent, vout), txid))
        .collect();
    let steps = plan
        .steps
        .as_array_mut()
        .context("prepared plan steps missing")?;
    let conflict = steps.iter().any(|s| {
        s["kind"] == "apply"
            && tracked.iter().any(|(txid, hash)| {
                s["evidence"]["transaction_id"] == *txid
                    && s["evidence"]["accepting_block_hash"] != *hash
            })
    });
    let conflict = conflict
        || steps.iter().any(|s| {
            s["kind"] == "apply"
                && s["evidence"]["inputs"].as_array().is_some_and(|inputs| {
                    inputs.iter().any(|i| {
                        let key = (
                            i["previous_outpoint_hash"]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned(),
                            i["previous_outpoint_index"]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned(),
                        );
                        owners
                            .get(&key)
                            .is_some_and(|owner| s["evidence"]["transaction_id"] != *owner)
                    })
                })
        });
    if !conflict {
        return Ok(());
    }
    sqlx::query("UPDATE shadow_v2.control SET ready=false,direct_sync_verified=false,source_checked_at=NULL").execute(pool).await?;
    let mut hashes = Vec::new();
    for (_, hash) in &tracked {
        if !hashes.contains(hash) {
            hashes.push(hash.clone());
        }
    }
    let old = std::mem::take(steps);
    steps.extend(hashes.iter().map(|hash|serde_json::json!({"kind":"remove","evidence":{"hash":hash,"direct_sync_rewind":true,"reason":"node_acceptance_replacement"}})));
    steps.extend(old.into_iter().filter(|s| {
        !(s["kind"] == "remove" && hashes.iter().any(|h| s["evidence"]["hash"] == *h))
    }));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tn12_indexer_crawl::shadow_source::ShadowPlan;

    #[tokio::test]
    async fn prepared_direct_survives_a_long_historical_plan() {
        let (sender, ready) = tokio::sync::mpsc::channel(1);
        let mut preparing = PreparedDirect {
            ready,
            task: tokio::spawn(std::future::pending()),
        };
        let body: tn12_indexer_core::RestTransaction = serde_json::from_value(json!({
            "transaction_id":"11".repeat(32), "inputs":[], "outputs":[], "is_accepted":true
        }))
        .unwrap();
        sender
            .send((
                body,
                json!({"hash":"22".repeat(32)}),
                std::time::Instant::now() - Duration::from_secs(60),
            ))
            .await
            .unwrap();
        let (body, anchor) = preparing
            .take()
            .expect("long catch-up must not discard direct evidence");
        assert_eq!(body.transaction_id, "11".repeat(32));
        assert_eq!(anchor["hash"], "22".repeat(32));
        assert!(preparing.take().is_none());
    }

    async fn ledger(pool: &PgPool) -> i64 {
        sqlx::raw_sql(shadow::MIGRATION)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=0,source_validated=true,seed_manifest='{}'").bind(vec![0u8;32]).execute(pool).await.unwrap();
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('fixture')")
            .fetch_one(pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar(
            "SELECT shadow_v2.begin_plan($1,$2,$2,0,ARRAY['ingestor','projection'],'[]')",
        )
        .bind(epoch)
        .bind(vec![0u8; 32])
        .fetch_one(pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES($1,$2,100,$3,'test',$4)")
            .bind(vec![1u8;32]).bind(vec![2u8;32]).bind(json!({"inputs":[["ab".repeat(32),"0","signature","1"]]})).bind(plan).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        for consumer in ["ingestor", "projection"] {
            sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
                .bind(epoch)
                .bind(plan)
                .bind(consumer)
                .execute(pool)
                .await
                .unwrap();
        }
        sqlx::query("SELECT shadow_v2.publish($1,$2,0)")
            .bind(epoch)
            .bind(plan)
            .execute(pool)
            .await
            .unwrap();
        shadow::release_repaired_plan(pool, epoch, plan)
            .await
            .unwrap();
        plan
    }
    fn prepared(txid: u8, block: u8) -> ShadowPlan {
        ShadowPlan {
            target: ChainAnchor {
                network: "testnet-10".into(),
                block_hash: hex::encode([block; 32]),
                blue_score: 110,
            },
            steps: json!([{"kind":"apply","evidence":{"transaction_id":hex::encode([txid;32]),"accepting_block_hash":hex::encode([block;32]),"inputs":[{"previous_outpoint_hash":"ab".repeat(32),"previous_outpoint_index":"0"}]}}]),
        }
    }
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn historical_different_txid_double_spend_rewinds_before_admission(pool: PgPool) {
        ledger(&pool).await;
        let mut plan = prepared(3, 4);
        reconcile_prepared(&pool, &mut plan).await.unwrap();
        assert_eq!(plan.steps[0]["kind"], "remove");
        assert_eq!(plan.steps[0]["evidence"]["hash"], hex::encode([2u8; 32]));
        assert_eq!(
            plan.steps[1]["evidence"]["transaction_id"],
            hex::encode([3u8; 32])
        );
        let (ready, active): (bool, Option<i64>) =
            sqlx::query_as("SELECT ready,active_plan FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((ready, active), (false, None));
    }
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn historical_exact_duplicate_keeps_ahead_effects_but_reacceptance_rewinds(pool: PgPool) {
        ledger(&pool).await;
        let mut unchanged = prepared(1, 2);
        reconcile_prepared(&pool, &mut unchanged).await.unwrap();
        assert_eq!(unchanged.steps.as_array().unwrap().len(), 1);
        let mut changed = prepared(1, 4);
        reconcile_prepared(&pool, &mut changed).await.unwrap();
        assert_eq!(changed.steps[0]["kind"], "remove");
    }
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn unavailable_direct_proof_fences_reads_without_stranding_plan(pool: PgPool) {
        ledger(&pool).await;
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('verify')")
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar(
            "SELECT shadow_v2.begin_plan($1,$2,$2,0,ARRAY['ingestor','projection'],'[]')",
        )
        .bind(epoch)
        .bind(vec![0u8; 32])
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        verify_for_publication(&mut tx, "testnet-10", Some("invalid-endpoint"), plan)
            .await
            .unwrap();
        for consumer in ["ingestor", "projection"] {
            sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
                .bind(epoch)
                .bind(plan)
                .bind(consumer)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        sqlx::query("SELECT shadow_v2.publish($1,$2,0)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        shadow::release_repaired_plan(&pool, epoch, plan)
            .await
            .unwrap();
        let state: (bool, Option<i64>) =
            sqlx::query_as("SELECT ready,active_plan FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state, (false, None));
    }
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn sealed_direct_plan_rechecks_node_before_release(pool: PgPool) {
        ledger(&pool).await;
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('resume')")
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],'[]') FROM shadow_v2.control")
            .bind(epoch).fetch_one(&pool).await.unwrap();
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
        sqlx::query("UPDATE shadow_v2.control SET direct_sync_verified=true,source_checked_at=clock_timestamp()")
            .execute(&pool).await.unwrap();
        // Model restart after seal: old freshness must not authorize release.
        apply_plan(
            "unused",
            &pool,
            "testnet-10",
            epoch,
            plan,
            Some("invalid-endpoint"),
        )
        .await
        .unwrap();
        let state: (bool, Option<i64>, bool) = sqlx::query_as(
            "SELECT ready,active_plan,source_checked_at IS NULL FROM shadow_v2.control",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, (false, None, true));
    }

    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn unfinished_direct_fetch_does_not_hold_the_historical_worker(pool: PgPool) {
        sqlx::raw_sql(shadow::MIGRATION)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("SELECT shadow_v2.request_tx_sync($1)")
            .bind(vec![1u8; 32])
            .execute(&pool)
            .await
            .unwrap();
        let (_sender, ready) = tokio::sync::mpsc::channel(1);
        let mut preparing = PreparedDirect {
            ready,
            task: tokio::spawn(std::future::pending()),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            tick(
                "unused",
                &pool,
                "test",
                "testnet-10",
                "unused",
                0,
                Some(&mut preparing),
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !result,
            "history can proceed while direct source lookup is pending"
        );
    }
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn split_failed_final_proof_fences_even_a_fresh_historical_checkpoint(pool: PgPool) {
        ledger(&pool).await;
        sqlx::query("UPDATE shadow_v2.control SET seed_manifest=jsonb_build_object('decoder_revision','fixture')").execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        // The CLI's normal format transition still refuses outstanding ahead
        // work. This fixture explicitly exercises an already-active split lane.
        sqlx::raw_sql("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(&mut *tx).await.unwrap();
        sqlx::raw_sql(include_str!(
            "../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../tn12-indexer-db/shadow-migrations/008_split_direct.sql"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        sqlx::query("UPDATE shadow_v2.serving SET ready=true,bank='a',checkpoint_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint").execute(&pool).await.unwrap();
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('verify-split')")
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,checkpoint_hash,checkpoint_hash,checkpoint_score,'[]') FROM shadow_v2.control").bind(epoch).fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        verify_for_publication(&mut tx, "testnet-10", Some("invalid-endpoint"), plan)
            .await
            .unwrap();
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(
            "SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))",
        )
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let state: (bool,bool,bool,bool) = sqlx::query_as("SELECT s.ready,s.invalidation_pending,c.direct_sync_verified,c.direct_verified_at IS NULL FROM shadow_v2.serving s CROSS JOIN shadow_v2.control c").fetch_one(&pool).await.unwrap();
        assert_eq!(state, (false, true, false, true));
    }
}
