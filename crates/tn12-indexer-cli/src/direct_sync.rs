//! Priority direct TX lane for the format-1 publisher. Protocol effects still
//! have one writer; a queued TX never jumps an unfinished plan.
use super::*;
use tn12_indexer_crawl::RestClient;

pub async fn tick(
    url: &str,
    pool: &PgPool,
    owner: &str,
    network: &str,
    endpoint: &str,
    confirmations: u64,
    rest: Option<&RestClient>,
    allow_request: bool,
) -> Result<bool> {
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
                sqlx::query("UPDATE shadow_v2.control SET ready=false,direct_sync_verified=false,source_checked_at=NULL").execute(pool).await?;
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
            let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,checkpoint_hash,checkpoint_score,ARRAY['ingestor','projection'],$2) FROM shadow_v2.control")
                .bind(epoch).bind(serde_json::json!(steps)).fetch_one(&mut *tx).await?;
            tx.commit().await?;
            apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await?;
            return Ok(true);
        }
    }
    let Some(rest) = rest.filter(|_| allow_request) else {
        return Ok(false);
    };
    let candidate:Option<Vec<u8>>=sqlx::query_scalar("UPDATE shadow_v2.tx_sync_requests SET attempted_at=clock_timestamp() WHERE txid=(SELECT r.txid FROM shadow_v2.tx_sync_requests r WHERE expires_at>clock_timestamp() AND (attempted_at IS NULL OR attempted_at<clock_timestamp()-interval '2 seconds') AND NOT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.txid=r.txid) ORDER BY attempted_at NULLS FIRST,requested_at,txid LIMIT 1) RETURNING txid")
        .fetch_optional(pool).await?;
    let Some(txid) = candidate else {
        return Ok(false);
    };
    let txid = hex::encode(txid);
    let fetch = async {
        let mut source = ShadowSource::connect(endpoint, network).await?;
        source.direct_transaction(rest, &txid, confirmations).await
    };
    let (body, anchor) = match tokio::time::timeout(Duration::from_secs(8), fetch).await {
        Ok(Ok(body)) => body,
        other => {
            tracing::info!(%txid,result=?other,"direct sync pending; historical scanner continues");
            return Ok(false);
        }
    };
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
    apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await?;
    Ok(true)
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
    if !conflict {
        return Ok(());
    }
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
