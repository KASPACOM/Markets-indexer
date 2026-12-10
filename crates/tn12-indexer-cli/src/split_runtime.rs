//! Opt-in format-2 canonical worker. Serving is a separate consumer.
use super::*;
use tn12_indexer_crawl::shadow_pipeline::PreparedWindows;

pub async fn run(
    url: &str,
    pool: &PgPool,
    network: &str,
    endpoint: &str,
    confirmations: u64,
    ceiling: usize,
    once: bool,
) -> Result<()> {
    let owner = format!(
        "split-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let writer =
        PgPersister::for_wrpc(pool.clone(), network.to_owned())?.with_bounded_writer_lock_wait();
    let mut source: Option<PreparedWindows> = None;
    let mut backoff = 100;
    let mut sync_poll = std::time::Instant::now();
    loop {
        let outcome = tokio::select! {
            result = cycle(pool, &writer, &owner, network, endpoint, confirmations, ceiling, &mut source) => result,
            _ = tokio::signal::ctrl_c() => break,
        };
        match outcome {
            Ok(completed) => {
                backoff = 100;
                if sync_poll.elapsed() >= Duration::from_secs(5) {
                    sync_poll = std::time::Instant::now();
                    if let Err(error) = shadow::pending_tx_sync(pool).await {
                        tracing::warn!(error=%error,"sync hint cleanup failed; canonical ingestion continues");
                    }
                }
                if once && completed {
                    return Ok(());
                }
            }
            Err(error) => {
                source = None; // abort preparation and release every reserved slot
                if once {
                    return Err(error);
                }
                tracing::error!(error=%format!("{error:#}"), "split cycle stopped; durable cursor retained");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(backoff)) => {},
                    _ = tokio::signal::ctrl_c() => break,
                }
                backoff = (backoff * 2).min(30_000);
            }
        }
    }
    let _ = url; // No per-plan pools: all mutation authority comes from fence().
    Ok(())
}

async fn cycle(
    pool: &PgPool,
    writer: &PgPersister,
    owner: &str,
    network: &str,
    endpoint: &str,
    confirmations: u64,
    ceiling: usize,
    source: &mut Option<PreparedWindows>,
) -> Result<bool> {
    let (active, hash, score): (Option<i64>, Vec<u8>, i64) = sqlx::query_as(
        "SELECT active_plan,checkpoint_hash,checkpoint_score FROM shadow_v2.control",
    )
    .fetch_one(pool)
    .await?;
    let prepared = if active.is_none() {
        let worker = source.get_or_insert_with(|| {
            PreparedWindows::spawn(
                endpoint.into(),
                ChainAnchor {
                    network: network.into(),
                    block_hash: hex::encode(&hash),
                    blue_score: score as u64,
                },
                confirmations,
                ceiling,
                pool.clone(),
            )
        });
        match tokio::time::timeout(Duration::from_millis(100), worker.next()).await {
            Ok(window) => Some(window?),
            Err(_) => {
                let caught_up: bool = sqlx::query_scalar("SELECT b.timestamp_ms >= (extract(epoch FROM clock_timestamp())*1000)::bigint-5000 FROM shadow_v2.control c JOIN blocks b ON b.hash=c.checkpoint_hash")
                    .fetch_one(pool).await?;
                let idle = worker.is_idle();
                if caught_up && idle {
                    if let Some((epoch, plan)) =
                        super::split_repair::admit(pool, writer, owner).await?
                    {
                        *source = None;
                        apply(pool, writer, network, endpoint, epoch, plan).await?;
                        return Ok(true);
                    }
                }
                return Ok(idle);
            }
        }
    } else {
        *source = None;
        None
    };
    let mut tx = pool.begin().await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(owner)
        .fetch_one(&mut *tx)
        .await?;
    let unchanged: bool = sqlx::query_scalar(
        "SELECT active_plan IS NOT DISTINCT FROM $1 AND checkpoint_hash=$2 FROM shadow_v2.control",
    )
    .bind(active)
    .bind(&hash)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        unchanged,
        "checkpoint or active plan changed before ownership acquisition"
    );
    let plan = if let Some(plan) = active {
        plan
    } else {
        let window = prepared.as_ref().context("missing source window")?;
        ensure!(
            window.base.block_hash == hex::encode(&hash) && window.base.blue_score == score as u64,
            "prepared window no longer extends canonical checkpoint"
        );
        // A long DB outage cannot admit a stale speculative source observation.
        ensure!(
            window.prepared_at.elapsed() <= Duration::from_secs(30),
            "prepared source window expired"
        );
        sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$3,$4,$5,$6)")
            .bind(epoch)
            .bind(&hash)
            .bind(hex::decode(&window.plan.target.block_hash)?)
            .bind(i64::try_from(window.plan.target.blue_score)?)
            .bind(&window.plan.steps)
            .bind(window.source_epoch)
            .fetch_one(&mut *tx)
            .await?
    };
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp() WHERE active_plan=$1",
    )
    .bind(plan)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let started = std::time::Instant::now();
    apply(pool, writer, network, endpoint, epoch, plan).await?;
    tracing::info!(
        epoch,
        plan,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "canonical window completed"
    );
    // prepared's byte slot is released only after durable application.
    Ok(true)
}

pub async fn apply(
    pool: &PgPool,
    writer: &PgPersister,
    network: &str,
    endpoint: &str,
    epoch: i64,
    plan: i64,
) -> Result<()> {
    let (mut cursor, count): (i64, i64) =
        sqlx::query_as("SELECT cursor,step_count FROM shadow_v2.plans WHERE id=$1")
            .bind(plan)
            .fetch_one(pool)
            .await?;
    while cursor < count {
        let plain = writer.apply_shadow_plain_batch(epoch, plan, cursor).await?;
        if plain == 0 {
            writer.apply_shadow_step(epoch, plan, cursor).await?;
            cursor += 1;
        } else {
            cursor += plain;
        }
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT shadow_v2.fence($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await?;
    super::verify_current_plan(&mut tx, network, plan, Some(endpoint)).await?;
    let invalid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND (u.spent_block IS NOT NULL OR u.spent_by_txid IS NOT NULL OR NOT b.is_chain_block))")
        .fetch_one(&mut *tx).await?;
    ensure!(!invalid, "active UTXO invariants failed");
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await?;
    let revision: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,$3)")
        .bind(epoch)
        .bind(plan)
        .bind(revision)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}
