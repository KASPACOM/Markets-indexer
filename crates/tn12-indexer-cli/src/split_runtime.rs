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
    sync_rest_url: Option<String>,
    direct_parent_archive: Option<std::path::PathBuf>,
) -> Result<()> {
    let owner = format!(
        "split-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let writer =
        PgPersister::for_wrpc(pool.clone(), network.to_owned())?.with_bounded_writer_lock_wait();
    let rest = sync_rest_url
        .map(tn12_indexer_crawl::RestClient::new)
        .transpose()?;
    if rest.is_some() {
        let installed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='shadow_v2' AND table_name='control' AND column_name='direct_verified_at')").fetch_one(pool).await?;
        ensure!(
            installed,
            "run migrate-split-direct-sync before enabling direct sync"
        );
    }
    let direct_enabled = rest.is_some();
    let mut direct = rest.map(|rest| {
        super::direct_sync::PreparedDirect::spawn(
            pool.clone(),
            rest,
            network.into(),
            endpoint.into(),
            confirmations,
            direct_parent_archive,
        )
    });
    let independent_history = super::independent_history::installed(pool).await?;
    let mut history_windows = 0usize;
    let mut history_admission = super::independent_history::Admission::default();
    let mut direct_turn = true;
    let mut source: Option<PreparedWindows> = None;
    let mut backoff = 100;
    let mut sync_poll = std::time::Instant::now();
    loop {
        let outcome = tokio::select! {
            result = async {
                let observed_epoch: i64 = sqlx::query_scalar("SELECT reorg_epoch FROM shadow_v2.serving").fetch_one(pool).await?;
                if super::direct_sync::tick(url, pool, &owner, network, endpoint, confirmations, direct.as_mut(), direct_turn).await? {
                    let current_epoch: i64 = sqlx::query_scalar("SELECT reorg_epoch FROM shadow_v2.serving").fetch_one(pool).await?;
                    if current_epoch != observed_epoch {
                        source = None;
                    }
                    direct_turn = false;
                    return Ok(true);
                }
                if independent_history {
                    if let Err(error) = super::independent_history::pressure(pool).await {
                        tracing::warn!(error=%error,"history pressure observation failed; per-job admission checks remain active");
                    }
                }
                let result = cycle(pool, &writer, &owner, network, endpoint, confirmations, ceiling, &mut source, direct_enabled, independent_history).await;
                // A 100ms preparation timeout is not a historical turn. Preserve
                // both its reserved window and its turn until completion/idle.
                if matches!(result, Ok(true)) {
                    direct_turn = true;
                    history_windows = history_windows.saturating_add(1);
                    let idle = source.as_ref().is_some_and(|s|s.is_idle());
                    if independent_history && (history_windows>=10 || idle) {
                        match super::independent_history::apply_one(pool,&writer,&owner,network,endpoint,&mut history_admission).await {
                            Ok(true) => { source=None; history_windows=0; },
                            Ok(false) => {},
                            Err(error) => tracing::warn!(error=%error,"history job failed; live source preparation retained"),
                        }
                    }
                }
                result
            } => result,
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
    direct_enabled: bool,
    independent_history: bool,
) -> Result<bool> {
    let (active, hash, score, revision): (Option<i64>, Vec<u8>, i64, i64) = sqlx::query_as(
        "SELECT active_plan,checkpoint_hash,checkpoint_score,revision FROM shadow_v2.control",
    )
    .fetch_one(pool)
    .await?;
    let mut prepared = if active.is_none() {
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
                if caught_up && idle && !independent_history {
                    if let Some((epoch, plan)) =
                        super::split_repair::admit(pool, writer, owner).await?
                    {
                        *source = None;
                        apply_with_mode(
                            pool,
                            writer,
                            network,
                            endpoint,
                            epoch,
                            plan,
                            Some(direct_enabled),
                        )
                        .await?;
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
    let mut reconciled = false;
    if let Some(window) = prepared.as_mut() {
        let before = window.plan.steps.as_array().map(Vec::len);
        super::direct_sync::reconcile_prepared(pool, &mut window.plan).await?;
        reconciled = before != window.plan.steps.as_array().map(Vec::len);
    }
    let (mut tx, epoch) = acquire_observed(pool, owner, active, &hash, revision).await?;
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
            .bind(if reconciled {
                None
            } else {
                Some(window.source_epoch)
            })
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
    apply_with_mode(
        pool,
        writer,
        network,
        endpoint,
        epoch,
        plan,
        Some(direct_enabled),
    )
    .await?;
    tracing::info!(
        epoch,
        plan,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "canonical window completed"
    );
    // prepared's byte slot is released only after durable application.
    Ok(true)
}

/// Compare the observed revision too: direct completions intentionally retain
/// the same historical checkpoint and cannot be detected by hash alone.
async fn acquire_observed<'a>(
    pool: &'a PgPool,
    owner: &str,
    active: Option<i64>,
    hash: &[u8],
    revision: i64,
) -> Result<(sqlx::Transaction<'a, sqlx::Postgres>, i64)> {
    let mut tx = pool.begin().await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(owner)
        .fetch_one(&mut *tx)
        .await?;
    let unchanged: bool = sqlx::query_scalar(
        "SELECT active_plan IS NOT DISTINCT FROM $1 AND checkpoint_hash=$2 AND revision=$3 FROM shadow_v2.control",
    )
    .bind(active)
    .bind(hash)
    .bind(revision)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        unchanged,
        "checkpoint or active plan changed before ownership acquisition"
    );
    Ok((tx, epoch))
}

pub async fn apply(
    pool: &PgPool,
    writer: &PgPersister,
    network: &str,
    endpoint: &str,
    epoch: i64,
    plan: i64,
) -> Result<()> {
    apply_with_mode(pool, writer, network, endpoint, epoch, plan, None).await
}

pub(super) async fn apply_with_mode(
    pool: &PgPool,
    writer: &PgPersister,
    network: &str,
    endpoint: &str,
    epoch: i64,
    plan: i64,
    direct_enabled: Option<bool>,
) -> Result<()> {
    // Opt in independently of source-window size; 1 retains scalar commits.
    let scalar_batch_steps: usize = std::env::var("SHADOW_SCALAR_BATCH_STEPS")
        .unwrap_or_else(|_| "1".into()).parse().context("invalid SHADOW_SCALAR_BATCH_STEPS")?;
    ensure!((1..=4).contains(&scalar_batch_steps), "SHADOW_SCALAR_BATCH_STEPS must be 1..4");
    let (mut cursor, count): (i64, i64) =
        sqlx::query_as("SELECT cursor,step_count FROM shadow_v2.plans WHERE id=$1")
            .bind(plan)
            .fetch_one(pool)
            .await?;
    while cursor < count {
        let plain = writer.apply_shadow_plain_batch(epoch, plan, cursor).await?;
        if plain == 0 {
            let applied = if scalar_batch_steps == 1 {
                i64::from(writer.apply_shadow_step(epoch, plan, cursor).await?)
            } else {
                match writer.apply_shadow_step_batch(epoch, plan, cursor, scalar_batch_steps).await {
                    Ok(applied) => applied,
                    Err(error) => {
                        tracing::warn!(plan,cursor,error=%error,"group rolled back; retrying scalar step");
                        i64::from(writer.apply_shadow_step(epoch, plan, cursor).await?)
                    }
                }
            };
            ensure!(applied > 0, "canonical cursor changed during application");
            cursor += applied;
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
    super::direct_sync::verify_for_publication(&mut tx, network, Some(endpoint), plan).await?;
    shadow::retire_direct_sync(&mut tx, plan).await?;
    if let Some(enabled) = direct_enabled {
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await?;
        if installed {
            sqlx::query("UPDATE shadow_v2.control SET direct_sync_enabled=$1")
                .bind(enabled)
                .execute(&mut *tx)
                .await?;
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn concurrent_same_checkpoint_completion_rejects_stale_prepared_admission(pool: PgPool) {
        sqlx::raw_sql(shadow::MIGRATION)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001'); UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=10,source_validated=true,seed_manifest='{\"decoder_revision\":\"fixture\"}'; CREATE TABLE fixture(id int PRIMARY KEY)").execute(&pool).await.unwrap();
        sqlx::query("SELECT shadow_v2.install_guards()")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(include_str!(
            "../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let observed: (Option<i64>, Vec<u8>, i64) =
            sqlx::query_as("SELECT active_plan,checkpoint_hash,revision FROM shadow_v2.control")
                .fetch_one(&pool)
                .await
                .unwrap();
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('direct')")
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,10,'[{\"kind\":\"anchor\",\"evidence\":{}}]')").bind(epoch).bind(&observed.1).fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO fixture VALUES(1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT shadow_v2.finish_step($1,$2,0)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
            .bind(epoch)
            .bind(plan)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))",
        )
        .bind(epoch)
        .bind(plan)
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            acquire_observed(&pool, "history", observed.0, &observed.1, observed.2)
                .await
                .is_err(),
            "same-checkpoint direct effects must invalidate the older prepared plan"
        );
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(revision > observed.2);
        assert!(
            acquire_observed(&pool, "history", None, &observed.1, revision)
                .await
                .is_ok(),
            "fresh preparation can still acquire history ownership"
        );
    }
}
