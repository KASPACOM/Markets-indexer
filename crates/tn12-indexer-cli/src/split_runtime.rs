//! Opt-in format-2 canonical worker. Serving is a separate consumer.
use super::*;

#[path = "history_turns.rs"]
mod history_turns;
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
                    if independent_history && history_turns::due(history_windows, idle) {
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
                if completed {
                    backoff = 100;
                }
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
        "SELECT active_plan,checkpoint_hash,checkpoint_score,revision FROM shadow_v2.control WHERE singleton",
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
    if prepared.as_ref().is_some_and(|window| window.is_expired()) {
        // A slow prior commit can age speculative work. Refresh from the durable
        // checkpoint without acquiring ownership or backing off ingestion.
        *source = None;
        tracing::info!("refreshing expired queued source window");
        return Ok(false);
    }
    let mut reconciled = false;
    if let Some(window) = prepared.as_mut() {
        let before = window.plan.steps.as_array().map(Vec::len);
        super::direct_sync::reconcile_prepared(pool, &mut window.plan).await?;
        reconciled = before != window.plan.steps.as_array().map(Vec::len);
    }
    let Some((mut tx, epoch)) = acquire_fresh_observed(
        pool, owner, active, &hash, revision,
        || prepared.as_ref().is_some_and(|window| window.is_expired()),
    ).await? else {
        *source = None;
        tracing::info!("refreshing source window expired during admission");
        return Ok(false);
    };
    let plan = if let Some(plan) = active {
        plan
    } else {
        let window = prepared.as_ref().context("missing source window")?;
        ensure!(
            window.base.block_hash == hex::encode(&hash) && window.base.blue_score == score as u64,
            "prepared window no longer extends canonical checkpoint"
        );
        super::staged_steps::begin(
            &mut tx,
            epoch,
            &hash,
            &window.plan,
            if reconciled {
                None
            } else {
                Some(window.source_epoch)
            },
            true,
        )
        .await?
    };
    sqlx::query(
        "UPDATE shadow_v2.control SET source_checked_at=clock_timestamp() WHERE singleton AND active_plan=$1",
    )
    .bind(plan)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    if let Some(window)=prepared.as_mut() {window.release_committed_spool();}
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

/// Refresh stale speculation without treating queue/lock delay as a failed plan.
/// The second check prevents a long lock wait from admitting old evidence.
async fn acquire_fresh_observed<'a>(
    pool: &'a PgPool, owner: &str, active: Option<i64>, hash: &[u8], revision: i64,
    mut expired: impl FnMut() -> bool,
) -> Result<Option<(sqlx::Transaction<'a, sqlx::Postgres>, i64)>> {
    if expired() {
        return Ok(None);
    }
    let (tx, epoch) = acquire_observed(pool, owner, active, hash, revision).await?;
    if expired() {
        tx.rollback().await?;
        return Ok(None);
    }
    Ok(Some((tx, epoch)))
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
        "SELECT active_plan IS NOT DISTINCT FROM $1 AND checkpoint_hash=$2 AND revision=$3 FROM shadow_v2.control WHERE singleton",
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
    let (mut cursor, count): (i64, i64) =
        sqlx::query_as("SELECT cursor,step_count FROM shadow_v2.plans WHERE id=$1")
            .bind(plan)
            .fetch_one(pool)
            .await?;
    let application_started = std::time::Instant::now();
    let mut plain_steps = 0i64;
    let mut scalar_steps = 0i64;
    let chunk_policy = tn12_indexer_db::persist::ShadowChunkPolicy::configured()?;
    while cursor < count {
        if let Some(policy) = chunk_policy {
            let chunk = writer.apply_shadow_chunk(epoch, plan, cursor, policy).await?;
            ensure!(chunk.steps() > 0, "canonical cursor changed during chunk application");
            cursor += chunk.steps();
            plain_steps += chunk.plain_steps;
            scalar_steps += chunk.scalar_steps;
            continue;
        }
        let plain = writer.apply_shadow_plain_batch(epoch, plan, cursor).await?;
        if plain == 0 {
            writer.apply_shadow_step(epoch, plan, cursor).await?;
            cursor += 1;
            scalar_steps += 1;
        } else {
            cursor += plain;
            plain_steps += plain;
        }
    }
    let application_ms = application_started.elapsed().as_millis() as u64;
    let verification_started = std::time::Instant::now();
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
    let invalid: bool = sqlx::query_scalar(include_str!("../../tn12-indexer-db/src/queries/active_utxo_invariants.sql"))
        .fetch_one(&mut *tx).await?;
    ensure!(!invalid, "active UTXO invariants failed");
    sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await?;
    let revision: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control WHERE singleton")
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,$3)")
        .bind(epoch)
        .bind(plan)
        .bind(revision)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    tracing::info!(plan, plain_steps, scalar_steps, application_ms,
        verification_ms = verification_started.elapsed().as_millis() as u64,
        "canonical database phases completed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn expired_admission_rolls_back_ownership_and_fresh_retry_succeeds(pool: PgPool) {
        sqlx::raw_sql(shadow::MIGRATION).execute(&pool).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=10")
            .bind(vec![0u8;32]).execute(&pool).await.unwrap();
        let before: (i64, Option<String>, Option<i64>, i64) = sqlx::query_as(
            "SELECT epoch,owner_id,active_plan,revision FROM shadow_v2.control")
            .fetch_one(&pool).await.unwrap();
        // First case expired in the queue; second expires while obtaining the fence.
        for expiry_checks in [[true, true], [false, true]] {
            let mut checks = expiry_checks.into_iter();
            let admitted = acquire_fresh_observed(&pool, "test", None, &[0;32], before.3,
                || checks.next().expect("only pre/post acquisition checks")).await.unwrap();
            assert!(admitted.is_none());
            let after: (i64, Option<String>, Option<i64>, i64) = sqlx::query_as(
                "SELECT epoch,owner_id,active_plan,revision FROM shadow_v2.control")
                .fetch_one(&pool).await.unwrap();
            assert_eq!(before, after, "expiry must not leave ownership or effects behind");
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.plans")
                .fetch_one(&pool).await.unwrap();
            assert_eq!(count, 0);
        }
        let (tx, epoch) = acquire_fresh_observed(&pool, "fresh", None, &[0;32], before.3,
            || false).await.unwrap().expect("fresh evidence can retry immediately");
        assert_eq!(epoch, before.0 + 1);
        tx.rollback().await.unwrap();
        assert!(acquire_fresh_observed(&pool, "wrong-revision", None, &[0;32], before.3+1,
            || false).await.is_err(), "fresh age does not bypass revision fencing");
    }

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
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control WHERE singleton")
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
