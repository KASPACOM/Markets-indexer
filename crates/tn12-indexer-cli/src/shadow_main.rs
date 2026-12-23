//! Isolated V2 runtime. No source URL or database defaults can target V1.
mod split_runtime;
mod staged_steps;
mod archive_stream;
mod direct_sync;
mod split_repair;
mod independent_history;
mod history_parents;
use anyhow::{ensure, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tn12_indexer_crawl::{
    durable_inbox::ChainAnchor,
    shadow_source::{ShadowBatchHint, ShadowSource},
};
use tn12_indexer_db::{
    persist::current_import::{decode_outputs, validate_available_families, CurrentImport},
    repo, shadow, PgPersister,
};

#[derive(Parser)]
struct Cli {
    #[arg(long, env = "SHADOW_DATABASE_URL", hide_env_values = true)]
    database_url: String,
    #[arg(long, env = "SHADOW_INSTANCE_ID")]
    instance_id: String,
    #[arg(long, default_value = "testnet-10")]
    network: String,
    /// Optional bounded immutable plain-funding parent archive for direct sync.
    #[arg(long, global = true, env = "SHADOW_DIRECT_PARENT_ARCHIVE")]
    direct_parent_archive: Option<std::path::PathBuf>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Add independent history coordination. Leaves admission disabled.
    MigrateHistory,
    /// Inspect historical jobs without changing coverage or canonical state.
    HistoryStatus,
    /// Retry a reviewed historical job through normal evidence validation.
    HistoryRetry { #[arg(long)] job: i64 },
    /// Prepare retained-evidence repairs independently of canonical ingestion.
    PrepareRepairs {
        #[arg(long)]
        once: bool,
    },
    /// Project an inactive serving bank; refuses canonical databases.
    ProjectServing,
    /// Install direct-sync coordination on an idle format-1 database.
    MigrateDirectSync,
    /// Add bounded direct coordination to an idle format-2 canonical database.
    MigrateSplitDirectSync,
    /// Explicit offline format migration. Requires an idle, verified dataset.
    MigrateSplit,
    /// Upgrade format-1 or format-2 canonical admission for bounded disk preparation.
    MigratePagedPreparation,
    /// Format-2 canonical ingestion; serving is advanced by a separate worker.
    RunSplit {
        #[arg(long, env = "SHADOW_SYNC_REST_URL")]
        sync_rest_url: Option<String>,
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long, default_value_t = 10)]
        confirmations: u64,
        #[arg(long, default_value_t = 16)]
        batch_blocks: usize,
        #[arg(long)]
        once: bool,
    },
    /// Provision an EMPTY database. Seed import and activation are separate.
    Init,
    /// Create an EMPTY TN10 DEV dataset observing only new data after the anchor.
    FreshDev {
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long)]
        anchor_hash: String,
        /// Acknowledge that old token state/history is absent and must be recreated.
        #[arg(long)]
        accept_incomplete_existing_state: bool,
    },
    /// Report durable progress. Never changes readiness or owns recovery.
    Status,
    /// Replay one checksum-verified archive plan without contacting a node.
    Replay {
        #[arg(long)]
        plan: std::path::PathBuf,
    },
    /// Preview or import node-verified pre-seed current outputs on TN10.
    ImportCurrent {
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        /// BLAKE2b-256 of the exact manifest file; required for --apply.
        #[arg(long)]
        expected_digest: Option<String>,
        /// Apply the verified plan. Without this flag, no database changes occur.
        #[arg(long)]
        apply: bool,
    },
    /// Repair one retained transaction using canonical plain funding evidence.
    /// Drain and stop the regular writer first. Old covenant state is not imported.
    RepairFunding {
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long)]
        txid: String,
    },
    /// Follow the node's accepted chain using bounded pull requests.
    Run {
        /// REST locator for direct TX sync; bodies and acceptance come from wRPC.
        #[arg(long, env = "SHADOW_SYNC_REST_URL")]
        sync_rest_url: Option<String>,
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long, default_value_t = 10)]
        confirmations: u64,
        #[arg(long, default_value_t = 1000)]
        poll_ms: u64,
        #[arg(long, default_value_t = 8)]
        batch_blocks: usize,
        #[arg(long)]
        once: bool,
        /// Scan up to this many pending identities between live cycles (0 disables).
        #[arg(long, default_value_t = 0)]
        repair_candidates: usize,
    },
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    if matches!(cli.command, Command::Init) {
        return shadow::initialize(&cli.database_url, &cli.network, &cli.instance_id).await;
    }
    if let Command::FreshDev {
        wrpc_url,
        anchor_hash,
        accept_incomplete_existing_state,
    } = &cli.command
    {
        ensure!(
            *accept_incomplete_existing_state,
            "fresh-dev requires --accept-incomplete-existing-state; recreate old DEV tokens"
        );
        ensure!(cli.network == "testnet-10", "fresh DEV requires TN10");
        let decoder = option_env!("SHADOW_DECODER_REVISION")
            .context("fresh DEV requires a compiled decoder identity")?;
        let mut source = ShadowSource::connect(wrpc_url, &cli.network).await?;
        let (anchor, time) = source.fresh_dev_anchor(anchor_hash).await?;
        shadow::initialize_fresh_dev(
            &cli.database_url,
            &cli.network,
            &cli.instance_id,
            &hex::decode(anchor.block_hash)?,
            i64::try_from(anchor.blue_score)?,
            i64::try_from(time)?,
            decoder,
        )
        .await?;
        println!(
            "Fresh DEV scope recorded; old state is absent. Run live admission before serving."
        );
        return Ok(());
    }
    let pool = PgPoolOptions::new()
        .max_connections(if matches!(cli.command, Command::PrepareRepairs { .. }) { 2 } else { 4 })
        .acquire_timeout(Duration::from_secs(5))
        .connect(&cli.database_url)
        .await?;
    if matches!(cli.command, Command::ProjectServing) {
        shadow::verify_serving(&pool, &cli.network, &cli.instance_id).await?;
        let epoch: i64 = std::env::var("SERVING_BUILD_EPOCH").context("project-serving requires builder epoch")?.parse()?;
        let building: bool = sqlx::query_scalar("SELECT building AND capture_projection AND build_epoch=$1 FROM serving_v2.bank")
            .bind(epoch).fetch_one(&pool).await?;
        ensure!(building, "serving bank is not owned by this projection build");
        let projector = PgPoolOptions::new().max_connections(2)
            .after_connect(move |conn,_| Box::pin(async move {
                sqlx::query("SELECT set_config('serving_v2.epoch',$1,false)")
                    .bind(epoch.to_string()).execute(conn).await?;
                Ok(())
            })).connect(&cli.database_url).await?;
        project(&projector).await?;
        projector.close().await;
        return Ok(());
    }
    if matches!(cli.command, Command::Status | Command::HistoryStatus | Command::MigratePagedPreparation) {
        let format: i32 = sqlx::query_scalar("SELECT format_version FROM shadow_v2.identity").fetch_one(&pool).await?;
        ensure!(matches!(format,1|2), "status requires canonical format 1 or 2");
        shadow::verify_format(&pool,&cli.network,&cli.instance_id,format).await?;
    } else if matches!(cli.command, Command::RunSplit { .. } | Command::PrepareRepairs { .. } | Command::MigrateSplitDirectSync | Command::MigrateHistory | Command::HistoryRetry { .. }) {
        shadow::verify_format(&pool, &cli.network, &cli.instance_id, 2).await?;
    } else {
        shadow::verify(&pool, &cli.network, &cli.instance_id).await?;
    }
    if !matches!(cli.command, Command::Status | Command::HistoryStatus) {
        let revision = option_env!("SHADOW_DECODER_REVISION")
            .context("live/replay requires a binary built with SHADOW_DECODER_REVISION")?;
        shadow::verify_decoder(&pool, revision).await?;
    }
    match cli.command {
        Command::MigrateHistory => {
            let canonical_owner: bool = sqlx::query_scalar("SELECT pg_get_userbyid(relowner)=current_user FROM pg_class WHERE oid='shadow_v2.control'::regclass")
                .fetch_one(&pool).await?;
            ensure!(canonical_owner,"history migration requires the canonical table owner");
            sqlx::query("CREATE INDEX CONCURRENTLY IF NOT EXISTS history_pending_inputs ON public.indexer_deferred_decodes USING gin ((lower((raw_transaction->'inputs')::text)::jsonb) jsonb_path_ops) WHERE status='pending'").execute(&pool).await?;
            let valid: bool=sqlx::query_scalar("SELECT indisvalid FROM pg_index WHERE indexrelid='public.history_pending_inputs'::regclass").fetch_one(&pool).await?;
            ensure!(valid,"history dependency index is invalid; inspect failed concurrent build before rollout");
            // The fixed migration contains only three independent index DDL statements.
            // Build each outside a transaction so canonical writes can continue.
            for statement in include_str!("../../tn12-indexer-db/shadow-migrations/022_active_utxo_invariant_indexes.sql")
                .split(';').map(str::trim).filter(|s| !s.is_empty())
            {
                let concurrent = statement.replacen("CREATE INDEX IF NOT EXISTS", "CREATE INDEX CONCURRENTLY IF NOT EXISTS", 1);
                // Only compile-time checked-in DDL is transformed; no runtime input.
                sqlx::query(sqlx::AssertSqlSafe(concurrent.as_str())).execute(&pool).await?;
            }
            let invariant_indexes_valid: bool = sqlx::query_scalar("SELECT count(*)=3 AND coalesce(bool_and(i.indisvalid AND i.indisready),false) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE c.relnamespace='public'::regnamespace AND c.relname IN ('covenant_utxos_inconsistent_active_spend_idx','blocks_noncanonical_hash_idx','covenant_utxos_active_created_block_idx')")
                .fetch_one(&pool).await?;
            ensure!(invariant_indexes_valid,"active UTXO invariant index is invalid; inspect concurrent build before rollout");
            let mut tx=pool.begin().await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/012_independent_history.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/014_history_ready_claim.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/016_history_evidence_backoff.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/018_history_parent_evidence.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/019_history_active_capacity.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/020_history_ready_frontier.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/021_history_scoped_probe.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/023_coalesced_fence_heartbeat.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/026_keyed_canonical_control.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/027_history_retention_policy.sql")).execute(&mut *tx).await?;
            sqlx::query("SELECT shadow_v2.history_set_decoder($1)")
                .bind(shadow::repair_decoder_revision()).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        Command::HistoryStatus => {
            let value: Value=sqlx::query_scalar("SELECT shadow_v2.history_status()").fetch_one(&pool).await?;
            println!("{}",serde_json::to_string_pretty(&value)?);
        }
        Command::HistoryRetry { job } => {
            let changed: bool=sqlx::query_scalar("SELECT shadow_v2.history_retry($1)").bind(job).fetch_one(&pool).await?;
            ensure!(changed,"job is not reviewable/retryable or already has a commit receipt");
        }
        Command::MigrateDirectSync => {
            shadow::verify(&pool,&cli.network,&cli.instance_id).await?;
            let mut tx=pool.begin().await?;
            let idle:bool=sqlx::query_scalar("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control FOR UPDATE").fetch_one(&mut *tx).await?;
            ensure!(idle,"direct-sync migration requires an idle writer");
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/003_tx_sync.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/004_direct_sync.sql")).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        Command::MigrateSplitDirectSync => {
            let mut tx = pool.begin().await?;
            let idle: bool = sqlx::query_scalar("SELECT active_plan IS NULL AND owner_id IS NULL FROM shadow_v2.control FOR UPDATE").fetch_one(&mut *tx).await?;
            ensure!(idle, "split direct migration requires an idle writer");
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/003_tx_sync.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/004_direct_sync.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/008_split_direct.sql")).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        Command::PrepareRepairs { once } => {
            if independent_history::installed(&pool).await? {
                independent_history::prepare(&pool,&cli.network,once).await?;
            } else { split_repair::prepare(&pool,&cli.network,once).await?; }
        },
        Command::MigratePagedPreparation => {
            let mut tx=pool.begin().await?;
            sqlx::query("SET LOCAL lock_timeout='5s'").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout='5min'").execute(&mut *tx).await?;
            let owner:bool=sqlx::query_scalar("SELECT pg_get_userbyid(relowner)=current_user FROM pg_class WHERE oid='shadow_v2.control'::regclass").fetch_one(&mut *tx).await?;
            ensure!(owner,"paged preparation migration requires canonical owner");
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/017_paged_preparation.sql")).execute(&mut *tx).await?;
            tx.commit().await?;
            let mut validation=pool.begin().await?;
            sqlx::query("SET LOCAL lock_timeout='5s'").execute(&mut *validation).await?;
            sqlx::query("SET LOCAL statement_timeout='5min'").execute(&mut *validation).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/017_paged_preparation_validate.sql")).execute(&mut *validation).await?;
            validation.commit().await?;
        }
        Command::MigrateSplit => {
            let mut tx = pool.begin().await?;
            sqlx::query("SELECT 1 FROM shadow_v2.control FOR UPDATE").execute(&mut *tx).await?;
            let installed:bool=sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL").fetch_one(&mut *tx).await?;
            if installed {
                let outstanding:i64=sqlx::query_scalar("SELECT count(*) FROM shadow_v2.direct_sync").fetch_one(&mut *tx).await?;
                ensure!(outstanding==0,"historical catch-up must absorb direct transactions before format-2 migration");
            }
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/003_tx_sync.sql"))
                .execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"))
                .execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/017_paged_preparation.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/026_keyed_canonical_control.sql")).execute(&mut *tx).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/027_history_retention_policy.sql")).execute(&mut *tx).await?;
            tx.commit().await?;
            let mut validation=pool.begin().await?;
            sqlx::query("SET LOCAL lock_timeout='5s'").execute(&mut *validation).await?;
            sqlx::query("SET LOCAL statement_timeout='5min'").execute(&mut *validation).await?;
            sqlx::raw_sql(include_str!("../../tn12-indexer-db/shadow-migrations/017_paged_preparation_validate.sql")).execute(&mut *validation).await?;
            validation.commit().await?;
        }
        Command::RunSplit { sync_rest_url, wrpc_url, confirmations, batch_blocks, once } => {
            ensure!((1..=16).contains(&batch_blocks), "batch-blocks must be 1..16");
            split_runtime::run(&cli.database_url,&pool,&cli.network,&wrpc_url,confirmations,batch_blocks,once,sync_rest_url,cli.direct_parent_archive.clone()).await?;
        }
        Command::Status => {
            let value:Value=sqlx::query_scalar("SELECT to_jsonb(c)||jsonb_build_object('pending_steps',COALESCE(p.step_count-p.cursor,0),'plan_status',p.status) FROM shadow_v2.control c LEFT JOIN shadow_v2.plans p ON p.id=c.active_plan")
                .fetch_one(&pool).await?;
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        Command::Replay { plan } => {
            let activated: bool =
                sqlx::query_scalar("SELECT source_validated FROM shadow_v2.control")
                    .fetch_one(&pool)
                    .await?;
            ensure!(
                activated,
                "replay requires a seed activated by live source validation"
            );
            let (archive, prepared_archive, archive_digest)=archive_stream::load(&plan)?;
            let revision = option_env!("SHADOW_DECODER_REVISION")
                .context("replay requires a binary built with SHADOW_DECODER_REVISION")?;
            ensure!(
                archive["format"] == "tn10-shadow-plan/1"
                    && archive["network"] == cli.network
                    && archive["instance_id"] == cli.instance_id
                    && archive["decoder_revision"] == revision,
                "archive format, network or decoder mismatch"
            );
            let already_complete:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.plans WHERE archive_digest=$1 AND status='completed')")
                .bind(&archive_digest).fetch_one(&pool).await?;
            if already_complete {
                return Ok(());
            }
            let base = hex::decode(
                archive["base_hash"]
                    .as_str()
                    .context("missing archive base")?,
            )?;
            let target = hex::decode(
                archive["target_hash"]
                    .as_str()
                    .context("missing archive target")?,
            )?;
            let score = archive["target_score"]
                .as_i64()
                .context("missing archive target score")?;
            let mut tx = pool.begin().await?;
            let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
                .bind(format!("archive-{}", std::process::id()))
                .fetch_one(&mut *tx)
                .await?;
            let existing: Option<i64> =
                sqlx::query_scalar("SELECT active_plan FROM shadow_v2.control")
                    .fetch_one(&mut *tx)
                    .await?;
            let plan = if let Some(plan) = existing {
                let matches:bool=sqlx::query_scalar("SELECT base_hash=$2 AND target_hash=$3 AND target_score=$4 AND step_count=$5 AND (archive_digest IS NULL OR archive_digest=$6) FROM shadow_v2.plans WHERE id=$1")
                    .bind(plan).bind(&base).bind(&target).bind(score).bind(i64::try_from(prepared_archive.step_count())?).bind(&archive_digest).fetch_one(&mut *tx).await?;
                ensure!(matches,"active recovery differs from archive plan");
                let mut ordinal=0i64;
                for page in prepared_archive.spooled.as_ref().context("missing archive staging")?.pages() {
                    let page=page?;let expected=page.as_array().context("missing archive page")?;
                    ensure!(staged_steps::matches_page(&mut tx,plan,ordinal,&page).await?,"active recovery differs from archive steps");
                    ordinal+=i64::try_from(expected.len())?;
                }
                plan
            } else {
                staged_steps::begin(&mut tx,epoch,&base,&prepared_archive,None,false).await?
            };
            sqlx::query("UPDATE shadow_v2.plans SET archive_digest=$2 WHERE id=$1 AND (archive_digest IS NULL OR archive_digest=$2)")
                .bind(plan).bind(archive_digest).execute(&mut *tx).await?;
            staged_steps::renew_lease(&mut tx,epoch,plan).await?;
            tx.commit().await?;
            apply_plan(&cli.database_url, &pool, &cli.network, epoch, plan, None).await?;
        }
        Command::ImportCurrent {
            manifest,
            wrpc_url,
            expected_digest,
            apply,
        } => {
            import_current(
                &cli.database_url,
                &pool,
                &cli.network,
                &cli.instance_id,
                &manifest,
                &wrpc_url,
                expected_digest.as_deref(),
                apply,
            )
            .await?;
        }
        Command::RepairFunding { wrpc_url, txid } => {
            repair_funding(&cli.database_url, &pool, &cli.network, &wrpc_url, &txid).await?;
        }
        Command::Run {
            sync_rest_url,
            wrpc_url,
            confirmations,
            poll_ms,
            batch_blocks,
            once,
            repair_candidates,
        } => {
            ensure!(repair_candidates <= 32, "repair-candidates must be 0..32");
            ensure!(
                (100..=60_000).contains(&poll_ms),
                "poll-ms must be 100..60000"
            );
            ensure!(
                (1..=16).contains(&batch_blocks),
                "batch-blocks must be 1..16"
            );
            let owner = format!(
                "{}-{}",
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
            );
            let mut batch_hint = ShadowBatchHint::new(batch_blocks)?;
            // Dedicated LISTEN connection: notifications only shorten idle sleep.
            // Durable queue polling survives lost notifications and restarts.
            let sync_rest=sync_rest_url.map(tn12_indexer_crawl::RestClient::new).transpose()?;
            if sync_rest.is_some(){
                let installed:bool=sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL").fetch_one(&pool).await?;
                ensure!(installed,"run migrate-direct-sync before enabling SHADOW_SYNC_REST_URL");
            }
            let mut direct_preparer=sync_rest.map(|rest|direct_sync::PreparedDirect::spawn(pool.clone(),rest,cli.network.clone(),wrpc_url.clone(),confirmations,cli.direct_parent_archive.clone()));
            let mut direct_turn=true;
            let mut sync_listener = sqlx::postgres::PgListener::connect(&cli.database_url).await?;
            sync_listener.listen("shadow_v2_tx_sync").await?;
            let mut delay = poll_ms;
            let mut repair_cursor = 0i64;
            let mut last_repair = std::time::Instant::now();
            loop {
                // Cancellation drops any in-flight SQL transaction; durable plans
                // remain unavailable until a new owner verifies and resumes them.
                let outcome = tokio::select! {
                    result=async {
                        if direct_sync::tick(&cli.database_url,&pool,&owner,&cli.network,&wrpc_url,confirmations,direct_preparer.as_mut(),direct_turn).await? { return Ok(()); }
                        cycle(&cli.database_url,&pool,&owner,&cli.network,&wrpc_url,confirmations,&mut batch_hint,direct_preparer.is_some()).await
                    }=>result,
                    _=tokio::signal::ctrl_c()=>break,
                };
                direct_turn = !direct_turn;
                let cycle_succeeded = outcome.is_ok();
                match outcome {
                    Ok(()) => {
                        delay = poll_ms;
                        if repair_candidates > 0
                            && !once
                            && last_repair.elapsed() >= Duration::from_secs(5)
                        {
                            last_repair = std::time::Instant::now();
                            let repaired = tokio::select! {
                                result=repair_pending_batch(&cli.database_url,&pool,&cli.network,&wrpc_url,repair_candidates,&mut repair_cursor)=>result,
                                _=tokio::signal::ctrl_c()=>break,
                            };
                            if let Err(error) = repaired {
                                tracing::error!(error=%format!("{error:#}"),"identity repair stopped; normal cycle will reconcile durable state");
                            }
                        }
                    }
                    Err(error) => {
                        if once {
                            return Err(error);
                        }
                        tracing::error!(error=%format!("{error:#}"),"shadow cycle stopped; durable cursor retained");
                        delay = (delay * 2).min(30_000);
                    }
                }
                if once {
                    break;
                }
                if cycle_succeeded {
                    let mut sleep_ms = delay;
                    match shadow::pending_tx_sync(&pool).await {
                        Ok(true) => sleep_ms = 100,
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(error=%error,"sync queue unavailable; continuing normal ingestion")
                        }
                    }
                    if wait_after_cycle(Duration::from_millis(sleep_ms), true, async {
                        sync_listener.recv().await.map(|_| ())
                    })
                    .await
                    {
                        break;
                    }
                } else {
                    // Requests cannot bypass source/integrity error backoff.
                    if wait_after_cycle(Duration::from_millis(delay), false, async {
                        sync_listener.recv().await.map(|_| ())
                    })
                    .await
                    {
                        break;
                    }
                }
            }
        }
        Command::Init | Command::FreshDev { .. } | Command::ProjectServing => unreachable!(),
    }
    pool.close().await;
    Ok(())
}

const CURRENT_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

fn parse_current_manifest(
    bytes: &[u8],
    network: &str,
    instance: &str,
    expected_digest: Option<&str>,
    apply: bool,
) -> Result<(CurrentImport, String)> {
    ensure!(
        bytes.len() <= CURRENT_MANIFEST_BYTES,
        "current manifest exceeds 4 MiB"
    );
    let digest = tn12_indexer_core::blake2b_256(bytes);
    ensure!(
        !apply || expected_digest.is_some(),
        "--apply requires --expected-digest"
    );
    if let Some(expected) = expected_digest {
        ensure!(
            hex::decode(expected)? == digest,
            "current manifest digest mismatch"
        );
    }
    let manifest: CurrentImport = serde_json::from_slice(bytes)?;
    validate_current_manifest(&manifest, network, instance)?;
    Ok((manifest, hex::encode(digest)))
}

fn validate_current_manifest(
    manifest: &CurrentImport,
    network: &str,
    instance: &str,
) -> Result<()> {
    ensure!(
        network == "testnet-10"
            && manifest.network == network
            && manifest.format == "tn10-current-import/1"
            && manifest.instance_id == instance,
        "current import format, TN10 network, or instance mismatch"
    );
    decode_outputs(&manifest.outputs)?;
    Ok(())
}

fn reject_current_replay(archive: &Value) -> Result<()> {
    let steps = archive["steps"]
        .as_array()
        .context("missing archive steps")?;
    ensure!(
        !steps.iter().any(|step| step["kind"] == "current"),
        "current-state import requires live node verification and cannot be replayed offline"
    );
    Ok(())
}

async fn import_current(
    url: &str,
    pool: &PgPool,
    network: &str,
    instance: &str,
    path: &std::path::Path,
    endpoint: &str,
    expected_digest: Option<&str>,
    apply: bool,
) -> Result<()> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(CURRENT_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    let (manifest, digest) =
        parse_current_manifest(&bytes, network, instance, expected_digest, apply)?;
    validate_available_families(&mut *pool.acquire().await?, &manifest.outputs).await?;
    let (floor_hash, floor_score, floor_time, checkpoint, checkpoint_score): (Vec<u8>, i64, i64, Vec<u8>, i64) =
        sqlx::query_as("SELECT history_start_hash,history_start_score,history_start_ms,checkpoint_hash,checkpoint_score FROM shadow_v2.control WHERE source_validated AND seed_manifest->>'format'='tn10-fresh-dev/1' AND active_plan IS NULL")
            .fetch_optional(pool).await?.context("current import requires admitted fresh DEV seed with no active plan")?;
    let mut source = ShadowSource::connect(endpoint, network).await?;
    let anchor = source
        .verify_current_outputs(
            &ChainAnchor {
                network: network.into(),
                block_hash: hex::encode(&floor_hash),
                blue_score: u64::try_from(floor_score)?,
            },
            &manifest.outputs,
        )
        .await?;
    ensure!(
        anchor["time"].as_i64() == Some(floor_time),
        "source seed floor time mismatch"
    );
    let (live_checkpoint, _) = source.fresh_dev_anchor(&hex::encode(&checkpoint)).await?;
    ensure!(
        live_checkpoint.blue_score == u64::try_from(checkpoint_score)?,
        "source checkpoint mismatch"
    );
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "mode": if apply { "apply" } else { "preview" }, "manifestDigest": digest,
            "status": "verified_preflight", "applied": false,
            "network": network, "instanceId": instance, "outputs": manifest.outputs.len(),
            "checkpointHash": hex::encode(&checkpoint), "checkpointScore": checkpoint_score,
            "historyComplete": false, "coverage": "supplied current outpoints only"
        }))?
    );
    if !apply {
        return Ok(());
    }
    let evidence = serde_json::json!({"manifest": manifest, "outputs": manifest.outputs,
        "anchor": anchor, "fileDigest": digest,
        "checkpoint": {"hash": hex::encode(&checkpoint), "score": checkpoint_score}});
    ensure!(
        serde_json::to_vec(&evidence)?.len() <= 8 * 1024 * 1024,
        "current import evidence exceeds 8 MiB"
    );
    let mut tx = pool.begin().await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(format!("current-import-{}", std::process::id()))
        .fetch_one(&mut *tx)
        .await?;
    let unchanged: bool = sqlx::query_scalar("SELECT active_plan IS NULL AND checkpoint_hash=$1 AND checkpoint_score=$2 AND history_start_hash=$3 AND history_start_score=$4 AND history_start_ms=$5 AND source_validated AND seed_manifest->>'format'='tn10-fresh-dev/1' FROM shadow_v2.control")
        .bind(&checkpoint).bind(checkpoint_score).bind(&floor_hash).bind(floor_score).bind(floor_time)
        .fetch_one(&mut *tx).await?;
    ensure!(
        unchanged,
        "current import checkpoint or seed changed during verification"
    );
    validate_available_families(&mut *tx, &manifest.outputs).await?;
    // Existing installations predate the current-step extension. This explicit
    // command upgrades only the step-kind constraint while holding coordination.
    sqlx::query("SET LOCAL lock_timeout='5s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("ALTER TABLE shadow_v2.steps DROP CONSTRAINT steps_kind_check")
        .execute(&mut *tx)
        .await?;
    sqlx::query("ALTER TABLE shadow_v2.steps ADD CONSTRAINT steps_kind_check CHECK (kind IN ('apply','remove','anchor','funding_repair','current'))")
        .execute(&mut *tx).await?;
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$2,$3,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(&checkpoint)
    .bind(checkpoint_score)
    .bind(serde_json::json!([{"kind":"current","evidence":evidence}]))
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await?;
    println!(
        "{}",
        serde_json::json!({"status":"published", "applied":true,
        "planId":plan, "manifestDigest":digest})
    );
    Ok(())
}

/// Called only while the caller holds shadow_v2.fence for this exact plan.
async fn verify_current_plan(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    network: &str,
    plan: i64,
    endpoint: Option<&str>,
) -> Result<()> {
    let current: Option<(Value, Vec<u8>, Vec<u8>, i64, i64)> = sqlx::query_as(
        "SELECT s.evidence,p.base_hash,p.target_hash,p.target_score,p.step_count FROM shadow_v2.steps s JOIN shadow_v2.plans p ON p.id=s.plan_id WHERE s.plan_id=$1 AND s.kind='current'")
        .bind(plan).fetch_optional(&mut **tx).await?;
    let Some((evidence, base, target, target_score, count)) = current else {
        return Ok(());
    };
    ensure!(
        count == 1 && base == target,
        "current import requires one step at an unchanged checkpoint"
    );
    let endpoint = endpoint.context("current import resume requires live node verification")?;
    let instance: String = sqlx::query_scalar("SELECT instance_id::text FROM shadow_v2.identity")
        .fetch_one(&mut **tx)
        .await?;
    let manifest_bytes = serde_json::to_vec(&evidence["manifest"])?;
    ensure!(
        manifest_bytes.len() <= CURRENT_MANIFEST_BYTES,
        "stored current manifest exceeds byte budget"
    );
    let manifest: CurrentImport = serde_json::from_slice(&manifest_bytes)?;
    validate_current_manifest(&manifest, network, &instance)?;
    ensure!(
        evidence["outputs"] == serde_json::to_value(&manifest.outputs)?
            && evidence["checkpoint"]["hash"] == hex::encode(&base)
            && evidence["checkpoint"]["score"].as_i64() == Some(target_score),
        "stored current import plan identity mismatch"
    );
    let (floor_hash, floor_score, floor_time): (Vec<u8>, i64, i64) = sqlx::query_as(
        "SELECT history_start_hash,history_start_score,history_start_ms FROM shadow_v2.control WHERE active_plan=$1 AND checkpoint_hash=$2 AND checkpoint_score=$3 AND source_validated AND seed_manifest->>'format'='tn10-fresh-dev/1'")
        .bind(plan).bind(&base).bind(target_score).fetch_optional(&mut **tx).await?
        .context("current import plan no longer matches checkpoint or seed")?;
    let mut source = ShadowSource::connect(endpoint, network).await?;
    let anchor = source
        .verify_current_outputs(
            &ChainAnchor {
                network: network.into(),
                block_hash: hex::encode(&floor_hash),
                blue_score: u64::try_from(floor_score)?,
            },
            &manifest.outputs,
        )
        .await?;
    ensure!(
        anchor == evidence["anchor"] && anchor["time"].as_i64() == Some(floor_time),
        "current import seed anchor changed"
    );
    let (checkpoint, _) = source.fresh_dev_anchor(&hex::encode(&base)).await?;
    ensure!(
        checkpoint.blue_score == u64::try_from(target_score)?,
        "current import checkpoint changed on source"
    );
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp(),heartbeat_at=clock_timestamp() WHERE active_plan=$1")
        .bind(plan).execute(&mut **tx).await?;
    Ok(())
}

/// Returns true only for shutdown. Failed cycles never poll notification input.
async fn wait_after_cycle(
    delay: Duration,
    succeeded: bool,
    wake: impl std::future::Future<Output = std::result::Result<(), sqlx::Error>>,
) -> bool {
    let wait = async {
        if !succeeded {
            tokio::time::sleep(delay).await;
        } else {
            tokio::select! {
                _=tokio::time::sleep(delay)=>{},
                notification=wake=>{
                    if let Err(error)=notification {
                        tracing::warn!(error=%error,"sync wake failed; falling back to polling");
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
    };
    tokio::select! { _=wait=>false, _=tokio::signal::ctrl_c()=>true }
}

async fn cycle(
    url: &str,
    pool: &PgPool,
    owner: &str,
    network: &str,
    endpoint: &str,
    confirmations: u64,
    batch_hint: &mut ShadowBatchHint,
    direct_sync_enabled: bool,
) -> Result<()> {
    let (active, hash, score, ready, revision, advertised): (Option<i64>, Vec<u8>, i64, bool, i64, bool) = sqlx::query_as(
        "SELECT active_plan,checkpoint_hash,checkpoint_score,ready,revision,COALESCE(to_jsonb(c)->>'direct_sync_enabled'='true',false) FROM shadow_v2.control c",
    )
    .fetch_one(pool)
    .await?;
    let prepared = if active.is_none() {
        let mut source = ShadowSource::connect(endpoint, network).await?;
        let prepared = source
            .prepare_adaptive(
                &ChainAnchor {
                    network: network.into(),
                    block_hash: hex::encode(&hash),
                    blue_score: u64::try_from(score)?,
                },
                confirmations,
                batch_hint,
            )
            .await?;
        sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()")
            .execute(pool)
            .await?;
        match prepared {
            Some(mut plan) => {direct_sync::reconcile_prepared(pool,&mut plan).await?;Some(plan)},
            None if !ready || advertised != direct_sync_enabled => Some(tn12_indexer_crawl::shadow_source::ShadowPlan {
                spooled: None,
                target: ChainAnchor {
                    network: network.into(),
                    block_hash: hex::encode(&hash),
                    blue_score: u64::try_from(score)?,
                },
                steps: serde_json::json!([]),
            }),
            None => return Ok(()),
        }
    } else {
        None
    };
    let mut coordination = pool.begin().await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(owner)
        .fetch_one(&mut *coordination)
        .await?;
    let unchanged: bool = sqlx::query_scalar(
        "SELECT active_plan IS NOT DISTINCT FROM $1 AND checkpoint_hash=$2 AND revision=$3 FROM shadow_v2.control",
    )
    .bind(active)
    .bind(&hash)
    .bind(revision)
    .fetch_one(&mut *coordination)
    .await?;
    ensure!(
        unchanged,
        "shadow checkpoint changed while preparing source window"
    );
    let plan = if let Some(id) = active {
        id
    } else {
        let prepared = prepared.context("missing prepared shadow plan")?;
        staged_steps::begin(&mut coordination, epoch, &hash, &prepared, None, false).await?
    };
    if active.is_some() {
        let validated: bool = sqlx::query_scalar("SELECT source_validated FROM shadow_v2.control")
            .fetch_one(&mut *coordination)
            .await?;
        ensure!(validated, "unfinished plan has no live seed validation");
    } else {
        sqlx::query("UPDATE shadow_v2.control SET source_validated=true")
            .execute(&mut *coordination)
            .await?;
    }
    coordination.commit().await?;
    apply_plan_with_sync_mode(url, pool, network, epoch, plan, Some(endpoint), Some(direct_sync_enabled)).await
}

async fn apply_plan(
    url: &str,
    pool: &PgPool,
    network: &str,
    epoch: i64,
    plan: i64,
    endpoint: Option<&str>,
) -> Result<()> {
    apply_plan_with_sync_mode(url, pool, network, epoch, plan, endpoint, None).await
}

async fn apply_plan_with_sync_mode(
    url: &str, pool: &PgPool, network: &str, epoch: i64, plan: i64,
    endpoint: Option<&str>, direct_sync_enabled: Option<bool>,
) -> Result<()> {
    let (status, cursor, count): (String, i64, i64) =
        sqlx::query_as("SELECT status,cursor,step_count FROM shadow_v2.plans WHERE id=$1")
            .bind(plan)
            .fetch_one(pool)
            .await?;
    // A crash after seal needs no reapplication. Acquire preserves the seal.
    if status != "sealed" {
        // A resumed current import cannot rely on its old node observation.
        let mut verification = pool.begin().await?;
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *verification)
            .await?;
        verify_current_plan(&mut verification, network, plan, endpoint).await?;
        verification.commit().await?;
        let writer_pool = shadow::writer_pool(url, epoch, plan).await?;
        let writer = PgPersister::for_wrpc(writer_pool.clone(), network.to_owned())?
            .with_bounded_writer_lock_wait();
        let mut ordinal = cursor;
        let chunk_policy = tn12_indexer_db::persist::ShadowChunkPolicy::configured()?;
        while ordinal < count {
            if let Some(policy) = chunk_policy {
                let chunk = writer.apply_shadow_chunk(epoch, plan, ordinal, policy).await?;
                anyhow::ensure!(chunk.steps() > 0, "replay cursor changed during chunk application");
                ordinal += chunk.steps();
                continue;
            }
            let plain = writer
                .apply_shadow_plain_batch(epoch, plan, ordinal)
                .await?;
            if plain == 0 {
                writer.apply_shadow_step(epoch, plan, ordinal).await?;
                ordinal += 1;
            } else {
                ordinal += plain;
            }
        }
        project(&writer_pool).await?;
        // Stop public-table mutations before verification and publication.
        writer_pool.close().await;
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await?;
        let inconsistent:bool=sqlx::query_scalar(include_str!("../../tn12-indexer-db/src/queries/active_utxo_invariants.sql"))
            .fetch_one(&mut *tx).await?;
        ensure!(!inconsistent, "active UTXO invariants failed");
        direct_sync::verify_for_publication(&mut tx,network,endpoint,plan).await?;
        shadow::retire_direct_sync(&mut tx,plan).await?;
        // These are the two sequential consumers in this runtime; neither is
        // advanced by publication itself.
        for consumer in ["ingestor", "projection"] {
            sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
                .bind(epoch)
                .bind(plan)
                .bind(consumer)
                .execute(&mut *tx)
                .await?;
        }
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
            .fetch_one(&mut *tx)
            .await?;
        // Hold the coordination fence across this final node observation and seal.
        verify_current_plan(&mut tx, network, plan, endpoint).await?;
        sqlx::query("SELECT shadow_v2.publish($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(revision)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
    }
    if status == "sealed" {
        let mut tx=pool.begin().await?;
        let ours:bool=sqlx::query_scalar("SELECT epoch=$1 AND active_plan=$2 FROM shadow_v2.control FOR UPDATE").bind(epoch).bind(plan).fetch_one(&mut *tx).await?;
        ensure!(ours,"sealed direct publication ownership changed");
        direct_sync::verify_for_publication(&mut tx,network,endpoint,plan).await?;
        tx.commit().await?;
    }
    shadow::release_repaired_plan_with_sync_mode(pool, epoch, plan, direct_sync_enabled).await?;
    let ready: bool = sqlx::query_scalar("SELECT ready FROM shadow_v2.control").fetch_one(pool).await?;
    tracing::info!(epoch, plan, steps = count, ready, "shadow generation committed");
    Ok(())
}

async fn project(pool: &PgPool) -> Result<()> {
    let target = repo::capture_kcc20_projection_pass_dirty_id(&mut *pool.acquire().await?).await?;
    // Existing projection implementations operate on the isolated shadow DB.
    // Their actual writes are guarded even across internal transaction boundaries.
    repo::initialize_kcc20_owner_action_backfill(pool).await?;
    let mut complete = false;
    for _ in 0..4096 {
        if repo::backfill_kcc20_owner_action_history_batch(pool, 500).await? {
            complete = true;
            break;
        }
    }
    ensure!(
        complete,
        "owner history backfill pass budget exceeded; resume required"
    );
    loop {
        let stats = repo::refresh_kcc20_activity_feed_with_config(
            pool,
            repo::Kcc20ActivityFeedRefreshConfig::projector(target, true, "30s".into()),
        )
        .await?;
        if stats.last_dirty_id >= target {
            break;
        }
        ensure!(stats.dirty_rows > 0, "activity projection did not advance");
    }
    repo::refresh_kcc20_owner_orders(pool).await?;
    repo::refresh_kcc20_market_summaries(pool).await?;
    repo::refresh_kcc20_token_page_projections(pool).await?;
    repo::refresh_kcc20_owner_portfolio_assets(pool).await?;
    for name in [
        "owner_orders",
        "market",
        "token_page",
        "owner_portfolio_assets",
    ] {
        repo::mark_kcc20_projection_refreshed_for(pool, name, target).await?;
    }
    for _ in 0..4096 {
        repo::refresh_kcc20_owner_action_history(pool, target, 500).await?;
        let ready:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM kcc20_owner_action_backfill b JOIN kcc20_projection_state p ON p.name='owner_action_history' WHERE b.singleton AND b.ready AND p.last_dirty_id >= $1)")
            .bind(target).fetch_one(pool).await?;
        if ready {
            return Ok(());
        }
        repo::backfill_kcc20_owner_action_history_batch(pool, 500).await?;
    }
    anyhow::bail!("owner history projection pass budget exceeded; resume required")
}

#[cfg(test)]
mod current_import_tests {
    use super::*;

    #[test]
    fn import_current_defaults_to_preview() {
        let cli = Cli::try_parse_from([
            "tn10-shadow-indexer",
            "--database-url",
            "postgres://unused/test",
            "--instance-id",
            "example",
            "import-current",
            "--manifest",
            "import.json",
            "--wrpc-url",
            "ws://localhost:17110",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::ImportCurrent {
                apply: false,
                expected_digest: None,
                ..
            }
        ));
    }

    #[test]
    fn current_manifest_requires_exact_digest_for_apply() {
        let bytes = br#"{"format":"tn10-current-import/1","network":"testnet-10","instanceId":"example","outputs":[]}"#;
        assert!(
            parse_current_manifest(bytes, "testnet-10", "example", None, true)
                .unwrap_err()
                .to_string()
                .contains("requires --expected-digest")
        );
        assert!(parse_current_manifest(
            bytes,
            "testnet-10",
            "example",
            Some(&"00".repeat(32)),
            true
        )
        .unwrap_err()
        .to_string()
        .contains("digest mismatch"));
        let digest = hex::encode(tn12_indexer_core::blake2b_256(bytes));
        // The exact digest passes admission and reaches output validation.
        assert!(
            parse_current_manifest(bytes, "testnet-10", "example", Some(&digest), true)
                .unwrap_err()
                .to_string()
                .contains("1..256 outputs")
        );
    }

    #[test]
    fn current_manifest_rejects_wrong_scope_unknown_fields_and_oversize() {
        let manifest = serde_json::json!({"format":"tn10-current-import/1",
            "network":"testnet-10","instanceId":"example","outputs":[]});
        for (field, changed) in [
            ("format", "other"),
            ("network", "mainnet"),
            ("instanceId", "other"),
        ] {
            let mut altered = manifest.clone();
            altered[field] = Value::String(changed.into());
            assert!(parse_current_manifest(
                &serde_json::to_vec(&altered).unwrap(),
                "testnet-10",
                "example",
                None,
                false
            )
            .unwrap_err()
            .to_string()
            .contains("mismatch"));
        }
        let mut unknown = manifest;
        unknown["trustMe"] = Value::Bool(true);
        assert!(parse_current_manifest(
            &serde_json::to_vec(&unknown).unwrap(),
            "testnet-10",
            "example",
            None,
            false
        )
        .unwrap_err()
        .to_string()
        .contains("unknown field"));
        assert!(parse_current_manifest(
            &vec![b' '; CURRENT_MANIFEST_BYTES + 1],
            "testnet-10",
            "example",
            None,
            false
        )
        .unwrap_err()
        .to_string()
        .contains("exceeds 4 MiB"));
    }

    #[test]
    fn offline_replay_rejects_current_import_steps() {
        assert!(reject_current_replay(
            &serde_json::json!({"steps":[{"kind":"current","evidence":{}}]})
        )
        .is_err());
        assert!(reject_current_replay(
            &serde_json::json!({"steps":[{"kind":"apply","evidence":{}}]})
        )
        .is_ok());
        assert!(reject_current_replay(&serde_json::json!({})).is_err());
    }
}

async fn repair_pending_batch(
    url: &str,
    pool: &PgPool,
    network: &str,
    endpoint: &str,
    limit: usize,
    cursor: &mut i64,
) -> Result<()> {
    // Candidate scanning never owns recovery. Missing evidence is skipped, but
    // SQL/integrity errors cannot become a successful or resolved transaction.
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    let candidate = tokio::time::timeout(Duration::from_secs(3), async {
        let rows = writer
            .shadow_identity_repair_candidates(*cursor, limit)
            .await?;
        if rows.is_empty() {
            *cursor = 0;
            return Ok::<Option<String>, anyhow::Error>(None);
        }
        for (sequence, txid) in rows {
            *cursor = sequence;
            if writer
                .preview_shadow_identity_repair(&txid)
                .await?
                .is_some()
            {
                return Ok(Some(txid));
            }
        }
        Ok(None)
    })
    .await
    .context("repair preview exceeded three-second budget")??;
    if let Some(txid) = candidate {
        // Never cancel an admitted plan merely because the preview budget expired.
        // SQL statement and projection pass limits bound execution; durable progress
        // is resumed after process death. Reconcile live intake before another repair.
        repair_funding(url, pool, network, endpoint, &txid).await?;
    }
    Ok(())
}

async fn repair_funding(
    url: &str,
    pool: &PgPool,
    network: &str,
    endpoint: &str,
    txid: &str,
) -> Result<()> {
    let (active, hash, score, revision): (Option<i64>, Vec<u8>, i64, i64) = sqlx::query_as(
        "SELECT active_plan,checkpoint_hash,checkpoint_score,revision FROM shadow_v2.control",
    )
    .fetch_one(pool)
    .await?;
    ensure!(
        active.is_none(),
        "drain the existing ingestion plan before funding repair"
    );
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    let step = writer.prepare_shadow_funding_repair(txid).await?;
    let child_score = step["evidence"]["body"]["accepting_block_blue_score"]
        .as_i64()
        .context("missing repair score")?;
    ensure!(
        score.saturating_sub(child_score) >= 1000,
        "funding repair requires a mature transaction"
    );
    let (anchor, _) = tokio::time::timeout(Duration::from_secs(3), async {
        let mut source = ShadowSource::connect(endpoint, network).await?;
        source.fresh_dev_anchor(&hex::encode(&hash)).await
    })
    .await
    .context("repair source verification exceeded three-second budget")??;
    ensure!(
        anchor.blue_score == u64::try_from(score)?,
        "repair checkpoint differs from source"
    );
    let mut tx = pool.begin().await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(format!("funding-repair-{}", std::process::id()))
        .fetch_one(&mut *tx)
        .await?;
    let unchanged: bool = sqlx::query_scalar(
        "SELECT active_plan IS NULL AND checkpoint_hash=$1 AND revision=$2 FROM shadow_v2.control",
    )
    .bind(&hash)
    .bind(revision)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(unchanged, "state changed during funding repair admission");
    let retention_pins: bool = sqlx::query_scalar("SELECT position('funding_repair' in pg_get_functiondef('shadow_v2.immutable_record()'::regprocedure)) > 0")
        .fetch_one(&mut *tx).await?;
    ensure!(
        retention_pins,
        "install updated retention guards before funding repair"
    );
    // Retention takes this same control lock; repeat the full preview
    // so pruned proofs cannot enter an unrecoverable active plan.
    let checked = writer.prepare_shadow_funding_repair(txid).await?;
    ensure!(checked == step, "funding proof changed during admission");

    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$2,$3,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(hash)
    .bind(score)
    .bind(serde_json::json!([step]))
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await?;
    Ok(())
}

#[cfg(test)]
mod sync_scheduling_tests {
    use super::*;

    #[tokio::test]
    async fn notifications_cannot_shorten_failed_cycle_backoff() {
        let started = std::time::Instant::now();
        let stopped = wait_after_cycle(Duration::from_millis(100), false, async {
            panic!("failed cycle must not poll notification input");
        })
        .await;
        assert!(!stopped);
        assert!(started.elapsed() >= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn notification_wakes_successful_cycle_before_normal_poll() {
        let stopped = tokio::time::timeout(
            Duration::from_secs(1),
            wait_after_cycle(Duration::from_secs(60), true, async { Ok(()) }),
        )
        .await
        .unwrap();
        assert!(!stopped);
    }
}
