//! Isolated V2 runtime. No source URL or database defaults can target V1.
use anyhow::{ensure, Context, Result};
mod offline_seed;
use clap::{Parser, Subcommand};
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tn12_indexer_crawl::{durable_inbox::ChainAnchor, shadow_source::ShadowSource};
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
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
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
    /// One bounded full current seed into an EMPTY fresh DEV dataset at its floor.
    ImportOfflineSeed {
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long,env="SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long)]
        expected_digest: Option<String>,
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
    /// Independently poll retained-evidence repair. Use Run --repair-candidates 0.
    RepairRun {
        #[arg(long, env = "SHADOW_WRPC_URL")]
        wrpc_url: String,
        #[arg(long, default_value_t = 60000)]
        poll_ms: u64,
        #[arg(long, default_value_t = 16)]
        candidates: usize,
        #[arg(long)]
        once: bool,
    },
    /// Follow the node's accepted chain using bounded pull requests.
    Run {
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
    relevance_filter_enabled()?;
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
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&cli.database_url)
        .await?;
    shadow::verify(&pool, &cli.network, &cli.instance_id).await?;
    if !matches!(cli.command, Command::Status) {
        let revision = option_env!("SHADOW_DECODER_REVISION")
            .context("live/replay requires a binary built with SHADOW_DECODER_REVISION")?;
        shadow::verify_decoder(&pool, revision).await?;
    }
    match cli.command {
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
            use std::io::Read;
            let mut bytes = Vec::new();
            std::fs::File::open(plan)?
                .take(64 * 1024 * 1024 + 1)
                .read_to_end(&mut bytes)?;
            ensure!(
                bytes.len() <= 64 * 1024 * 1024,
                "archive plan exceeds byte budget"
            );
            let archive: Value = serde_json::from_slice(&bytes)?;
            reject_current_replay(&archive)?;
            let revision = option_env!("SHADOW_DECODER_REVISION")
                .context("replay requires a binary built with SHADOW_DECODER_REVISION")?;
            ensure!(
                archive["format"] == "tn10-shadow-plan/1"
                    && archive["network"] == cli.network
                    && archive["instance_id"] == cli.instance_id
                    && archive["decoder_revision"] == revision,
                "archive format, network or decoder mismatch"
            );
            let archive_digest = tn12_indexer_core::blake2b_256(&bytes).to_vec();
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
                let matches:bool=sqlx::query_scalar("SELECT base_hash=$2 AND target_hash=$3 AND target_score=$4 AND (SELECT COALESCE(jsonb_agg(jsonb_build_object('kind',kind,'evidence',evidence) ORDER BY ordinal),'[]'::jsonb) FROM shadow_v2.steps WHERE plan_id=$1)=$5 FROM shadow_v2.plans WHERE id=$1")
                    .bind(plan).bind(&base).bind(&target).bind(score).bind(&archive["steps"]).fetch_one(&mut *tx).await?;
                ensure!(matches, "active recovery differs from archive plan");
                plan
            } else {
                sqlx::query_scalar(
                    "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
                )
                .bind(epoch)
                .bind(base)
                .bind(target)
                .bind(score)
                .bind(&archive["steps"])
                .fetch_one(&mut *tx)
                .await?
            };
            sqlx::query("UPDATE shadow_v2.plans SET archive_digest=$2 WHERE id=$1 AND (archive_digest IS NULL OR archive_digest=$2)")
                .bind(plan).bind(archive_digest).execute(&mut *tx).await?;
            tx.commit().await?;
            apply_plan(&cli.database_url, &pool, &cli.network, epoch, plan, None).await?;
        }
        Command::ImportOfflineSeed {manifest,wrpc_url,expected_digest,apply} => {
            offline_seed::import(&cli.database_url,&pool,&cli.network,&cli.instance_id,&manifest,&wrpc_url,expected_digest.as_deref(),apply).await?;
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
        Command::RepairRun { wrpc_url, poll_ms, candidates, once } => {
            ensure!((1000..=300_000).contains(&poll_ms), "repair poll-ms must be 1000..300000");
            ensure!((1..=32).contains(&candidates), "repair candidates must be 1..32");
            let installed: bool = sqlx::query_scalar(
                "SELECT to_regclass('shadow_v2.identity_repair_schedule') IS NOT NULL")
                .fetch_one(&pool).await?;
            ensure!(installed, "explicit identity repair scheduling migration is required");
            let mut cursor = 0;
            loop {
                // Only preparation is timed out. An admitted canonical plan runs
                // to its existing durable boundary, independently of live polling.
                let result = scheduled_repair_batch(&cli.database_url, &pool, &cli.network,
                                                     &wrpc_url, candidates, &mut cursor).await;
                if once { result?; break; }
                if let Err(error) = result {
                    tracing::warn!(error=%format!("{error:#}"), "independent repair attempt deferred");
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {},
                    _ = tokio::signal::ctrl_c() => break,
                }
            }
        }
        Command::Run {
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
            let mut delay = poll_ms;
            let mut repair_cursor = 0i64;
            let mut last_repair = std::time::Instant::now();
            loop {
                // Cancellation drops any in-flight SQL transaction; durable plans
                // remain unavailable until a new owner verifies and resumes them.
                let outcome = tokio::select! {
                    result=cycle(&cli.database_url,&pool,&owner,&cli.network,&wrpc_url,confirmations,batch_blocks)=>result,
                    _=tokio::signal::ctrl_c()=>break,
                };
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
                tokio::select! { _=tokio::time::sleep(Duration::from_millis(delay))=>{}, _=tokio::signal::ctrl_c()=>break }
            }
        }
        Command::Init | Command::FreshDev { .. } => unreachable!(),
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

/// Caller holds exact control ownership, through a fence or sealed-resume lock.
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
    if evidence["format"] == tn12_indexer_db::persist::current_import::OFFLINE_SEED_FORMAT {
        return offline_seed::verify_stored(tx,network,plan,&evidence,&base,target_score,endpoint).await;
    }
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

async fn cycle(
    url: &str,
    pool: &PgPool,
    owner: &str,
    network: &str,
    endpoint: &str,
    confirmations: u64,
    batch_blocks: usize,
) -> Result<()> {
    let (active, hash, score, ready): (Option<i64>, Vec<u8>, i64, bool) = sqlx::query_as(
        "SELECT active_plan,checkpoint_hash,checkpoint_score,ready FROM shadow_v2.control",
    )
    .fetch_one(pool)
    .await?;
    let prepared = if active.is_none() {
        let fetch_started = std::time::Instant::now();
        let mut source = ShadowSource::connect(endpoint, network).await?;
        let prepared = source
            .prepare(
                &ChainAnchor {
                    network: network.into(),
                    block_hash: hex::encode(&hash),
                    blue_score: u64::try_from(score)?,
                },
                confirmations,
                batch_blocks,
            )
            .await?;
        tracing::info!(stage="source_fetch_and_prepare",
            elapsed_us=fetch_started.elapsed().as_micros() as u64,
            "shadow stage timing");
        sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp()")
            .execute(pool)
            .await?;
        match prepared {
            Some(plan) => Some(plan),
            None if !ready => Some(tn12_indexer_crawl::shadow_source::ShadowPlan {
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
        "SELECT active_plan IS NOT DISTINCT FROM $1 AND checkpoint_hash=$2 FROM shadow_v2.control",
    )
    .bind(active)
    .bind(&hash)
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
        sqlx::query_scalar(
            "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
        )
        .bind(epoch)
        .bind(&hash)
        .bind(hex::decode(&prepared.target.block_hash)?)
        .bind(i64::try_from(prepared.target.blue_score)?)
        .bind(prepared.steps)
        .fetch_one(&mut *coordination)
        .await?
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
    apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await
}

async fn apply_plan(
    url: &str,
    pool: &PgPool,
    network: &str,
    epoch: i64,
    plan: i64,
    endpoint: Option<&str>,
) -> Result<()> {
    let (status, cursor, count): (String, i64, i64) =
        sqlx::query_as("SELECT status,cursor,step_count FROM shadow_v2.plans WHERE id=$1")
            .bind(plan)
            .fetch_one(pool)
            .await?;
    // Offline seeds must revalidate their full stored evidence even after seal.
    if status == "sealed" {
        let offline:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.steps WHERE plan_id=$1 AND kind='current' AND evidence->>'format'='tn10-offline-current-seed/1')").bind(plan).fetch_one(pool).await?;
        if offline {
            let mut tx=pool.begin().await?;
            let owned:bool=sqlx::query_scalar("SELECT epoch=$1 AND active_plan=$2 AND owner_id IS NOT NULL FROM shadow_v2.control FOR UPDATE").bind(epoch).bind(plan).fetch_one(&mut *tx).await?;
            ensure!(owned,"offline seed resume lost ownership");
            verify_current_plan(&mut tx,network,plan,endpoint).await?;
            tx.commit().await?;
        }
    }
    // Ordinary sealed plans retain their existing resume behavior.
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
        let filtered = relevance_filter_enabled()?;
        // This is the only end-to-end, mode-comparable timer.  It deliberately
        // includes pre-fence preparation in filtered scalar fallbacks and the
        // fenced database work; detailed logs below describe the available
        // sub-boundaries without pretending they are all independent.
        let ingestion_started = std::time::Instant::now();
        let mut ordinal = cursor;
        let mut unrelated = 0i64;
        while ordinal < count {
            let window_started = std::time::Instant::now();
            let (advanced, plain) = if filtered {
                writer.apply_shadow_ingestion_window(epoch, plan, ordinal).await?
            } else {
                writer.apply_shadow_step(epoch, plan, ordinal).await?;
                (1, 0)
            };
            tracing::debug!(stage="ingestion_window_total", plan, ordinal,
                mode=if filtered { "filtered" } else { "reference_scalar" },
                transactions=advanced, plain, elapsed_us=window_started.elapsed().as_micros() as u64,
                "shadow stage timing");
            ordinal += advanced;
            unrelated += plain;
        }
        tracing::info!(stage="plan_ingestion_total", plan, transactions=count-cursor, unrelated,
            mode=if filtered { "filtered" } else { "reference_scalar" },
            elapsed_us=ingestion_started.elapsed().as_micros() as u64,
            "shadow stage timing");
        let publication_started = std::time::Instant::now();
        project(&writer_pool).await?;
        tracing::info!(stage="projection", plan,
            elapsed_us=publication_started.elapsed().as_micros() as u64,
            "shadow stage timing");
        // Stop public-table mutations before verification and publication.
        writer_pool.close().await;
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&mut *tx)
            .await?;
        let inconsistent:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND (u.spent_block IS NOT NULL OR u.spent_by_txid IS NOT NULL OR NOT b.is_chain_block))")
            .fetch_one(&mut *tx).await?;
        ensure!(!inconsistent, "active UTXO invariants failed");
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
    shadow::release_repaired_plan(pool, epoch, plan).await?;
    tracing::info!(epoch, plan, steps = count, "shadow generation published");
    Ok(())
}

// Opt-in until Agent 1 qualifies the pinned image against the preserved fixture
// bundle. Offline replay uses the same switch for a filter-disabled reference.
fn relevance_filter_enabled() -> Result<bool> {
    match std::env::var("SHADOW_RELEVANCE_FILTER") {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "0" || value == "false" => Ok(false),
        Ok(value) if value == "1" || value == "true" => Ok(true),
        _ => anyhow::bail!("SHADOW_RELEVANCE_FILTER must be true, false, 1 or 0"),
    }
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

    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn cancelled_repair_preview_persists_backoff_without_changing_evidence(pool: PgPool) {
        sqlx::raw_sql(shadow::MIGRATION).execute(&pool).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000")
            .execute(&pool).await.unwrap();
        let sequence: i64 = sqlx::query_scalar(
            "INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) \
             VALUES($1,$2,1,'{}','{}','identity_dependency:fixture','pending') RETURNING sequence")
            .bind(vec![1u8;32]).bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
        let before: serde_json::Value = sqlx::query_scalar(
            "SELECT to_jsonb(d) FROM indexer_deferred_decodes d WHERE sequence=$1")
            .bind(sequence).fetch_one(&pool).await.unwrap();
        // Selection does not read blocks; inspection does. Keep inspection
        // blocked until the preview deadline cancels its database future.
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE blocks IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker).await.unwrap();
        let mut cursor = 0;
        let writer = PgPersister::for_wrpc(pool.clone(), "testnet-10").unwrap();
        let error = scheduled_repair_preview(&writer, 1, &mut cursor, Duration::from_millis(500))
            .await.unwrap_err();
        assert!(format!("{error:#}").contains("time budget"));
        assert_eq!(cursor, sequence);
        let scheduled: (i64, bool, String) = sqlx::query_as(
            "SELECT attempts,next_retry_at_ms>(extract(epoch FROM clock_timestamp())*1000)::bigint,last_error \
             FROM shadow_v2.identity_repair_schedule WHERE deferred_sequence=$1")
            .bind(sequence).fetch_one(&pool).await.unwrap();
        assert_eq!(scheduled, (1, true, "shadow_repair:retry:preview_timeout".into()));
        assert!(writer.shadow_identity_repair_candidates(0, 1).await.unwrap().is_empty());
        let after: serde_json::Value = sqlx::query_scalar(
            "SELECT to_jsonb(d) FROM indexer_deferred_decodes d WHERE sequence=$1")
            .bind(sequence).fetch_one(&pool).await.unwrap();
        assert_eq!(before, after, "timeout scheduling must preserve pending evidence and coverage");
        blocker.rollback().await.unwrap();
    }

    #[test]
    fn independent_repair_has_its_own_command_and_bounded_poll_defaults() {
        let cli = Cli::try_parse_from([
            "tn10-shadow-indexer", "--database-url", "postgres://unused/test",
            "--instance-id", "example", "repair-run", "--wrpc-url", "ws://localhost:17110",
        ]).unwrap();
        assert!(matches!(cli.command, Command::RepairRun {
            poll_ms: 60_000, candidates: 16, once: false, ..
        }));
        let cli = Cli::try_parse_from([
            "tn10-shadow-indexer", "--database-url", "postgres://unused/test",
            "--instance-id", "example", "run", "--wrpc-url", "ws://localhost:17110",
        ]).unwrap();
        assert!(matches!(cli.command, Command::Run { repair_candidates: 0, .. }));
    }

    #[test]
    fn offline_current_seed_is_a_separate_preview_first_command() {
        let cli=Cli::try_parse_from(["tn10-shadow-indexer","--database-url","postgres://unused/test","--instance-id","fixture","import-offline-seed","--manifest","seed.json","--wrpc-url","ws://localhost:17110"]).unwrap();
        assert!(matches!(cli.command,Command::ImportOfflineSeed {apply:false,expected_digest:None,..}));
        let offline=serde_json::json!({"format":"tn10-offline-current-seed/1","network":"testnet-10","instanceId":"fixture","floorHash":"11".repeat(32),"outputs":[]});
        assert!(parse_current_manifest(&serde_json::to_vec(&offline).unwrap(),"testnet-10","fixture",None,false).is_err());
    }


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
            .legacy_shadow_identity_repair_candidates(*cursor, limit)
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

async fn scheduled_repair_batch(
    url: &str, pool: &PgPool, network: &str, endpoint: &str,
    limit: usize, cursor: &mut i64,
) -> Result<()> {
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    let candidate = scheduled_repair_preview(&writer, limit, cursor, Duration::from_secs(3)).await?;
    if let Some(txid) = candidate {
        // Admission rechecks evidence, chain anchor and exclusive ownership.
        // Never impose the preview timeout on an admitted repair plan.
        repair_funding(url, pool, network, endpoint, &txid).await?;
    }
    Ok(())
}

async fn scheduled_repair_preview(
    writer: &PgPersister, limit: usize, cursor: &mut i64, budget: Duration,
) -> Result<Option<String>> {
    let mut in_flight = None;
    let preview = tokio::time::timeout(budget, async {
        let rows = writer.shadow_identity_repair_candidates(*cursor, limit).await?;
        if rows.is_empty() { *cursor = 0; return Ok::<Option<String>, anyhow::Error>(None); }
        for (sequence, txid) in rows {
            *cursor = sequence;
            in_flight = Some(sequence);
            match writer.inspect_shadow_identity_repair(&txid).await {
                Ok(Some(tn12_indexer_db::persist::ShadowIdentityRepairReadiness::Ready(_))) => {
                    // Atomically persist a due claim before admission. A crash
                    // leaves a bounded retry delay, never lost evidence.
                    if writer.record_shadow_identity_repair_retry(sequence, "retained_repair_attempt").await? {
                        return Ok(Some(txid));
                    }
                }
                Ok(Some(tn12_indexer_db::persist::ShadowIdentityRepairReadiness::Retry { reason })) => {
                    writer.record_shadow_identity_repair_retry(sequence, reason).await?;
                }
                Ok(Some(tn12_indexer_db::persist::ShadowIdentityRepairReadiness::PrunedEvidence { reason })) => {
                    writer.mark_shadow_identity_repair_pruned(sequence, reason).await?;
                }
                Ok(None) => {},
                Err(error) => {
                    writer.record_shadow_identity_repair_retry(sequence, &format!("preview:{error:#}")).await?;
                }
            }
            in_flight = None;
        }
        Ok(None)
    }).await;
    let candidate = match preview {
        Ok(result) => result?,
        Err(error) => {
            // The cancelled preview cannot persist its own timeout. Record it
            // outside that future; an already committed claim stays unchanged
            // because the due-time predicate prevents double counting.
            if let Some(sequence) = in_flight {
                writer.record_shadow_identity_repair_retry(sequence, "preview_timeout").await?;
            }
            return Err(error).context("repair preview exceeded time budget");
        }
    };
    Ok(candidate)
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
