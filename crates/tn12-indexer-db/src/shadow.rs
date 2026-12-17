//! Opt-in shadow database lifecycle. Never called by V1 migrations or workers.
use anyhow::{ensure, Context, Result};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::Duration;

pub const MIGRATION: &str = concat!(
    include_str!("../shadow-migrations/001_coordination.sql"),
    "\n",
    include_str!("../shadow-migrations/003_tx_sync.sql"),
    "\n",
    include_str!("../shadow-migrations/004_direct_sync.sql"),
    "\n",
    include_str!("../shadow-migrations/017_paged_preparation.sql"),
    "\n",
    include_str!("../shadow-migrations/017_paged_preparation_validate.sql")
);

/// A serving bank never carries canonical write authority or full journal data.
pub async fn verify_serving(pool: &PgPool, network: &str, instance_id: &str) -> Result<()> {
    let matches: bool = sqlx::query_scalar("SELECT i.format_version=3 AND i.network=$1 AND i.instance_id=$2::text::uuid AND b.instance_id=i.instance_id AND b.network=i.network FROM shadow_v2.identity i CROSS JOIN serving_v2.bank b")
        .bind(network).bind(instance_id).fetch_one(pool).await?;
    ensure!(matches, "serving database identity mismatch");
    verify_base_schema(pool).await?;
    verify_decoder(pool, option_env!("SHADOW_DECODER_REVISION").context("compiled decoder identity required")?).await
}

pub async fn initialize(url: &str, network: &str, instance_id: &str) -> Result<()> {
    ensure!(
        network == "testnet-10",
        "initial shadow release supports TN10 only"
    );
    let pool = PgPoolOptions::new().max_connections(2).connect(url).await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname IN ('public','shadow_v2'))",
    )
    .fetch_one(&pool)
    .await?;
    ensure!(
        !exists,
        "shadow initialization requires an empty dedicated database"
    );
    // Explicit initialization owns both schema phases. Normal startup never migrates.
    crate::migrate(&pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::raw_sql(MIGRATION).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES($1,$2::text::uuid)")
        .bind(network)
        .bind(instance_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    pool.close().await;
    Ok(())
}

pub async fn verify(pool: &PgPool, network: &str, instance_id: &str) -> Result<()> {
    verify_format(pool, network, instance_id, 1).await
}

pub async fn verify_format(pool: &PgPool, network: &str, instance_id: &str, format: i32) -> Result<()> {
    let identity: (String, String, i32) =
        sqlx::query_as("SELECT network,instance_id::text,format_version FROM shadow_v2.identity")
            .fetch_one(pool)
            .await
            .context("database is not initialized for shadow V2")?;
    ensure!(
        identity.0 == network && identity.1 == instance_id && identity.2 == format,
        "shadow database identity mismatch"
    );
    verify_base_schema(pool).await?;
    let unguarded:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_tables t WHERE t.schemaname='public' AND t.tablename<>'_sqlx_migrations' AND NOT EXISTS(SELECT 1 FROM shadow_v2.guarded_tables g WHERE g.table_name=t.tablename AND (SELECT count(*) FROM pg_trigger tr JOIN pg_class cl ON cl.oid=tr.tgrelid JOIN pg_namespace ns ON ns.oid=cl.relnamespace WHERE ns.nspname='public' AND cl.relname=t.tablename AND tr.tgname IN ('shadow_v2_guard','shadow_v2_write','shadow_v2_truncate') AND tr.tgenabled='O')=3))")
        .fetch_one(pool).await?;
    ensure!(
        !unguarded,
        "shadow seed is not activated or schema guard inventory changed"
    );
    let seeded: bool = sqlx::query_scalar(
        "SELECT checkpoint_hash IS NOT NULL AND seed_manifest IS NOT NULL FROM shadow_v2.control",
    )
    .fetch_one(pool)
    .await?;
    ensure!(seeded, "shadow database has no verified seed");
    Ok(())
}

async fn verify_base_schema(pool: &PgPool) -> Result<()> {
    let recorded: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version",
    )
    .fetch_all(pool)
    .await?;
    let migrations = sqlx::migrate!("./migrations");
    ensure!(
        recorded.len() == migrations.migrations.len()
            && recorded.iter().zip(migrations.migrations.iter()).all(
                |((version, checksum), migration)| *version == migration.version
                    && checksum.as_slice() == migration.checksum.as_ref()
            ),
        "shadow base schema differs from this binary; explicit migration required"
    );
    Ok(())
}

/// Separate bounded pool for one immutable ownership epoch and plan. Guards
/// check these session settings inside every transaction, including projectors.
pub async fn writer_pool(url: &str, epoch: i64, plan: i64) -> Result<PgPool> {
    Ok(PgPoolOptions::new().max_connections(4).acquire_timeout(Duration::from_secs(5))
        .after_connect(move |conn,_|Box::pin(async move {
            sqlx::query("SELECT set_config('shadow_v2.epoch',$1,false),set_config('shadow_v2.plan',$2,false),set_config('statement_timeout','30s',false),set_config('lock_timeout','5s',false)")
                .bind(epoch.to_string()).bind(plan.to_string()).execute(conn).await?;
            Ok(())
        })).connect(url).await?)
}

/// Decoder identity is a reviewed compatibility identity, not a caller-provided
/// runtime override. Both seed provenance fields must match the compiled pin.
pub async fn verify_decoder(pool: &PgPool, revision: &str) -> Result<()> {
    ensure!(!revision.is_empty(), "empty SHADOW_DECODER_REVISION");
    let matches: bool = sqlx::query_scalar("SELECT COALESCE(seed_manifest->>'decoder_revision'=$1 AND seed_manifest->'source_identity'->>'decoder_revision'=$1 AND seed_manifest->'source_identity'->>'genesis_hash'='f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370',false) FROM shadow_v2.control")
        .bind(revision).fetch_one(pool).await?;
    ensure!(matches, "seed decoder revision or TN10 genesis mismatch");
    Ok(())
}

/// Operator-approved DEV reset. Initialization refuses every existing schema;
/// this path cannot relabel a restored or partially populated database as fresh.
pub async fn initialize_fresh_dev(
    url: &str,
    network: &str,
    instance_id: &str,
    anchor_hash: &[u8],
    anchor_score: i64,
    anchor_ms: i64,
    decoder: &str,
) -> Result<()> {
    ensure!(
        network == "testnet-10"
            && anchor_hash.len() == 32
            && anchor_score >= 0
            && anchor_ms > 0
            && !decoder.is_empty(),
        "invalid fresh DEV identity or anchor"
    );
    initialize(url, network, instance_id).await?;
    let pool = PgPoolOptions::new().max_connections(2).connect(url).await?;
    let manifest = serde_json::json!({
        "format": "tn10-fresh-dev/1",
        "data_scope": "fresh-dev-observed",
        "preexisting_state_complete": false,
        "decoder_revision": decoder,
        "source_identity": {
            "source_id": format!("fresh-dev:{instance_id}"),
            "network": network,
            "genesis_hash": "f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370",
            "decoder_revision": decoder
        }
    });
    let changed = sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=$2,history_start_hash=$1,history_start_score=$2,history_start_ms=$3,seed_manifest=$4 WHERE seed_manifest IS NULL AND checkpoint_hash IS NULL AND active_plan IS NULL AND revision=0 AND NOT ready AND NOT source_validated")
        .bind(anchor_hash).bind(anchor_score).bind(anchor_ms).bind(manifest)
        .execute(&pool).await?;
    ensure!(
        changed.rows_affected() == 1,
        "fresh DEV initialization changed concurrently"
    );
    pool.close().await;
    Ok(())
}

/// Repaired state is internally consistent at the original checkpoint, but
/// needs a normal live VSPC admission before API reads may use it. Centralize
/// this for direct repair, crash resume and archive replay.
pub async fn release_repaired_plan(pool: &PgPool, epoch: i64, plan: i64) -> Result<()> {
    release_repaired_plan_with_sync_mode(pool, epoch, plan, None).await
}

/// The owner's advertised mode changes atomically with its released generation.
/// Administrative replay/repair callers leave the last published mode unchanged.
pub async fn release_repaired_plan_with_sync_mode(
    pool: &PgPool, epoch: i64, plan: i64, direct_sync_enabled: Option<bool>,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let repaired: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM shadow_v2.steps WHERE plan_id=$1 AND kind='funding_repair')",
    )
    .bind(plan)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *tx)
        .await?;
    let installed:bool=sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL").fetch_one(&mut *tx).await?;
    if installed {
        // release validated the epoch and retains the coordination lock through
        // this commit. A failed/stale owner cannot advertise its configuration.
        sqlx::query("UPDATE shadow_v2.control SET ready=ready AND direct_sync_verified,direct_sync_enabled=COALESCE($1,direct_sync_enabled)")
            .bind(direct_sync_enabled).execute(&mut *tx).await?;
    }
    if repaired {
        sqlx::query("UPDATE shadow_v2.control SET ready=false,source_checked_at=NULL")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Clear expired/published requests between canonical cycles. A pending hint
/// changes scheduling only; it never changes the canonical mutation path.
pub async fn pending_tx_sync(pool: &PgPool) -> Result<bool> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET LOCAL statement_timeout='2s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout='350ms'")
        .execute(&mut *tx)
        .await?;
    let published: bool =
        sqlx::query_scalar("SELECT ready AND active_plan IS NULL FROM shadow_v2.control FOR SHARE")
            .fetch_one(&mut *tx)
            .await?;
    sqlx::query("DELETE FROM shadow_v2.tx_sync_requests r WHERE expires_at<=clock_timestamp() OR ($1 AND EXISTS(SELECT 1 FROM shadow_v2.acceptance_events e JOIN public.blocks b ON b.hash=e.block_hash WHERE e.txid=r.txid AND e.kind='accepted' AND b.is_chain_block AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.kind='removed' AND r.block_hash=e.block_hash AND (r.plan_id,r.cursor)>(e.plan_id,e.cursor))) AND NOT EXISTS(SELECT 1 FROM public.indexer_deferred_decodes d WHERE d.txid=r.txid AND d.status='pending'))")
        .bind(published).execute(&mut *tx).await?;
    let pending = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests)")
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(pending)
}

/// Retirement happens only after the entire continuous plan has applied. A
/// same-checkpoint direct plan cannot retire its own ahead acceptance.
pub async fn retire_direct_sync(tx:&mut sqlx::Transaction<'_,sqlx::Postgres>, plan:i64)->Result<()> {
    let installed:bool=sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL").fetch_one(&mut **tx).await?;
    if installed {
        sqlx::query("DELETE FROM shadow_v2.direct_sync d USING shadow_v2.plans p WHERE p.id=$1 AND p.cursor=p.step_count AND d.score<=p.target_score AND EXISTS(SELECT 1 FROM shadow_v2.steps s WHERE s.plan_id=p.id AND s.kind='apply' AND COALESCE(s.evidence->>'_direct_sync','false')<>'true' AND s.evidence->>'transaction_id'=encode(d.txid,'hex') AND s.evidence->>'accepting_block_hash'=encode(d.block_hash,'hex'))")
            .bind(plan).execute(&mut **tx).await?;
    }
    Ok(())
}

/// Semantic decoder identity for independent historical job deduplication.
pub fn repair_decoder_revision() -> &'static str { tn12_indexer_decoder::revision() }
