//! Explicit one-transaction seed into an empty fresh DEV dataset. No scheduler.
use super::*;
use tn12_indexer_db::persist::current_import::{
    parse_offline_evidence, parse_offline_seed, record_offline_seed_source_validation,
    validate_offline_seed_target, OfflineSeedEvidence,
    OFFLINE_EVIDENCE_BYTES, OFFLINE_SEED_BYTES, OFFLINE_SEED_FORMAT,
};

pub(super) async fn import(
    url: &str,
    pool: &PgPool,
    network: &str,
    instance: &str,
    path: &std::path::Path,
    endpoint: &str,
    expected: Option<&str>,
    apply: bool,
) -> Result<()> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(OFFLINE_SEED_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    let manifest = parse_offline_seed(&bytes, network, instance)?;
    let digest = tn12_indexer_core::blake2b_256(&bytes);
    ensure!(
        !apply || expected.is_some(),
        "--apply requires --expected-digest"
    );
    if let Some(expected) = expected {
        ensure!(
            hex::decode(expected)? == digest,
            "offline seed manifest digest mismatch"
        );
    }
    validate_offline_seed_target(&mut *pool.acquire().await?, &manifest.floor_hash).await?;
    let (floor_score,floor_time):(i64,i64)=sqlx::query_as("SELECT history_start_score,history_start_ms FROM shadow_v2.control WHERE active_plan IS NULL AND checkpoint_hash=history_start_hash AND checkpoint_score=history_start_score")
        .fetch_optional(pool).await?.context("offline seed requires no active plan at its floor")?;
    let mut source = ShadowSource::connect(endpoint, network).await?;
    let anchor = source
        .verify_offline_seed_outputs(
            &ChainAnchor {
                network: network.into(),
                block_hash: manifest.floor_hash.clone(),
                blue_score: u64::try_from(floor_score)?,
            },
            &manifest.outputs,
        )
        .await?;
    ensure!(
        anchor["time"].as_i64() == Some(floor_time),
        "offline seed floor time mismatch"
    );
    println!(
        "{}",
        serde_json::json!({"mode":if apply {"apply"} else {"preview"},"manifestDigest":hex::encode(digest),"applied":false,"outputs":manifest.outputs.len(),"historyComplete":false,"currentStateComplete":false,"dependencyClosureVerified":false})
    );
    if !apply {
        return Ok(());
    }
    let evidence = serde_json::to_value(OfflineSeedEvidence {
        format: OFFLINE_SEED_FORMAT.into(),
        manifest_text: String::from_utf8(bytes)?,
        file_digest: hex::encode(digest),
        anchor,
        checkpoint: serde_json::json!({"hash":manifest.floor_hash,"score":floor_score}),
    })?;
    ensure!(
        serde_json::to_vec(&evidence)?.len() <= OFFLINE_EVIDENCE_BYTES,
        "offline seed evidence exceeds byte budget"
    );
    let mut tx = pool.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(format!("offline-current-seed-{}", std::process::id()))
        .fetch_one(&mut *tx)
        .await?;
    record_offline_seed_source_validation(
        &mut tx, epoch, &manifest.floor_hash, floor_score, floor_time,
    ).await?;
    let install: bool = sqlx::query_scalar(
        "SELECT to_regprocedure('shadow_v2.begin_offline_current_seed(bigint,jsonb)') IS NULL",
    )
    .fetch_one(&mut *tx)
    .await?;
    if install {
        sqlx::raw_sql(shadow::OFFLINE_CURRENT_SEED_MIGRATION)
            .execute(&mut *tx)
            .await?;
    }
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
        .bind(epoch)
        .bind(evidence)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    apply_plan(url, pool, network, epoch, plan, Some(endpoint)).await?;
    println!(
        "{}",
        serde_json::json!({"status":"published","applied":true,"planId":plan,"manifestDigest":hex::encode(digest),"historyComplete":false,"currentStateComplete":false})
    );
    Ok(())
}

/// Called with the exact control ownership row locked, including sealed resume.
pub(super) async fn verify_stored(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    network: &str,
    plan: i64,
    evidence: &Value,
    base: &[u8],
    score: i64,
    endpoint: Option<&str>,
) -> Result<()> {
    let endpoint = endpoint.context("offline seed resume requires live node verification")?;
    let instance: String = sqlx::query_scalar("SELECT instance_id::text FROM shadow_v2.identity")
        .fetch_one(&mut **tx)
        .await?;
    let (manifest, stored) = parse_offline_evidence(evidence, network, &instance)?;
    ensure!(
        manifest.floor_hash == hex::encode(base)
            && stored.checkpoint["score"].as_i64() == Some(score),
        "offline seed plan checkpoint mismatch"
    );
    let (floor_score,floor_time,cursor):(i64,i64,i64)=sqlx::query_as("SELECT c.history_start_score,c.history_start_ms,p.cursor FROM shadow_v2.control c JOIN shadow_v2.plans p ON p.id=c.active_plan WHERE c.active_plan=$1 AND c.checkpoint_hash=$2 AND c.history_start_hash=$2 AND c.checkpoint_score=$3 AND c.history_start_score=$3 AND c.source_validated AND c.seed_manifest->>'format'='tn10-fresh-dev/1' AND p.offline_current_seed AND p.step_count=1 AND p.base_hash=p.target_hash")
        .bind(plan).bind(base).bind(score).fetch_optional(&mut **tx).await?.context("offline seed no longer matches unchanged fresh DEV floor")?;
    if cursor == 0 {
        validate_offline_seed_target(&mut **tx, &manifest.floor_hash).await?;
    }
    let mut source = ShadowSource::connect(endpoint, network).await?;
    let anchor = source
        .verify_offline_seed_outputs(
            &ChainAnchor {
                network: network.into(),
                block_hash: manifest.floor_hash.clone(),
                blue_score: u64::try_from(floor_score)?,
            },
            &manifest.outputs,
        )
        .await?;
    ensure!(
        anchor == stored.anchor && anchor["time"].as_i64() == Some(floor_time),
        "offline seed live floor differs from stored evidence"
    );
    sqlx::query("UPDATE shadow_v2.control SET source_checked_at=clock_timestamp(),heartbeat_at=clock_timestamp() WHERE active_plan=$1").bind(plan).execute(&mut **tx).await?;
    Ok(())
}
