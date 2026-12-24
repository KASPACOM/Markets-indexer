//! Bounded, non-destructive sampling of unrelated plain transport evidence.
//!
//! A digest and authenticated P2PK facts cannot restore a historical body or
//! block undo. Apply is therefore hard-disabled until a verified external
//! archive restore path exists.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShadowEvidenceCompactionOptions {
    /// At most sixteen rows per transaction. Default is deliberately small.
    pub limit: u8,
    /// Reserved for a future archive-backed implementation. This is rejected.
    pub apply: bool,
}

impl Default for ShadowEvidenceCompactionOptions {
    fn default() -> Self {
        Self {
            limit: 16,
            apply: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShadowEvidenceCompactionReport {
    pub status: String,
    pub apply: bool,
    pub limit: i64,
    pub scan_limit: i64,
    pub eligible: i64,
    pub retired: i64,
    pub logical_bytes: i64,
    pub archive_bytes: i64,
    pub estimated_reclaimable_bytes: i64,
}

impl PgPersister {
    /// The optional migration must be installed explicitly on an isolated
    /// database. Nothing in normal ingestion calls this method.
    pub async fn compact_shadow_unrelated_evidence(
        &self,
        options: ShadowEvidenceCompactionOptions,
    ) -> Result<ShadowEvidenceCompactionReport> {
        anyhow::ensure!(
            (1..=16).contains(&options.limit),
            "compaction limit must be 1..16"
        );
        anyhow::ensure!(
            !options.apply,
            "unrelated evidence compaction apply is hard-disabled: no verified restore path"
        );
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regclass('shadow_v2.unrelated_evidence_compactions') IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await?;
        anyhow::ensure!(
            installed,
            "unrelated evidence compaction migration is not installed"
        );
        let mut tx = self.pool.begin().await?;
        // Cleanup must yield instead of holding a writer or reader hostage.
        sqlx::query(
            "SELECT set_config('lock_timeout','1s',true), \
                    set_config('statement_timeout','5s',true)",
        )
        .execute(&mut *tx)
        .await?;
        let report: Value = sqlx::query_scalar(
            "SELECT shadow_v2.compact_unrelated_evidence($1,$2)",
        )
        .bind(i32::from(options.limit))
        .bind(options.apply)
        .fetch_one(&mut *tx)
        .await?;
        let report = serde_json::from_value(report)?;
        tx.commit().await?;
        Ok(report)
    }
}
