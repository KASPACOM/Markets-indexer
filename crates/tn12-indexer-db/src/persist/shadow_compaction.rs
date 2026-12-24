//! Opt-in, bounded retirement of fully-proven unrelated plain transport steps.
//!
//! The compact receipt is intentionally not a historical transaction body. It
//! preserves the canonical acceptance/digest and authenticated P2PK outputs for
//! future funding, while the migration blocks any reorg that would need the
//! retired body. Restoring an external archive is required before crossing that
//! boundary.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShadowEvidenceCompactionOptions {
    /// At most sixteen rows per transaction. Default is deliberately small.
    pub limit: u8,
    /// Retiring is opt-in. The default reports only eligibility and byte counts.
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
        if options.apply {
            // This transaction-local marker is deliberately absent by default.
            // The SQL function refuses an apply without it as a second guard.
            sqlx::query("SELECT set_config('shadow_v2.enable_unrelated_evidence_compaction','1',true)")
                .execute(&mut *tx)
                .await?;
        }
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
