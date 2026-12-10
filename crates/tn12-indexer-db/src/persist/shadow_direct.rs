//! Legacy direct persistence inside the V2 ownership and undo boundary.
use super::*;

const DECODER: &str = include_str!("../../../../decoder-compatibility.txt");

impl PgPersister {
    /// Admission and the first effect commit are one transaction. Invalid input
    /// cannot strand an active recovery plan and stop the historical scanner.
    pub async fn admit_shadow_direct(
        &self,
        owner: &str,
        body: &RestTransaction,
    ) -> Result<(i64, i64)> {
        let mut conn = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut conn).await?;
        let format: i32 = sqlx::query_scalar("SELECT format_version FROM shadow_v2.identity")
            .fetch_one(&mut *conn)
            .await?;
        anyhow::ensure!(format == 1, "direct sync requires the format-1 publisher");
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
            .bind(owner)
            .fetch_one(&mut *conn)
            .await?;
        let (hash, score): (Vec<u8>, i64) =
            sqlx::query_as("SELECT checkpoint_hash,checkpoint_score FROM shadow_v2.control")
                .fetch_one(&mut *conn)
                .await?;
        anyhow::ensure!(
            body.is_accepted
                && body
                    .accepting_block_blue_score
                    .is_some_and(|s| s > score as u64),
            "direct sync needs accepted evidence ahead of the checkpoint"
        );
        anyhow::ensure!(
            shadow_identity::missing_parent(&mut conn, body)
                .await?
                .is_none()
                && !shadow_identity::pending_raw_dependency(&mut conn, body).await?,
            "direct sync covenant dependency pending"
        );
        let mut evidence = serde_json::to_value(body)?;
        evidence["_direct_sync"] = Value::Bool(true);
        let plan: i64 = sqlx::query_scalar(
            "SELECT shadow_v2.begin_plan($1,$2,$2,$3,ARRAY['ingestor','projection'],$4)",
        )
        .bind(epoch)
        .bind(hash)
        .bind(score)
        .bind(serde_json::json!([{"kind":"apply","evidence":evidence}]))
        .fetch_one(&mut *conn)
        .await?;
        self.apply_shadow_step_in(&mut conn, epoch, plan, 0).await?;
        let pending:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE txid=$1 AND status='pending')")
            .bind(hex::decode(&body.transaction_id)?).fetch_one(&mut *conn).await?;
        anyhow::ensure!(!pending, "direct sync decoding pending");
        conn.commit().await?;
        Ok((epoch, plan))
    }

    pub(super) async fn shadow_direct_repeat(
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        body: &RestTransaction,
    ) -> Result<bool> {
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL")
                .fetch_one(&mut **conn)
                .await?;
        if !installed {
            return Ok(false);
        }
        let stored: Option<(Vec<u8>, Value, String)> = sqlx::query_as(
            "SELECT block_hash,identity,decoder FROM shadow_v2.direct_sync WHERE txid=$1",
        )
        .bind(hex::decode(&body.transaction_id)?)
        .fetch_optional(&mut **conn)
        .await?;
        let Some((hash, identity, decoder)) = stored else {
            return Ok(false);
        };
        anyhow::ensure!(
            hash == hex::decode(
                body.accepting_block_hash
                    .as_deref()
                    .context("missing acceptance")?
            )? && identity == body.recovery_identity()
                && decoder == DECODER.trim(),
            "direct sync replay identity mismatch"
        );
        let complete:bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE txid=$1 AND status='pending') AND EXISTS(SELECT 1 FROM blocks WHERE hash=$2 AND is_chain_block)")
            .bind(hex::decode(&body.transaction_id)?).bind(hash).fetch_one(&mut **conn).await?;
        Ok(complete)
    }

    pub(super) async fn remember_shadow_direct(
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        plan: i64,
        body: &RestTransaction,
    ) -> Result<()> {
        sqlx::query("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(txid) DO NOTHING")
            .bind(hex::decode(&body.transaction_id)?).bind(hex::decode(body.accepting_block_hash.as_deref().context("missing acceptance")?)?)
            .bind(i64::try_from(body.accepting_block_blue_score.context("missing score")?)?).bind(body.recovery_identity())
            .bind(DECODER.trim()).bind(plan).execute(&mut **conn).await?;
        Ok(())
    }

    /// A rewind plan names all outstanding blocks in reverse acceptance order.
    /// No historical checkpoint movement or request expiry can erase this duty.
    pub(super) async fn rewind_shadow_direct(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        evidence: &Value,
    ) -> Result<()> {
        let hashes = evidence["hashes"]
            .as_array()
            .context("direct rewind lacks hashes")?;
        anyhow::ensure!(hashes.len() <= 128, "direct rewind block budget exceeded");
        for hash in hashes {
            let hash = hex::decode(hash.as_str().context("invalid rewind hash")?)?;
            let tracked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.block_hash=$1)").bind(&hash).fetch_one(&mut **conn).await?;
            anyhow::ensure!(tracked, "direct rewind requires retained ahead evidence");
            Self::record_rest_removals(conn, std::slice::from_ref(&hash)).await?;
            Self::invalidate_historical_acceptance_targets(conn, std::slice::from_ref(&hash))
                .await?;
            self.revert_block_tx(conn, &hash).await?;
            Self::retire_removed_acceptance_replacements(conn, std::slice::from_ref(&hash)).await?;
            sqlx::query("DELETE FROM shadow_v2.direct_sync WHERE block_hash=$1")
                .bind(hash)
                .execute(&mut **conn)
                .await?;
        }
        Ok(())
    }
}
