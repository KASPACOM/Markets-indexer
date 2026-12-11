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
        anchor: &Value,
    ) -> Result<(i64, i64)> {
        let mut conn = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut conn).await?;
        let format: i32 = sqlx::query_scalar("SELECT format_version FROM shadow_v2.identity")
            .fetch_one(&mut *conn)
            .await?;
        anyhow::ensure!(
            matches!(format, 1 | 2),
            "direct sync requires canonical format 1 or 2"
        );
        let validated:bool=sqlx::query_scalar("SELECT source_validated AND checkpoint_hash IS NOT NULL AND seed_manifest IS NOT NULL FROM shadow_v2.control").fetch_one(&mut *conn).await?;
        anyhow::ensure!(validated, "direct sync requires admitted source state");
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
        anyhow::ensure!(
            anchor["hash"].as_str() == body.accepting_block_hash.as_deref()
                && anchor["score"].as_u64() == body.accepting_block_blue_score
                && anchor["time"].as_u64() == body.accepting_block_time,
            "direct anchor mismatch"
        );
        let conflict:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d CROSS JOIN LATERAL jsonb_array_elements(d.identity->'inputs') old_input CROSS JOIN jsonb_array_elements($2::jsonb->'inputs') new_input WHERE d.txid<>$1 AND old_input->>0=new_input->>0 AND old_input->>1=new_input->>1)")
            .bind(hex::decode(&body.transaction_id)?).bind(body.recovery_identity()).fetch_one(&mut *conn).await?;
        anyhow::ensure!(
            !conflict,
            "direct sync awaits conflicting ahead acceptance reconciliation"
        );
        let mut evidence = serde_json::to_value(body)?;
        evidence["_direct_sync"] = Value::Bool(true);
        // Each format retains its own completion protocol. Admission, evidence
        // and decode effects remain one rollback boundary in either format.
        let admission = if format == 2 {
            "SELECT shadow_v2.begin_canonical($1,$2,$2,$3,$4)"
        } else {
            "SELECT shadow_v2.begin_plan($1,$2,$2,$3,ARRAY['ingestor','projection'],$4)"
        };
        let plan: i64 = sqlx::query_scalar(admission)
        .bind(epoch)
        .bind(hash)
        .bind(score)
        .bind(serde_json::json!([{"kind":"anchor","evidence":anchor},{"kind":"apply","evidence":evidence}]))
        .fetch_one(&mut *conn)
        .await?;
        self.apply_shadow_step_in(&mut conn, epoch, plan, 0).await?;
        self.apply_shadow_step_in(&mut conn, epoch, plan, 1).await?;
        let pending:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE txid=$1 AND status='pending')")
            .bind(hex::decode(&body.transaction_id)?).fetch_one(&mut *conn).await?;
        anyhow::ensure!(!pending, "direct sync decoding pending");
        if format == 2 {
            // Immutable action publication shares admission's effects/undo
            // commit. Readers also require this exact plan's completion and a
            // current reorg-fenced node proof. No mutable state is certified.
            let actions = serde_json::to_value(
                crate::repo::actions_by_txid_on(&mut conn, &body.transaction_id).await?,
            )?;
            let id = hex::decode(&body.transaction_id)?;
            let bytes = serde_json::to_vec(&actions)?.len();
            anyhow::ensure!(
                bytes <= 262144,
                "direct action publication byte budget exceeded"
            );
            // Keep ahead obligations separately. Evict old absorbed receipts
            // only when the bounded publication store needs space.
            sqlx::query("DELETE FROM shadow_v2.direct_publications p WHERE p.txid IN (SELECT p.txid FROM shadow_v2.direct_publications p WHERE NOT EXISTS(SELECT 1 FROM shadow_v2.direct_sync d WHERE d.txid=p.txid) ORDER BY p.published_at,p.txid LIMIT CASE WHEN (SELECT count(*) FROM shadow_v2.direct_publications)>=1024 OR (SELECT coalesce(sum(octet_length(actions::text)),0) FROM shadow_v2.direct_publications)+$1>67108864 THEN 1024 ELSE 0 END)")
                .bind(i64::try_from(bytes)?).execute(&mut *conn).await?;
            sqlx::query("INSERT INTO shadow_v2.direct_publications(txid,block_hash,plan_id,actions) VALUES($1,$2,$3,$4) ON CONFLICT(txid) DO UPDATE SET block_hash=excluded.block_hash,plan_id=excluded.plan_id,actions=excluded.actions,published_at=clock_timestamp()")
                .bind(id).bind(hex::decode(body.accepting_block_hash.as_ref().unwrap())?).bind(plan).bind(actions).execute(&mut *conn).await?;
        }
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

    pub(super) async fn forget_shadow_direct_block(
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        hash: &[u8],
    ) -> Result<()> {
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('shadow_v2.direct_sync') IS NOT NULL")
                .fetch_one(&mut **conn)
                .await?;
        if installed {
            sqlx::query("DELETE FROM shadow_v2.direct_sync WHERE block_hash=$1")
                .bind(hash)
                .execute(&mut **conn)
                .await?;
        }
        Ok(())
    }
}
