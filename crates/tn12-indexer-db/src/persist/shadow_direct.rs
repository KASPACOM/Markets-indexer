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
        self.acquire_persist_writer_lock(&mut conn).await?;
        Self::check_direct_stored_prevouts(&mut conn, body, anchor).await?;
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
            sqlx::query("SELECT shadow_v2.publish_direct_actions($1,$2,$3,$4)")
                .bind(hex::decode(&body.transaction_id)?)
                .bind(hex::decode(body.accepting_block_hash.as_ref().unwrap())?)
                .bind(plan)
                .bind(actions)
                .execute(&mut *conn)
                .await?;
        }
        conn.commit().await?;
        Ok((epoch, plan))
    }

    async fn check_direct_stored_prevouts(
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        body: &RestTransaction,
        anchor: &Value,
    ) -> Result<()> {
        let Some(proofs) = anchor.get("direct_stored_prevouts") else { return Ok(()) };
        let proofs = proofs.as_array().context("invalid retained direct input proofs")?;
        anyhow::ensure!(proofs.len() <= 32 && serde_json::to_vec(proofs)?.len() <= 4 * 1024 * 1024,
            "retained direct input proof budget exceeded");
        let mut seen = HashSet::new();
        for proof in proofs {
            let txid = proof["txid"].as_str().context("retained input lacks txid")?;
            let vout = i32::try_from(proof["vout"].as_u64().context("retained input lacks vout")?)?;
            let amount = proof["amount"].as_u64().context("retained input lacks amount")?;
            let script = proof["script"].as_str().context("retained input lacks script")?;
            let address = proof["address"].as_str().context("retained input lacks address")?;
            let id = hex::decode(txid)?;
            let created = hex::decode(proof["created_block"].as_str().context("retained input lacks block")?)?;
            let covenant = hex::decode(proof["covenant_id"].as_str().context("retained input lacks covenant")?)?;
            anyhow::ensure!(id.len() == 32 && created.len() == 32 && covenant.len() == 32
                && seen.insert((id.clone(), vout)), "invalid or duplicate retained direct input");
            let input = body.inputs.iter().find(|i| i.previous_outpoint_hash == txid
                && i.previous_outpoint_index.parse::<i32>().ok() == Some(vout))
                .context("retained proof is not a child input")?;
            anyhow::ensure!(input.previous_outpoint_amount == Some(amount)
                && input.previous_outpoint_script.as_deref() == Some(script)
                && input.previous_outpoint_address.as_deref() == Some(address),
                "retained direct input metadata changed");
            let valid: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block \
                 WHERE u.txid=$1 AND u.vout=$2 AND u.status='active' AND u.spent_block IS NULL \
                 AND u.spent_by_txid IS NULL AND b.is_chain_block AND u.created_block=$3 \
                 AND u.covenant_id=$4 AND u.amount_sompi=$5 AND u.script_pubkey=$6 AND u.address=$7)",
            ).bind(id).bind(vout).bind(created).bind(covenant).bind(i64::try_from(amount)?)
                .bind(hex::decode(script)?).bind(address).fetch_one(&mut **conn).await?;
            anyhow::ensure!(valid, "retained direct input changed since preparation");
        }
        Ok(())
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
