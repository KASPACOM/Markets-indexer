//! Independent preparation, with corrections admitted only by the canonical owner.
use super::*;

/// Retained canonical ingestion is the historical acceptance proof. Old node
/// headers may be pruned. A later removal retires the receipt until reacceptance.
pub(super) async fn retained_acceptance(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<bool> {
    let id = hex::decode(&body.transaction_id)?;
    let block = hex::decode(
        body.accepting_block_hash
            .as_deref()
            .context("history acceptance hash missing")?,
    )?;
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events a \
         JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block \
         WHERE a.txid=$1 AND a.block_hash=$2 AND a.kind='accepted' \
         AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r \
         WHERE r.block_hash=a.block_hash AND r.kind='removed' \
         AND (r.plan_id,r.cursor)>(a.plan_id,a.cursor)))",
    )
    .bind(id)
    .bind(block)
    .fetch_one(conn)
    .await?)
}

/// Snapshot only the bounded read/write set, not the global checkpoint revision.
/// A newer spend is a conflict even when preparation already observed it.
async fn affected(conn: &mut sqlx::PgConnection, raw: &Value) -> Result<Value> {
    let mut body: RestTransaction = serde_json::from_value(raw.clone())?;
    body.normalize_missing_output_indexes();
    anyhow::ensure!(
        body.inputs.len() <= 256 && body.outputs.len() <= 32,
        "history oversized: input frontier exceeds 256 or mutation outputs exceed 32"
    );
    let spent = shadow_history_spends::witnesses(conn, &body).await?;
    let mut keys = std::collections::BTreeSet::new();
    for input in &body.inputs {
        keys.insert((
            hex::decode(&input.previous_outpoint_hash)?,
            input.previous_outpoint_index.parse::<i32>()?,
        ));
    }
    let id = hex::decode(&body.transaction_id)?;
    for output in &body.outputs {
        keys.insert((id.clone(), i32::try_from(output.index)?));
    }
    let mut rows = Vec::new();
    let mut families = std::collections::BTreeSet::new();
    // 32 is a read-page size, not a transaction rejection threshold. A single
    // repeatable-read snapshot covers every page; admission repeats all pages.
    let keys: Vec<_> = keys.into_iter().collect();
    let mut snapshot_bytes = 0usize;
    for page in keys.chunks(32) {
        let ids: Vec<_> = page.iter().map(|(id, _)| id.clone()).collect();
        let vouts: Vec<_> = page.iter().map(|(_, vout)| *vout).collect();
        let page_rows: Vec<(Vec<u8>, i32, Option<Value>)> = sqlx::query_as(
            "SELECT k.txid,k.vout,CASE WHEN u.txid IS NULL THEN NULL ELSE to_jsonb(u) END \
             FROM unnest($1::bytea[],$2::integer[]) WITH ORDINALITY AS k(txid,vout,position) \
             LEFT JOIN covenant_utxos u ON u.txid=k.txid AND u.vout=k.vout ORDER BY k.position",
        )
        .bind(ids)
        .bind(vouts)
        .fetch_all(&mut *conn)
        .await?;
        for (txid, vout, row) in page_rows {
            if let Some(ref row) = row {
                let spent_by = row["spent_by_txid"].as_str();
                anyhow::ensure!(
                    spent_by.is_none()
                        || (txid == id
                            && spent.as_array().unwrap().iter().any(|w| w["vout"].as_i64()
                                == Some(i64::from(vout))
                                && row["spent_by_txid"].as_str()
                                    == Some(
                                        format!("\\x{}", w["txid"].as_str().unwrap()).as_str()
                                    )
                                && row["spent_block"].as_str()
                                    == Some(
                                        format!("\\x{}", w["block"].as_str().unwrap()).as_str()
                                    )))
                        || (txid != id
                            && spent_by == Some(format!("\\x{}", body.transaction_id).as_str())),
                    "history integrity: newer spend conflicts with repair"
                );
                if let Some(family) = row["covenant_id"].as_str() {
                    families.insert(family.to_owned());
                }
            }
            let entry = serde_json::json!({"txid":hex::encode(txid),"vout":vout,"row":row});
            snapshot_bytes = snapshot_bytes.saturating_add(serde_json::to_vec(&entry)?.len());
            anyhow::ensure!(
                snapshot_bytes <= 2 * 1024 * 1024,
                "history oversized: affected state exceeds proof budget"
            );
            rows.push(entry);
        }
    }
    for output in &body.outputs {
        if let Some(family) = output.canonical_covenant_id() {
            families.insert(format!("\\x{}", hex::encode(hex::decode(family)?)));
        }
    }
    let mut hydrated = body.clone();
    shadow_funding::hydrate(conn, &mut hydrated, None).await?;
    if let Some((inputs, _)) = shadow_history_inputs::collect(conn, &mut hydrated).await? {
        families.extend(inputs.values().map(|p| format!("\\x{}", hex::encode(&p.family))));
    }
    let mut metadata = Vec::new();
    for family in families {
        let row: Option<Value> =
            sqlx::query_scalar("SELECT to_jsonb(c) FROM covenants c WHERE covenant_id=$1")
                .bind(hex::decode(family.trim_start_matches("\\x"))?)
                .fetch_optional(&mut *conn)
                .await?;
        metadata.push(serde_json::json!({"id":family,"row":row}));
    }
    let value = serde_json::json!({"outpoints":rows,"families":metadata,"spentOutputs":spent});
    anyhow::ensure!(
        serde_json::to_vec(&value)?.len() <= 2 * 1024 * 1024,
        "history oversized: affected state exceeds proof budget"
    );
    Ok(value)
}

impl PgPersister {
    /// A read-only consistent snapshot. This works with the restricted worker role.
    pub async fn prepare_history_job(
        &self,
        sequence: i64,
        decoder: &str,
    ) -> Result<Option<(Value, Value, i64)>> {
        anyhow::ensure!(
            decoder == tn12_indexer_decoder::revision(),
            "history decoder revision mismatch"
        );
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let candidate: Option<(String,Value)> = sqlx::query_as("SELECT encode(d.txid,'hex'),d.raw_transaction FROM indexer_deferred_decodes d CROSS JOIN shadow_v2.control c WHERE d.sequence=$1 AND d.status='pending' AND d.reason LIKE 'identity_dependency:%' AND d.blue_score<=c.checkpoint_score-1000")
            .bind(sequence).fetch_optional(&mut *tx).await?;
        let Some((id, raw)) = candidate else {
            return Ok(None);
        };
        if !retained_acceptance(&mut tx, &serde_json::from_value(raw.clone())?).await? {
            return Ok(None);
        }
        // Bound before looking up parents or running decoder classification.
        let snapshot = affected(&mut tx, &raw).await?;
        let evidence = self.preview_shadow_identity_repair_in(&mut tx, &id, true).await?;
        let Some(mut evidence) = evidence else {
            return Ok(None);
        };
        evidence["evidence"]["spentOutputs"] = snapshot["spentOutputs"].clone();
        let epoch: i64 = sqlx::query_scalar("SELECT reorg_epoch FROM shadow_v2.serving")
            .fetch_one(&mut *tx)
            .await?;
        anyhow::ensure!(
            serde_json::to_vec(&evidence)?.len() + serde_json::to_vec(&snapshot)?.len()
                <= 2 * 1024 * 1024,
            "history oversized: proof exceeds 2 MiB"
        );
        tx.rollback().await?;
        Ok(Some((evidence, snapshot, epoch)))
    }

    /// Starts and applies one correction inside the caller's transaction. The
    /// caller must verify publication, finish it and commit, or roll back all of it.
    pub async fn apply_history_job_in(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        job: i64,
        owner: &str,
    ) -> Result<Option<(i64, i64)>> {
        Self::set_persist_query_limits(tx).await?;
        // Contention is admission pressure, not a failed repair. A normal API
        // reader or preparation worker must not consume this job's retry budget.
        let history_available: Option<bool> = sqlx::query_scalar(
            "SELECT true FROM shadow_v2.history_control WHERE singleton FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut **tx)
        .await?;
        if history_available.is_none() {
            return Ok(None);
        }
        let receipt: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM shadow_v2.history_receipts WHERE job_id=$1)",
        )
        .bind(job)
        .fetch_one(&mut **tx)
        .await?;
        if receipt {
            return Ok(None);
        }
        let row: Option<(i64,String,Vec<u8>,Vec<u8>,Value,Value,i64)> = sqlx::query_as("SELECT obligation_sequence,decoder_revision,txid,block_hash,evidence,affected,source_epoch FROM shadow_v2.history_jobs WHERE id=$1 AND state='prepared' FOR UPDATE NOWAIT")
            .bind(job).fetch_optional(&mut **tx).await?;
        let Some((sequence, decoder, id, block, evidence, snapshot, source_epoch)) = row else {
            return Ok(None);
        };
        anyhow::ensure!(
            decoder == tn12_indexer_decoder::revision(),
            "history decoder revision mismatch"
        );
        let allowed: bool = sqlx::query_scalar("SELECT mode='apply' AND (last_commit_at IS NULL OR last_commit_at<clock_timestamp()-interval '1 second') FROM shadow_v2.history_control")
            .fetch_one(&mut **tx).await?;
        if !allowed {
            return Ok(None);
        }
        // A direct request may arrive during the asynchronous node check.
        // Serialize this final admission decision with canonical mutations, but
        // leave ownership and durable state unchanged when direct work is due.
        let canonical_available: Option<bool> =
            sqlx::query_scalar("SELECT true FROM shadow_v2.control FOR UPDATE SKIP LOCKED")
                .fetch_optional(&mut **tx)
                .await?;
        if canonical_available.is_none() {
            return Ok(None);
        }
        // request_tx_sync uses this transaction lock for admission. Hold it
        // through ownership acquisition so no request can slip past the check.
        let admission_available: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(1415074642,1)")
                .fetch_one(&mut **tx)
                .await?;
        if !admission_available {
            return Ok(None);
        }
        let direct_pending: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE expires_at>clock_timestamp())",
        ).fetch_one(&mut **tx).await?;
        if direct_pending {
            return Ok(None);
        }
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
            .bind(owner)
            .fetch_one(&mut **tx)
            .await?;
        let (hash, score, active): (Vec<u8>, i64, Option<i64>) = sqlx::query_as(
            "SELECT checkpoint_hash,checkpoint_score,active_plan FROM shadow_v2.control",
        )
        .fetch_one(&mut **tx)
        .await?;
        anyhow::ensure!(active.is_none(), "history canonical writer busy");
        let valid: bool = sqlx::query_scalar(
            "SELECT reorg_epoch=$1 AND NOT invalidation_pending FROM shadow_v2.serving",
        )
        .bind(source_epoch)
        .fetch_one(&mut **tx)
        .await?;
        anyhow::ensure!(valid, "history evidence changed: reorg epoch");
        let published: bool=sqlx::query_scalar("SELECT direct_sync_verified AND direct_verified_epoch=s.reorg_epoch AND direct_verified_at>=clock_timestamp()-interval '5 seconds' AND source_checked_at>=clock_timestamp()-interval '5 seconds' AND NOT s.invalidation_pending FROM shadow_v2.control c CROSS JOIN shadow_v2.serving s").fetch_one(&mut **tx).await?;
        anyhow::ensure!(
            published,
            "history evidence changed: source publication proof is not fresh"
        );
        let raw: Option<Value> = sqlx::query_scalar("SELECT d.raw_transaction FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block WHERE d.sequence=$1 AND d.txid=$2 AND d.block_hash=$3 AND d.status='pending' AND d.blue_score<=$4-1000 FOR UPDATE OF d")
            .bind(sequence).bind(&id).bind(&block).bind(score).fetch_optional(&mut **tx).await?;
        anyhow::ensure!(
            raw.as_ref() == Some(&evidence["evidence"]["body"]),
            "history evidence changed: retained acceptance"
        );
        anyhow::ensure!(
            retained_acceptance(
                &mut **tx,
                &serde_json::from_value(evidence["evidence"]["body"].clone())?
            )
            .await?,
            "history evidence changed: canonical acceptance receipt missing or removed"
        );
        anyhow::ensure!(
            affected(&mut **tx, &evidence["evidence"]["body"]).await? == snapshot,
            "history evidence changed: affected state"
        );
        let mut checked = self
            .preview_shadow_identity_repair_in(tx, &hex::encode(&id), true)
            .await?;
        if let Some(ref mut proof) = checked {
            proof["evidence"]["spentOutputs"] = snapshot["spentOutputs"].clone();
        }
        anyhow::ensure!(
            checked.as_ref() == Some(&evidence),
            "history evidence changed: dependency proof"
        );
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,$3,$4,$5)")
            .bind(epoch)
            .bind(hash)
            .bind(score)
            .bind(serde_json::json!([&evidence]))
            .bind(source_epoch)
            .fetch_one(&mut **tx)
            .await?;
        self.apply_shadow_step_in(tx, epoch, plan, 0).await?;
        let resolved: bool = sqlx::query_scalar("SELECT status='resolved' AND decoded_at_ms IS NOT NULL FROM indexer_deferred_decodes WHERE sequence=$1 AND txid=$2")
            .bind(sequence).bind(&id).fetch_one(&mut **tx).await?;
        anyhow::ensure!(
            resolved,
            "history unsupported: repair did not resolve obligation"
        );
        let body: RestTransaction = serde_json::from_value(evidence["evidence"]["body"].clone())?;
        let active: Vec<(i32,Vec<u8>,i64)> = sqlx::query_as("SELECT vout,script_pubkey,amount_sompi FROM covenant_utxos WHERE txid=$1 AND status='active'")
            .bind(&id).fetch_all(&mut **tx).await?;
        for (vout, script, amount) in active {
            anyhow::ensure!(
                body.outputs.iter().any(|o| o.index == vout as u64
                    && o.amount == amount as u64
                    && hex::decode(&o.script_public_key).ok().as_ref() == Some(&script)
                    && tn12_indexer_core::p2sh_script_hash(&script).is_some()),
                "history integrity: realized output outside verified scope"
            );
        }
        Ok(Some((epoch, plan)))
    }

    pub async fn finish_history_job_in(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        job: i64,
        epoch: i64,
        plan: i64,
    ) -> Result<()> {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
            .bind(epoch)
            .bind(plan)
            .execute(&mut **tx)
            .await?;
        sqlx::query(
            "SELECT shadow_v2.complete_canonical($1,$2,(SELECT revision FROM shadow_v2.control))",
        )
        .bind(epoch)
        .bind(plan)
        .execute(&mut **tx)
        .await?;
        let inserted=sqlx::query("INSERT INTO shadow_v2.history_receipts(job_id,plan_id,evidence_digest) SELECT id,$2,evidence_digest FROM shadow_v2.history_jobs WHERE id=$1 AND state='prepared'")
            .bind(job).bind(plan).execute(&mut **tx).await?.rows_affected();
        anyhow::ensure!(inserted == 1, "history receipt insertion count mismatch");
        sqlx::query("UPDATE shadow_v2.history_jobs SET state='complete',evidence=NULL,affected=NULL,updated_at=clock_timestamp(),last_error=NULL,error_kind=NULL WHERE id=$1")
            .bind(job).execute(&mut **tx).await?;
        sqlx::query("UPDATE shadow_v2.history_control SET last_commit_at=clock_timestamp(),last_commit_sequence=(SELECT max(sequence) FROM shadow_v2.completions),last_error=NULL")
            .execute(&mut **tx).await?;
        Ok(())
    }
}
