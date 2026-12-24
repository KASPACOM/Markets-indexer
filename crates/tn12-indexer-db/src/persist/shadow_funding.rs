//! Funding metadata comes from retained canonical bodies, never an inferred UTXO.
use super::*;

/// A pending identity repair remains pending until canonical replay proves it.
/// Scheduling is deliberately separate from semantic status so incomplete API
/// results cannot be mistaken for verified state.
#[derive(Debug)]
pub enum ShadowIdentityRepairReadiness {
    Ready(Value),
    Retry { reason: &'static str },
    PrunedEvidence { reason: &'static str },
}

fn plain(output: &RestTxOutput) -> bool {
    if output.canonical_covenant_id().is_some() || output.covenant_authorizing_input().is_some() {
        return false;
    }
    let Ok(script) = hex::decode(&output.script_public_key) else {
        return false;
    };
    matches!(script.as_slice(), [0x20, .., 0xac] if script.len() == 34)
        || matches!(script.as_slice(), [0x21, .., 0xab] if script.len() == 35)
}

async fn retained_parent(conn: &mut sqlx::PgConnection, id: &str) -> Result<Option<Value>> {
    Ok(sqlx::query_scalar("SELECT s.evidence FROM shadow_v2.acceptance_events a JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block WHERE a.txid=$1 AND a.kind='accepted' AND s.kind='apply' ORDER BY a.plan_id DESC,a.cursor DESC LIMIT 1")
        .bind(hex::decode(id)?).fetch_optional(conn).await?)
}

/// An immutable acceptance receipt with no remaining matching step is distinct
/// from a parent that has simply not arrived yet. Retention is optional in
/// isolated deployments, so its schema is probed rather than assumed.
async fn parent_evidence_pruned(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<bool> {
    let parents: Vec<Vec<u8>> = body
        .inputs
        .iter()
        .filter(|input| body.needs_input_identity(input))
        .map(|input| hex::decode(&input.previous_outpoint_hash))
        .collect::<std::result::Result<_, _>>()?;
    // A current fact is a durable replacement for this one P2PK output, not
    // for its transaction body. Retained evidence remains authoritative when
    // present; an absent/mismatched fact leaves the existing pruned result.
    let facts = shadow_plain::authenticated_plain_output_facts(conn, &parents).await?;
    for input in &body.inputs {
        if !body.needs_input_identity(input) {
            continue;
        }
        // Reacceptance may retain a newer canonical body after an older plan's
        // step was retired. That is recoverable evidence, never a permanent
        // parking condition.
        if retained_parent(conn, &input.previous_outpoint_hash)
            .await?
            .is_some()
        {
            continue;
        }
        let parent = hex::decode(&input.previous_outpoint_hash)?;
        let vout = input.previous_outpoint_index.parse::<i32>()?;
        if facts.contains_key(&(parent.clone(), vout)) {
            continue;
        }
        let pruned: bool = sqlx::query_scalar(
            "SELECT to_regclass('shadow_v2.retention_floor') IS NOT NULL \
             AND EXISTS(SELECT 1 FROM shadow_v2.acceptance_events a \
                 JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block \
                 WHERE a.txid=$1 AND a.kind='accepted') \
             AND NOT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events a \
                 JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor \
                 JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block \
                 WHERE a.txid=$1 AND a.kind='accepted' AND s.kind='apply')",
        )
        .bind(parent)
        .fetch_one(&mut *conn)
        .await?;
        if pruned {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The proof retains the whole accepted parent body even if unrelated transport
/// retention later retires its original step. No parent output becomes state.
pub(super) async fn hydrate(
    conn: &mut sqlx::PgConnection,
    body: &mut RestTransaction,
    supplied: Option<&Value>,
) -> Result<Vec<Value>> {
    anyhow::ensure!(
        body.inputs.len() <= 256,
        "repair input lookup budget exceeded"
    );
    let needs: Vec<bool> = body
        .inputs
        .iter()
        .map(|i| body.needs_input_identity(i))
        .collect();
    let parents: Vec<Vec<u8>> = body
        .inputs
        .iter()
        .zip(&needs)
        .filter(|(_, needed)| **needed)
        .map(|(input, _)| hex::decode(&input.previous_outpoint_hash))
        .collect::<std::result::Result<_, _>>()?;
    let facts = shadow_plain::authenticated_plain_output_facts(conn, &parents).await?;
    let mut proofs = Vec::new();
    for (input, needed) in body.inputs.iter_mut().zip(needs) {
        if !needed {
            continue;
        }
        let parent = retained_parent(&mut *conn, &input.previous_outpoint_hash).await?;
        let Some(parent) = parent else {
            let id = hex::decode(&input.previous_outpoint_hash)?;
            let vout = input.previous_outpoint_index.parse::<i32>()?;
            if let Some(fact) = facts.get(&(id, vout)) {
                shadow_plain::hydrate_input_from_authenticated_plain_output(input, fact)?;
            }
            continue;
        };
        let proof: RestTransaction = serde_json::from_value(parent.clone())?;
        anyhow::ensure!(
            proof.is_accepted
                && proof
                    .transaction_id
                    .eq_ignore_ascii_case(&input.previous_outpoint_hash),
            "funding parent identity mismatch"
        );
        let index = input.previous_outpoint_index.parse::<u64>()?;
        let Some(output) = proof.outputs.iter().find(|o| o.index == index) else {
            anyhow::bail!("funding output index is absent")
        };
        if !plain(output) {
            continue;
        }
        if let Some(supplied) = supplied {
            let entries = supplied
                .as_array()
                .context("funding proof must be an array")?;
            anyhow::ensure!(
                entries.iter().any(|e| e == &parent),
                "funding proof changed since admission"
            );
        }
        if let Some(script) = input.previous_outpoint_script.as_deref() {
            anyhow::ensure!(
                hex::decode(script.strip_prefix("0000").unwrap_or(script))?
                    == hex::decode(&output.script_public_key)?,
                "funding input script conflicts with canonical parent"
            );
        }
        anyhow::ensure!(
            input
                .previous_outpoint_amount
                .is_none_or(|a| a == output.amount),
            "funding input amount conflicts with canonical parent"
        );
        if let (Some(a), Some(b)) = (
            &input.previous_outpoint_address,
            &output.script_public_key_address,
        ) {
            anyhow::ensure!(
                a == b,
                "funding input address conflicts with canonical parent"
            );
        }
        input.previous_outpoint_script = Some(output.script_public_key.clone());
        input.previous_outpoint_amount = Some(output.amount);
        input.previous_outpoint_address = output.script_public_key_address.clone();
        if !proofs.contains(&parent) {
            proofs.push(parent);
        }
        anyhow::ensure!(
            proofs.len() <= 32 && serde_json::to_vec(&proofs)?.len() <= 2 * 1024 * 1024,
            "funding proof exceeds bounded evidence budget"
        );
    }
    Ok(proofs)
}

impl PgPersister {
    /// Bounded scan cursor skips ineligible roots without starving later work.
    pub async fn shadow_identity_repair_candidates(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>> {
        anyhow::ensure!(
            (1..=32).contains(&limit),
            "repair candidate limit must be 1..32"
        );
        Ok(sqlx::query_as("SELECT d.sequence,encode(d.txid,'hex') FROM indexer_deferred_decodes d LEFT JOIN shadow_v2.identity_repair_schedule s ON s.deferred_sequence=d.sequence AND s.txid=d.txid AND s.block_hash=d.block_hash AND s.evidence_digest=pg_catalog.sha256(convert_to(d.raw_transaction::text,'UTF8')) AND s.evidence=d.raw_transaction WHERE d.status='pending' AND d.reason LIKE 'identity_dependency:%' AND (d.last_attempt_revision IS DISTINCT FROM $3 OR d.next_retry_at_ms<=(extract(epoch FROM clock_timestamp())*1000)::bigint) AND s.pruned_at_ms IS NULL AND (s.next_retry_at_ms IS NULL OR s.last_attempt_revision IS DISTINCT FROM $3 OR (s.attempts<12 AND s.next_retry_at_ms<=(extract(epoch FROM clock_timestamp())*1000)::bigint)) AND d.sequence>$1 AND d.blue_score<=(SELECT checkpoint_score-1000 FROM shadow_v2.control WHERE active_plan IS NULL) ORDER BY d.sequence LIMIT $2")
            .bind(after).bind(i64::try_from(limit)?).bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision())).fetch_all(&self.pool).await?)
    }

    /// Existing inline repair selection, retained for the unchanged runtime path.
    pub async fn legacy_shadow_identity_repair_candidates(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>> {
        anyhow::ensure!(
            (1..=32).contains(&limit),
            "repair candidate limit must be 1..32"
        );
        Ok(sqlx::query_as("SELECT sequence,encode(txid,'hex') FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%' AND next_retry_at_ms<=(extract(epoch FROM clock_timestamp())*1000)::bigint AND last_attempt_revision IS DISTINCT FROM $3 AND sequence>$1 AND blue_score<=(SELECT checkpoint_score-1000 FROM shadow_v2.control WHERE active_plan IS NULL) ORDER BY sequence LIMIT $2")
            .bind(after).bind(i64::try_from(limit)?).bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision())).fetch_all(&self.pool).await?)
    }

    pub async fn record_shadow_identity_repair_retry(
        &self,
        sequence: i64,
        reason: &str,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        // Scheduler writes must not pin the repair loop behind another worker.
        sqlx::query("SELECT set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)")
            .execute(&mut *tx).await?;
        let changed = sqlx::query_scalar::<_, bool>(
            "INSERT INTO shadow_v2.identity_repair_schedule AS s(deferred_sequence,txid,block_hash,evidence,evidence_digest,attempts,next_retry_at_ms,last_error,last_attempt_revision) \
             SELECT d.sequence,d.txid,d.block_hash,d.raw_transaction,pg_catalog.sha256(convert_to(d.raw_transaction::text,'UTF8')),1, \
                (extract(epoch FROM clock_timestamp())*1000)::bigint + 60000, $2,$3 \
             FROM indexer_deferred_decodes d WHERE d.sequence=$1 AND d.status='pending' \
                AND d.reason LIKE 'identity_dependency:%' \
             ON CONFLICT(deferred_sequence,txid,block_hash,evidence_digest) DO UPDATE SET \
                attempts=CASE WHEN s.last_attempt_revision IS DISTINCT FROM EXCLUDED.last_attempt_revision THEN 1 ELSE s.attempts+1 END, \
                next_retry_at_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint + \
                    CASE WHEN s.last_attempt_revision IS DISTINCT FROM EXCLUDED.last_attempt_revision THEN 60000::bigint \
                    ELSE LEAST(3600000::bigint,60000::bigint*(1::bigint << LEAST(s.attempts,6)::int)) END, \
                last_error=EXCLUDED.last_error,last_attempt_revision=EXCLUDED.last_attempt_revision \
             WHERE s.evidence=EXCLUDED.evidence AND s.pruned_at_ms IS NULL \
                AND (s.last_attempt_revision IS DISTINCT FROM EXCLUDED.last_attempt_revision \
                     OR (s.attempts<12 AND s.next_retry_at_ms<=(extract(epoch FROM clock_timestamp())*1000)::bigint)) \
             RETURNING true",
        )
        .bind(sequence)
        .bind(format!("shadow_repair:retry:{}", reason.chars().take(1800).collect::<String>()))
        .bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision()))
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(changed.unwrap_or(false))
    }

    pub async fn mark_shadow_identity_repair_pruned(
        &self,
        sequence: i64,
        reason: &str,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        // Scheduler writes must not pin the repair loop behind another worker.
        sqlx::query("SELECT set_config('lock_timeout','1s',true),set_config('statement_timeout','5s',true)")
            .execute(&mut *tx).await?;
        let changed = sqlx::query_scalar::<_, bool>(
            "INSERT INTO shadow_v2.identity_repair_schedule AS s(deferred_sequence,txid,block_hash,evidence,evidence_digest,attempts,next_retry_at_ms,last_error,last_attempt_revision,pruned_at_ms) \
             SELECT d.sequence,d.txid,d.block_hash,d.raw_transaction,pg_catalog.sha256(convert_to(d.raw_transaction::text,'UTF8')),1,9223372036854775807,$2,$3, \
                (extract(epoch FROM clock_timestamp())*1000)::bigint \
             FROM indexer_deferred_decodes d WHERE d.sequence=$1 AND d.status='pending' \
                AND d.reason LIKE 'identity_dependency:%' \
             ON CONFLICT(deferred_sequence,txid,block_hash,evidence_digest) DO UPDATE SET \
                attempts=s.attempts+1,next_retry_at_ms=EXCLUDED.next_retry_at_ms, \
                last_error=EXCLUDED.last_error,last_attempt_revision=EXCLUDED.last_attempt_revision, \
                pruned_at_ms=EXCLUDED.pruned_at_ms \
             WHERE s.evidence=EXCLUDED.evidence AND s.pruned_at_ms IS NULL \
             RETURNING true",
        )
        .bind(sequence)
        .bind(format!("shadow_repair:pruned_evidence:{}", reason.chars().take(1800).collect::<String>()))
        .bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision()))
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(changed.unwrap_or(false))
    }

    /// Preview only. Caller must install the immutable proof in a new V2 plan.
    pub async fn prepare_shadow_funding_repair(&self, txid: &str) -> Result<Value> {
        match self.inspect_shadow_identity_repair(txid).await? {
            Some(ShadowIdentityRepairReadiness::Ready(step)) => Ok(step),
            _ => {
                anyhow::bail!("transaction is not currently eligible for retained-evidence repair")
            }
        }
    }

    /// Missing evidence or an earlier dependency is an expected ineligible
    /// candidate. Database, integrity and resource errors remain errors.
    pub async fn inspect_shadow_identity_repair(
        &self,
        txid: &str,
    ) -> Result<Option<ShadowIdentityRepairReadiness>> {
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let candidate: Option<(Value, i64)> = sqlx::query_as("SELECT d.raw_transaction,d.sequence FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block WHERE d.txid=$1 AND d.status='pending' AND d.reason LIKE 'identity_dependency:%'")
            .bind(hex::decode(txid)?).fetch_optional(&mut *tx).await?;
        let Some((raw, sequence)) = candidate else {
            return Ok(None);
        };
        let mut body: RestTransaction = serde_json::from_value(raw.clone())?;
        if parent_evidence_pruned(&mut tx, &body).await? {
            tx.rollback().await?;
            return Ok(Some(ShadowIdentityRepairReadiness::PrunedEvidence {
                reason: "canonical_parent_step_retired",
            }));
        }
        let proofs = hydrate(&mut tx, &mut body, None).await?;
        // A descendant can become replayable after its covenant parent is
        // repaired without needing any additional ordinary funding proof.
        if shadow_identity::missing_parent(&mut tx, &body)
            .await?
            .is_some()
        {
            tx.rollback().await?;
            return Ok(Some(ShadowIdentityRepairReadiness::Retry {
                reason: "covenant_identity_dependency",
            }));
        }
        let families = deferred_decode::families(&mut tx, std::slice::from_ref(&body)).await?;
        if deferred_decode::pending_dependency(
            &mut tx,
            std::slice::from_ref(&body),
            &families,
            Some(sequence),
        )
        .await?
        {
            tx.rollback().await?;
            return Ok(Some(ShadowIdentityRepairReadiness::Retry {
                reason: "earlier_deferred_dependency",
            }));
        }
        if deferred_decode::unsupported_reason(&body, &self.decoders).is_some() {
            tx.rollback().await?;
            return Ok(Some(ShadowIdentityRepairReadiness::Retry {
                reason: "decoder_unsupported",
            }));
        }
        tx.rollback().await?;
        Ok(Some(ShadowIdentityRepairReadiness::Ready(
            serde_json::json!({"kind":"funding_repair","evidence":{"body":raw,"parents":proofs}}),
        )))
    }

    pub async fn preview_shadow_identity_repair(&self, txid: &str) -> Result<Option<Value>> {
        Ok(match self.inspect_shadow_identity_repair(txid).await? {
            Some(ShadowIdentityRepairReadiness::Ready(step)) => Some(step),
            _ => None,
        })
    }

    pub(super) async fn apply_shadow_funding_repair(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        evidence: &Value,
    ) -> Result<()> {
        let original: RestTransaction = serde_json::from_value(evidence["body"].clone())?;
        let txid = hex::decode(&original.transaction_id)?;
        let block = hex::decode(
            original
                .accepting_block_hash
                .as_deref()
                .context("repair has no acceptance")?,
        )?;
        let retained: Value = sqlx::query_scalar("SELECT d.raw_transaction FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block WHERE d.txid=$1 AND d.block_hash=$2 AND d.status='pending' AND d.reason LIKE 'identity_dependency:%' FOR UPDATE OF d")
            .bind(&txid).bind(&block).fetch_one(&mut **conn).await?;
        anyhow::ensure!(
            retained == evidence["body"],
            "repair differs from retained obligation"
        );
        let accepted: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events WHERE txid=$1 AND block_hash=$2 AND kind='accepted')")
            .bind(&txid).bind(&block).fetch_one(&mut **conn).await?;
        anyhow::ensure!(accepted, "repair lacks canonical ingestion receipt");
        let mut body = original;
        hydrate(&mut **conn, &mut body, Some(&evidence["parents"])).await?;
        anyhow::ensure!(
            shadow_identity::missing_parent(&mut **conn, &body)
                .await?
                .is_none(),
            "repair still has unresolved covenant identity"
        );
        sqlx::query("SAVEPOINT shadow_repair_decode")
            .execute(&mut **conn)
            .await?;
        match self.persist_tx_effects(conn, &body, None, true, None).await {
            Err(error)
                if error
                    .downcast_ref::<tn12_indexer_decoder::InterpretationFailure>()
                    .is_some()
                    && error
                        .downcast_ref::<tn12_indexer_decoder::IntegrityFailure>()
                        .is_none() =>
            {
                sqlx::query("ROLLBACK TO SAVEPOINT shadow_repair_decode")
                    .execute(&mut **conn)
                    .await?;
                // Preserve raw evidence and completeness fences. Semantic writes
                // and undo were rolled back. Retry this decoder revision with a
                // bounded backoff; the obligation remains visibly incomplete.
                sqlx::query("UPDATE indexer_deferred_decodes SET attempts=attempts+1, \
                    next_retry_at_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint + \
                    LEAST(3600000::bigint,60000::bigint*(1::bigint << LEAST(attempts,6)::int)), \
                    last_error=$2,last_attempt_revision=$3 WHERE txid=$1 AND status='pending'")
                    .bind(&txid).bind(format!("shadow_repair:retry:{error:#}").chars().take(2000).collect::<String>())
                    .bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision()))
                    .execute(&mut **conn).await?;
                sqlx::query("RELEASE SAVEPOINT shadow_repair_decode")
                    .execute(&mut **conn)
                    .await?;
                tracing::warn!(txid=%body.transaction_id,"repair interpretation remains pending; unrelated ingestion continues");
                return Ok(());
            }
            other => {
                other?;
            }
        }
        sqlx::query("RELEASE SAVEPOINT shadow_repair_decode")
            .execute(&mut **conn)
            .await?;
        let changed = sqlx::query("UPDATE indexer_deferred_decodes SET status='resolved',resolved_at_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint WHERE txid=$1 AND block_hash=$2 AND status='pending' AND decoded_at_ms IS NOT NULL")
            .bind(txid).bind(block).execute(&mut **conn).await?.rows_affected();
        anyhow::ensure!(
            changed == 1,
            "funding repair did not decode exactly one obligation"
        );
        Ok(())
    }
}
