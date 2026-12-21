//! Funding metadata comes from retained canonical bodies, never an inferred UTXO.
use super::*;

pub(super) fn plain(output: &RestTxOutput) -> bool {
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

/// A pending transaction's ordinary change output is not a semantic dependency.
/// Authenticate the exact output from its canonical retained body. Missing or
/// unsupported evidence remains a dependency, and conflicting metadata is fatal.
pub(super) async fn dependent_outpoints(
    conn: &mut sqlx::PgConnection,
    bodies: &[RestTransaction],
    repair: bool,
) -> Result<(Vec<Vec<u8>>, Vec<i32>)> {
    let inputs: Vec<_> = bodies.iter().flat_map(|b| &b.inputs).collect();
    let ids: Vec<Vec<u8>> = inputs
        .iter()
        .map(|i| hex::decode(&i.previous_outpoint_hash))
        .collect::<std::result::Result<_, _>>()?;
    let vouts: Vec<i32> = inputs
        .iter()
        .map(|i| i.previous_outpoint_index.parse())
        .collect::<std::result::Result<_, _>>()?;
    let any: bool = sqlx::query_scalar(
        "SELECT pending_count>0 FROM indexer_deferred_decode_capacity WHERE singleton",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !any {
        return Ok((ids, vouts));
    }
    // Live preparation keeps its one-query allowance. Historical admission
    // must inspect all bounded inputs, including parents beyond the first page.
    anyhow::ensure!(
        !repair || inputs.len() <= 256,
        "repair input lookup budget exceeded"
    );
    let distinct = ids
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let pages: Vec<&[Vec<u8>]> = if repair {
        distinct.chunks(32).collect()
    } else {
        vec![&ids]
    };
    let mut outputs = Vec::new();
    let mut bytes = 0usize;
    for page in pages {
        if bytes >= 2 * 1024 * 1024 {
            break;
        }
        let rows: Vec<Value> = sqlx::query_scalar(
        "WITH candidates AS MATERIALIZED (SELECT d.sequence,d.raw_transaction \
         FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block \
         WHERE d.txid=ANY($1) AND d.status='pending' ORDER BY d.sequence LIMIT 32), \
         bounded AS (SELECT raw_transaction,sequence, \
         sum(octet_length(raw_transaction::text)) OVER (ORDER BY sequence) AS bytes FROM candidates) \
         SELECT raw_transaction FROM bounded WHERE bytes<=$2 ORDER BY sequence",
    ).bind(page).bind((2 * 1024 * 1024 - bytes) as i64).fetch_all(&mut *conn).await?;
        for raw in rows {
            bytes = bytes.saturating_add(serde_json::to_vec(&raw)?.len());
            if bytes > 2 * 1024 * 1024 {
                break;
            }
            let mut body: RestTransaction = serde_json::from_value(raw)?;
            anyhow::ensure!(body.is_accepted, "pending funding parent is not accepted");
            body.normalize_missing_output_indexes();
            let id = hex::decode(&body.transaction_id)?;
            for output in body.outputs {
                outputs.push((id.clone(), i32::try_from(output.index)?, output));
            }
        }
    }
    let mut dependent_ids = Vec::new();
    let mut dependent_vouts = Vec::new();
    for ((input, id), vout) in inputs.into_iter().zip(ids).zip(vouts) {
        let output = outputs
            .iter()
            .find(|(txid, index, _)| txid == &id && *index == vout);
        let ordinary = if let Some((_, _, output)) = output {
            if plain(output) {
                // Reuse the same conflict checks as canonical funding hydration.
                hydrate_input(&mut (*input).clone(), output)?;
                true
            } else {
                false
            }
        } else {
            false
        };
        if !ordinary {
            dependent_ids.push(id);
            dependent_vouts.push(vout);
        }
    }
    Ok((dependent_ids, dependent_vouts))
}

/// Live hydration is optional preparation. Exhausting its read/byte budget
/// leaves the remaining metadata unknown for the existing deferral path.
/// It never imports repair-only size failures into the canonical cursor.
pub(super) async fn hydrate_live(
    conn: &mut sqlx::PgConnection,
    body: &mut RestTransaction,
) -> Result<()> {
    let needs: Vec<bool> = body
        .inputs
        .iter()
        .map(|i| body.needs_input_identity(i))
        .collect();
    let mut reads = 0usize;
    let mut bytes = 0usize;
    for (input, needed) in body.inputs.iter_mut().zip(needs) {
        if !needed {
            continue;
        }
        if reads >= 32 {
            break;
        }
        reads += 1;
        let parent = retained_parent(&mut *conn, &input.previous_outpoint_hash).await?;
        let Some(parent) = parent else { continue };
        bytes = bytes.saturating_add(serde_json::to_vec(&parent)?.len());
        if bytes > 2 * 1024 * 1024 {
            break;
        }
        let mut proof: RestTransaction = serde_json::from_value(parent)?;
        proof.normalize_missing_output_indexes();
        anyhow::ensure!(
            proof.is_accepted
                && proof
                    .transaction_id
                    .eq_ignore_ascii_case(&input.previous_outpoint_hash),
            "funding parent identity mismatch"
        );
        let index = input.previous_outpoint_index.parse::<u64>()?;
        let output = proof
            .outputs
            .iter()
            .find(|o| o.index == index)
            .context("funding output index is absent")?;
        if plain(output) {
            hydrate_input(input, output)?;
        }
    }
    Ok(())
}

pub(super) fn hydrate_input(input: &mut tn12_indexer_core::RestTxInput, output: &RestTxOutput) -> Result<()> {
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
    Ok(())
}

// Fetch each distinct body once in bounded SQL pages. Keep the provenance bit:
// cached bodies require commitment verification again in the canonical writer.
pub(super) async fn repair_parents(
    conn: &mut sqlx::PgConnection,
    ids: &std::collections::BTreeSet<String>,
) -> Result<std::collections::BTreeMap<String, (Value, bool)>> {
    let cached: bool =
        sqlx::query_scalar("SELECT to_regclass('shadow_v2.history_parent_bodies') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    let ids: Vec<Vec<u8>> = ids
        .iter()
        .map(hex::decode)
        .collect::<std::result::Result<_, _>>()?;
    let mut result = std::collections::BTreeMap::new();
    let mut bytes = 0usize;
    for page in ids.chunks(32) {
        let retained: Vec<(String, Value)> = sqlx::query_as(
            "SELECT encode(k.txid,'hex'),p.evidence FROM unnest($1::bytea[]) AS k(txid) \
             JOIN LATERAL (SELECT s.evidence FROM shadow_v2.acceptance_events a \
             JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor \
             JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block \
             WHERE a.txid=k.txid AND a.kind='accepted' AND s.kind='apply' \
             ORDER BY a.plan_id DESC,a.cursor DESC LIMIT 1) p ON true",
        )
        .bind(page)
        .fetch_all(&mut *conn)
        .await?;
        let missing: Vec<_> = page
            .iter()
            .filter(|id| !retained.iter().any(|(key, _)| key == &hex::encode(id)))
            .cloned()
            .collect();
        let external: Vec<(String, Value)> = if cached && !missing.is_empty() {
            sqlx::query_as("SELECT encode(txid,'hex'),body FROM shadow_v2.history_parent_bodies WHERE txid=ANY($1)")
                .bind(missing).fetch_all(&mut *conn).await?
        } else {
            Vec::new()
        };
        for (from_cache, rows) in [(false, retained), (true, external)] {
            for (id, body) in rows {
                bytes = bytes.saturating_add(serde_json::to_vec(&body)?.len());
                anyhow::ensure!(
                    bytes <= 2 * 1024 * 1024,
                    "history oversized: funding bodies exceed 2 MiB evidence budget"
                );
                result.insert(id, (body, from_cache));
            }
        }
    }
    Ok(result)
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
    let ids = body
        .inputs
        .iter()
        .zip(&needs)
        .filter(|(_, needed)| **needed)
        .map(|(input, _)| input.previous_outpoint_hash.to_ascii_lowercase())
        .collect();
    let parents = repair_parents(conn, &ids).await?;
    let mut verified = std::collections::BTreeMap::new();
    for (id, (parent, from_cache)) in &parents {
        let mut proof: RestTransaction = serde_json::from_value(parent.clone())?;
        anyhow::ensure!(
            proof.transaction_id.eq_ignore_ascii_case(id),
            "funding parent identity mismatch"
        );
        if *from_cache {
            // Recompute once per distinct parent in the canonical writer too.
            proof = tn12_indexer_core::authenticated_parent_body(&proof)
                .context("history integrity: cached parent commitment mismatch")?;
        } else {
            anyhow::ensure!(proof.is_accepted, "funding parent not accepted");
            proof.normalize_missing_output_indexes();
        }
        verified.insert(id.clone(), proof);
    }
    let mut proofs = Vec::new();
    let mut included = std::collections::BTreeSet::new();
    for (input, needed) in body.inputs.iter_mut().zip(needs) {
        if !needed {
            continue;
        }
        let id = input.previous_outpoint_hash.to_ascii_lowercase();
        let Some(proof) = verified.get(&id) else {
            continue;
        };
        let parent = &parents[&id].0;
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
                entries.iter().any(|e| e == parent),
                "funding proof changed since admission"
            );
        }
        hydrate_input(input, output)?;
        if included.insert(id) {
            proofs.push(parent.clone());
        }
    }
    anyhow::ensure!(
        serde_json::to_vec(&proofs)?.len() <= 2 * 1024 * 1024,
        "funding proof exceeds bounded evidence budget"
    );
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
        Ok(sqlx::query_as("SELECT sequence,encode(txid,'hex') FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%' AND next_retry_at_ms<=(extract(epoch FROM clock_timestamp())*1000)::bigint AND last_attempt_revision IS DISTINCT FROM $3 AND sequence>$1 AND blue_score<=(SELECT checkpoint_score-1000 FROM shadow_v2.control WHERE active_plan IS NULL) ORDER BY sequence LIMIT $2")
            .bind(after).bind(i64::try_from(limit)?).bind(format!("shadow-repair:{}", tn12_indexer_decoder::revision())).fetch_all(&self.pool).await?)
    }

    /// Preview only. Caller must install the immutable proof in a new V2 plan.
    pub async fn prepare_shadow_funding_repair(&self, txid: &str) -> Result<Value> {
        self.preview_shadow_identity_repair(txid)
            .await?
            .context("transaction is not currently eligible for retained-evidence repair")
    }

    /// Missing evidence or an earlier dependency is an expected ineligible
    /// candidate. Database, integrity and resource errors remain errors.
    pub async fn preview_shadow_identity_repair(&self, txid: &str) -> Result<Option<Value>> {
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let result = self
            .preview_shadow_identity_repair_in(&mut tx, txid, false)
            .await?;
        tx.rollback().await?;
        Ok(result)
    }

    pub(super) async fn preview_shadow_identity_repair_in(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        txid: &str,
        allow_covenant_parents: bool,
    ) -> Result<Option<Value>> {
        let candidate: Option<(Value, i64)> = sqlx::query_as("SELECT d.raw_transaction,d.sequence FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block WHERE d.txid=$1 AND d.status='pending' AND d.reason LIKE 'identity_dependency:%'")
            .bind(hex::decode(txid)?).fetch_optional(&mut **tx).await?;
        let Some((raw, sequence)) = candidate else {
            return Ok(None);
        };
        let mut body: RestTransaction = serde_json::from_value(raw.clone())?;
        let proofs = hydrate(&mut **tx, &mut body, None).await?;
        let (historical_inputs, covenant_parents) = if allow_covenant_parents {
            let Some(proof) = shadow_history_inputs::collect(&mut **tx, &mut body).await? else { return Ok(None); };
            proof
        } else { (HashMap::new(), Vec::new()) };
        // A descendant can become replayable after its covenant parent is
        // repaired without needing any additional ordinary funding proof.
        if shadow_identity::missing_parent(&mut **tx, &body)
            .await?
            .is_some() && historical_inputs.is_empty()
        {
            return Ok(None);
        }
        let mut families = deferred_decode::families(&mut **tx, std::slice::from_ref(&body)).await?;
        families.extend(historical_inputs.values().map(|p| p.family.clone()));
        let blocked = deferred_decode::pending_dependency(
            &mut **tx, std::slice::from_ref(&body), &families, Some(sequence),
        ).await?;
        let scoped = if blocked && allow_covenant_parents && historical_inputs.is_empty() {
            match shadow_history_scope::qualify(&mut **tx, &body).await? {
                Some(scope) => !scope.pending_dependency(&mut **tx, &body, sequence).await?,
                None => false,
            }
        } else { false };
        if (blocked && !scoped) || deferred_decode::unsupported_reason(&body, &self.decoders).is_some() {
            return Ok(None);
        }
        let mut step = serde_json::json!({"kind":"funding_repair","evidence":{"body":raw,"parents":proofs}});
        if !covenant_parents.is_empty() { step["evidence"]["covenantParents"] = serde_json::to_value(covenant_parents)?; }
        if scoped { step["evidence"]["historyInputScope"] = serde_json::json!(1); }
        Ok(Some(step))
    }

    pub(super) async fn apply_shadow_funding_repair(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        evidence: &Value,
    ) -> Result<()> {
        let mut original: RestTransaction = serde_json::from_value(evidence["body"].clone())?;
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
        original.normalize_missing_output_indexes();
        let witnessed = evidence.get("spentOutputs");
        let undo_start = if let Some(spent) = witnessed {
            anyhow::ensure!(
                shadow_history_spends::witnesses(&mut **conn, &original).await? == *spent,
                "history evidence changed: retained spenders"
            );
            Some(shadow_history_spends::guard_coverage(&mut **conn).await?)
        } else {
            None
        };
        let mut body = original;
        hydrate(&mut **conn, &mut body, Some(&evidence["parents"])).await?;
        let (historical_inputs, covenant_parents) = if evidence.get("covenantParents").is_some() {
            anyhow::ensure!(witnessed.is_some(), "historical covenant input requires history admission");
            let proof = shadow_history_inputs::collect(&mut **conn, &mut body).await?
                .context("history evidence changed: covenant parent unavailable")?;
            anyhow::ensure!(serde_json::to_value(&proof.1)? == evidence["covenantParents"],
                "history evidence changed: covenant parent proof");
            proof
        } else { (HashMap::new(), Vec::new()) };
        let _ = covenant_parents;
        anyhow::ensure!(
            !historical_inputs.is_empty() || shadow_identity::missing_parent(&mut **conn, &body)
                .await?
                .is_none(),
            "repair still has unresolved covenant identity"
        );
        let scope = if evidence.get("historyInputScope").is_some() {
            anyhow::ensure!(witnessed.is_some() && historical_inputs.is_empty() && evidence["historyInputScope"] == 1,
                "history scope requires indexed inputs and retained spender proof");
            Some(shadow_history_scope::qualify(&mut **conn, &body).await?
                .context("history input scope changed")?)
        } else { None };
        sqlx::query("SAVEPOINT shadow_repair_decode")
            .execute(&mut **conn)
            .await?;
        // A historical transfer decodes its authenticated reveal locally. It
        // must not replace an already-known family's newer constructor view.
        let metadata_policy: Option<String> = if witnessed.is_some() {
            let previous: Option<String> = sqlx::query_scalar(
                "SELECT current_setting('shadow_v2.history_metadata_preserve',true)",
            )
            .fetch_one(&mut **conn)
            .await?;
            sqlx::query("SELECT set_config('shadow_v2.history_metadata_preserve','on',true)")
                .execute(&mut **conn)
                .await?;
            Some(previous.unwrap_or_default())
        } else {
            None
        };
        match self.persist_tx_effects_with_history_inputs(conn, &body, None, true, None, &historical_inputs, scope.as_ref()).await {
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
                // and undo were rolled back. Park this decoder revision so repeated
                // no-progress plans cannot exhaust the retained evidence budget.
                sqlx::query("UPDATE indexer_deferred_decodes SET attempts=attempts+1,next_retry_at_ms=0,last_error=$2,last_attempt_revision=$3 WHERE txid=$1 AND status='pending'")
                    .bind(&txid).bind(format!("{error:#}").chars().take(2000).collect::<String>())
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
        if let Some(previous) = metadata_policy {
            sqlx::query("SELECT set_config('shadow_v2.history_metadata_preserve',$1,true)")
                .bind(previous)
                .execute(&mut **conn)
                .await?;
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
        if let (Some(spent), Some(start)) = (witnessed, undo_start) {
            shadow_history_spends::finish(conn, &body, spent, start, &historical_inputs).await?;
        }
        Ok(())
    }
}
