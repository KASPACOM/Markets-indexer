//! Funding metadata comes from retained canonical bodies, never an inferred UTXO.
use super::*;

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

/// The proof retains the whole accepted parent body even if unrelated transport
/// retention later retires its original step. No parent output becomes state.
pub(super) async fn hydrate(
    conn: &mut sqlx::PgConnection,
    body: &mut RestTransaction,
    supplied: Option<&Value>,
) -> Result<Vec<Value>> {
    let needs: Vec<bool> = body
        .inputs
        .iter()
        .map(|i| body.needs_input_identity(i))
        .collect();
    let mut proofs = Vec::new();
    for (input, needed) in body.inputs.iter_mut().zip(needs) {
        if !needed {
            continue;
        }
        let parent = retained_parent(&mut *conn, &input.previous_outpoint_hash).await?;
        let Some(parent) = parent else { continue };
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
    /// Preview only. Caller must install the immutable proof in a new V2 plan.
    pub async fn prepare_shadow_funding_repair(&self, txid: &str) -> Result<Value> {
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let (raw, sequence): (Value, i64) = sqlx::query_as("SELECT d.raw_transaction,d.sequence FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block WHERE d.txid=$1 AND d.status='pending' AND d.reason LIKE 'identity_dependency:%'")
            .bind(hex::decode(txid)?).fetch_one(&mut *tx).await?;
        let mut body: RestTransaction = serde_json::from_value(raw.clone())?;
        let proofs = hydrate(&mut tx, &mut body, None).await?;
        anyhow::ensure!(
            !proofs.is_empty(),
            "no retained plain funding evidence for this obligation"
        );
        anyhow::ensure!(
            shadow_identity::missing_parent(&mut tx, &body)
                .await?
                .is_none(),
            "unresolved covenant identity remains; not a funding-only repair"
        );
        let families = deferred_decode::families(&mut tx, std::slice::from_ref(&body)).await?;
        anyhow::ensure!(
            !deferred_decode::pending_dependency(
                &mut tx,
                std::slice::from_ref(&body),
                &families,
                Some(sequence)
            )
            .await?,
            "earlier pending dependency remains"
        );
        anyhow::ensure!(
            deferred_decode::unsupported_reason(&body, &self.decoders).is_none(),
            "decoder still does not support this transaction"
        );
        tx.rollback().await?;
        Ok(serde_json::json!({"kind":"funding_repair","evidence":{"body":raw,"parents":proofs}}))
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
        let proofs = hydrate(&mut **conn, &mut body, Some(&evidence["parents"])).await?;
        anyhow::ensure!(
            !proofs.is_empty()
                && shadow_identity::missing_parent(&mut **conn, &body)
                    .await?
                    .is_none(),
            "repair is no longer funding-only"
        );
        self.persist_tx_effects(conn, &body, None, true, None)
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
