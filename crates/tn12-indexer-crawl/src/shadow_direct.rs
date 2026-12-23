//! Transaction-specific source adapter. REST is a locator; node bodies and
//! acceptance order are the same evidence used by the continuous scanner.
use super::*;
use crate::RestClient;
use tn12_indexer_core::RestTransaction;

impl ShadowSource {
    /// Preparation hints only. Direct admission must recheck these exact rows
    /// under the canonical fence before creating a plan or applying effects.
    pub fn use_retained_direct_inputs(&mut self, pool: sqlx::PgPool) {
        self.retained_direct_inputs = Some(pool);
    }

    pub async fn direct_block_is_canonical(&mut self, hash: &str, score: u64) -> Result<bool> {
        self.budget.store(0, Ordering::Relaxed);
        let reply: Serializable<GetBlockResponse> = self
            .call(
                RpcApiOps::GetBlock,
                Serializable(GetBlockRequest::new(hash.parse()?, false)),
            )
            .await?;
        let block = reply.0.block;
        ensure!(
            block.header.hash.to_string() == hash,
            "direct header identity mismatch"
        );
        ensure!(
            block.header.blue_score == score,
            "direct block score mismatch"
        );
        let verbose = block
            .verbose_data
            .context("direct block lacks membership evidence")?;
        ensure!(
            verbose.hash.to_string() == hash && verbose.blue_score == score,
            "direct block verbose identity mismatch"
        );
        Ok(verbose.is_chain_block)
    }

    pub async fn direct_transaction(
        &mut self,
        rest: &RestClient,
        txid: &str,
        confirmations: u64,
    ) -> Result<(RestTransaction, Value)> {
        self.direct_transaction_with_archive(rest, txid, confirmations, None)
            .await
    }

    pub async fn direct_transaction_with_archive(
        &mut self,
        rest: &RestClient,
        txid: &str,
        confirmations: u64,
        archive_path: Option<&std::path::Path>,
    ) -> Result<(RestTransaction, Value)> {
        let (mut body, mut anchor) = self.direct_body(rest, txid, confirmations).await?;
        ensure!(body.inputs.len() <= 32, "direct sync input budget exceeded");
        let mut parents = Vec::new();
        let mut archive = None;
        let mut archive_proofs = Vec::new();
        let mut stored_proofs = Vec::new();
        let mut evidence_bytes = serde_json::to_vec(&body)?.len();
        // Hydrate only authentication fields. Never apply historical parent
        // outputs: a parent body is not proof that its siblings remain unspent.
        for input in &mut body.inputs {
            if let Some(pool) = &self.retained_direct_inputs {
                let id = hex::decode(&input.previous_outpoint_hash)?;
                let vout: i32 = input.previous_outpoint_index.parse()?;
                ensure!(id.len() == 32 && vout >= 0, "invalid direct input outpoint");
                let row: Option<(Vec<u8>, Vec<u8>, i64, Vec<u8>, String)> = sqlx::query_as(
                    "SELECT u.created_block,u.covenant_id,u.amount_sompi,u.script_pubkey,u.address \
                     FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block \
                     WHERE u.txid=$1 AND u.vout=$2 AND u.status='active' \
                     AND u.spent_block IS NULL AND u.spent_by_txid IS NULL AND b.is_chain_block \
                     AND octet_length(u.script_pubkey)<=1048576 AND octet_length(u.address)<=256",
                ).bind(id).bind(vout).fetch_optional(pool).await?;
                if let Some((created, covenant, amount, script, address)) = row {
                    let amount = u64::try_from(amount)?;
                    let script = hex::encode(script);
                    ensure!(input.previous_outpoint_amount.is_none_or(|v| v == amount)
                        && input.previous_outpoint_script.as_deref().is_none_or(|v| v == script)
                        && input.previous_outpoint_address.as_deref().is_none_or(|v| v == address),
                        "retained direct input conflicts with node metadata");
                    let proof = serde_json::json!({"txid":input.previous_outpoint_hash,
                        "vout":vout,"created_block":hex::encode(created),
                        "covenant_id":hex::encode(covenant),"amount":amount,
                        "script":script,"address":address});
                    evidence_bytes = evidence_bytes.checked_add(serde_json::to_vec(&proof)?.len())
                        .context("direct retained evidence overflow")?;
                    ensure!(evidence_bytes <= 4 * 1024 * 1024, "direct parent evidence byte budget exceeded");
                    input.previous_outpoint_script = Some(script);
                    input.previous_outpoint_amount = Some(amount);
                    input.previous_outpoint_address = Some(address);
                    stored_proofs.push(proof);
                    continue;
                }
            }
            if input.previous_outpoint_script.is_some() && input.previous_outpoint_amount.is_some()
            {
                continue;
            }
            let index: u64 = input.previous_outpoint_index.parse()?;
            let parent_result = self
                .direct_body(rest, &input.previous_outpoint_hash, confirmations)
                .await;
            let (output, parent) = match parent_result {
                Ok((parent, _)) => {
                    let output = parent
                        .outputs
                        .iter()
                        .find(|o| o.index == index)
                        .context("direct sync parent output missing")?
                        .clone();
                    (output, Some(parent))
                }
                Err(error) => {
                    let missing = error
                        .downcast_ref::<crate::rpc::rest::MissingTransaction>()
                        .is_some_and(|missing| missing.txid == input.previous_outpoint_hash);
                    let Some(path) = archive_path.filter(|_| missing) else {
                        return Err(error);
                    };
                    if archive.is_none() {
                        archive = Some(
                            crate::prevout_archive::ParentArchive::load(path, &self.network)
                                .await?,
                        );
                    }
                    let (output, proof) = archive
                        .as_ref()
                        .unwrap()
                        .plain_output(&input.previous_outpoint_hash, index)?;
                    evidence_bytes = evidence_bytes
                        .checked_add(serde_json::to_vec(&proof)?.len())
                        .context("direct archive evidence overflow")?;
                    archive_proofs.push(proof);
                    (output, None)
                }
            };
            input.previous_outpoint_script = Some(output.script_public_key.clone());
            input.previous_outpoint_amount = Some(output.amount);
            input.previous_outpoint_address = output.script_public_key_address.clone();
            if let Some(parent) = parent {
                evidence_bytes = evidence_bytes
                    .checked_add(serde_json::to_vec(&parent)?.len())
                    .context("direct evidence overflow")?;
                parents.push(parent);
            }
            ensure!(
                evidence_bytes <= 4 * 1024 * 1024,
                "direct parent evidence byte budget exceeded"
            );
        }
        ensure!(
            serde_json::to_vec(&body)?.len() <= 1024 * 1024,
            "direct transaction byte budget exceeded"
        );
        anchor["direct_parent_evidence"] = serde_json::to_value(parents)?;
        if !archive_proofs.is_empty() {
            anchor["direct_prevout_archives"] = serde_json::to_value(archive_proofs)?;
        }
        if !stored_proofs.is_empty() {
            anchor["direct_stored_prevouts"] = serde_json::to_value(stored_proofs)?;
        }
        Ok((body, anchor))
    }

    async fn direct_body(
        &mut self,
        rest: &RestClient,
        txid: &str,
        confirmations: u64,
    ) -> Result<(RestTransaction, Value)> {
        let locator = rest.get_transaction_locator(txid).await?;
        ensure!(
            locator.transaction_id == txid && locator.is_accepted,
            "direct transaction not accepted"
        );
        let hash = locator
            .accepting_block_hash
            .context("direct transaction lacks accepting block")?;
        self.budget.store(0, Ordering::Relaxed);
        let block = self.block(&hash).await?;
        let verbose = block
            .verbose_data
            .as_ref()
            .context("direct block lacks selected-parent evidence")?;
        ensure!(
            verbose.is_chain_block && verbose.hash == block.header.hash,
            "direct accepting block is not canonical"
        );
        let parent = self
            .block(&verbose.selected_parent_hash.to_string())
            .await?;
        let anchor = ChainAnchor {
            network: self.network.clone(),
            block_hash: parent.header.hash.to_string(),
            blue_score: parent.header.blue_score,
        };
        let plan = self
            .prepare(&anchor, confirmations, 1)
            .await?
            .context("direct acceptance not yet confirmed")?;
        ensure!(
            plan.target.block_hash == hash,
            "direct acceptance changed during verification"
        );
        let steps = plan.steps.as_array().context("direct proof lacks steps")?;
        ensure!(
            !steps.iter().any(|s| s["kind"] == "remove"),
            "direct proof contains a reorg"
        );
        let mut body = None;
        plan.visit_steps(|step| {
            if step["kind"] == "apply" && step["evidence"]["transaction_id"] == txid {
                body = Some(serde_json::from_value::<RestTransaction>(
                    step["evidence"].clone(),
                )?);
            }
            Ok(())
        })?;
        let body = body.context("requested transaction missing from node acceptance group")?;
        ensure!(
            body.is_accepted && body.accepting_block_hash.as_deref() == Some(hash.as_str()),
            "direct acceptance body mismatch"
        );
        let anchor = steps
            .iter()
            .find(|s| s["kind"] == "anchor" && s["evidence"]["hash"] == hash)
            .context("direct proof lacks accepting header")?;
        Ok((body, anchor["evidence"].clone()))
    }
}
