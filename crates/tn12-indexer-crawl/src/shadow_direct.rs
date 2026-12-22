//! Transaction-specific source adapter. REST is a locator; node bodies and
//! acceptance order are the same evidence used by the continuous scanner.
use super::*;
use crate::RestClient;
use tn12_indexer_core::RestTransaction;

impl ShadowSource {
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
        let mut evidence_bytes = serde_json::to_vec(&body)?.len();
        // Hydrate only authentication fields. Never apply historical parent
        // outputs: a parent body is not proof that its siblings remain unspent.
        for input in &mut body.inputs {
            if input.previous_outpoint_script.is_some() && input.previous_outpoint_amount.is_some()
            {
                continue;
            }
            let index: u64 = input.previous_outpoint_index.parse()?;
            let parent_result: Result<(
                tn12_indexer_core::RestTxOutput,
                Option<RestTransaction>,
                Option<Value>,
            )> = async {
                let locator = rest
                    .get_transaction_with_explicit_acceptance(&input.previous_outpoint_hash)
                    .await?;
                ensure!(
                    locator.transaction_id == input.previous_outpoint_hash && locator.is_accepted,
                    "direct parent identity or acceptance mismatch"
                );
                // The node already proved the child and its exact input outpoint.
                // A consensus-ID-authenticated plain prevout needs no historical
                // parent acceptance query, which may be outside node retention.
                // Reuse the archive verifier and its metadata-stripping rules.
                let bytes = serde_json::to_vec(&serde_json::json!({
                    "schema": "markets-prevout-archive/v1",
                    "network": self.network,
                    "transactions": [&locator],
                }))?;
                if let Ok(archive) =
                    crate::prevout_archive::ParentArchive::parse(&bytes, &self.network)
                {
                    if let Ok((output, mut proof)) =
                        archive.plain_output(&input.previous_outpoint_hash, index)
                    {
                        proof["source"] = serde_json::json!("rest-transaction-id-authenticated");
                        return Ok((output, None, Some(proof)));
                    }
                }
                // Covenant parents and unsupported hash reconstructions keep
                // the existing node acceptance and lineage requirements.
                let (parent, _) = self
                    .direct_body_from_locator(locator, &input.previous_outpoint_hash, confirmations)
                    .await?;
                let output = parent
                    .outputs
                    .iter()
                    .find(|o| o.index == index)
                    .context("direct sync parent output missing")?
                    .clone();
                Ok((output, Some(parent), None))
            }
            .await;
            let (output, parent) = match parent_result {
                Ok((output, parent, proof)) => {
                    if let Some(proof) = proof {
                        evidence_bytes = evidence_bytes
                            .checked_add(serde_json::to_vec(&proof)?.len())
                            .context("direct authenticated prevout evidence overflow")?;
                        archive_proofs.push(proof);
                    }
                    (output, parent)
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
        Ok((body, anchor))
    }

    async fn direct_body(
        &mut self,
        rest: &RestClient,
        txid: &str,
        confirmations: u64,
    ) -> Result<(RestTransaction, Value)> {
        let locator = rest.get_transaction_with_explicit_acceptance(txid).await?;
        self.direct_body_from_locator(locator, txid, confirmations)
            .await
    }

    async fn direct_body_from_locator(
        &mut self,
        locator: RestTransaction,
        txid: &str,
        confirmations: u64,
    ) -> Result<(RestTransaction, Value)> {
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
