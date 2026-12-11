//! Bounded current-output check for automatic historical correction admission.
use super::*;
use tn12_indexer_core::RestTransaction;

impl ShadowSource {
    /// A retained body proves past acceptance, not that its outputs are still
    /// spendable. Require current node evidence before creating missing state.
    pub async fn verify_history_outputs(&mut self, body: &RestTransaction) -> Result<()> {
        ensure!(
            body.inputs.len() + body.outputs.len() <= 32,
            "history oversized: outpoint budget"
        );
        let mut wanted = Vec::new();
        let mut addresses = BTreeSet::new();
        for output in &body.outputs {
            let script = hex::decode(&output.script_public_key)?;
            if let Some(hash) = tn12_indexer_core::p2sh_script_hash(&script) {
                let address =
                    RpcAddress::new(Prefix::Testnet, kaspa_addresses::Version::ScriptHash, &hash);
                addresses.insert(address);
                wanted.push(output);
            } else {
                ensure!(
                    output.canonical_covenant_id().is_none(),
                    "history unsupported: covenant output script"
                );
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        self.budget.store(0, Ordering::Relaxed);
        let response: Serializable<GetUtxosByAddressesResponse> = self
            .call(
                RpcApiOps::GetUtxosByAddresses,
                Serializable(GetUtxosByAddressesRequest::new(
                    addresses.into_iter().collect(),
                )),
            )
            .await?;
        match_history_outputs(body, &wanted, &response.0.entries)
    }
}

fn match_history_outputs(
    body: &RestTransaction,
    wanted: &[&tn12_indexer_core::RestTxOutput],
    entries: &[RpcUtxosByAddressesEntry],
) -> Result<()> {
    ensure!(
        entries.len() <= crate::bounded_notification::MAX_CURRENT_UTXOS,
        "history oversized: UTXO response"
    );
    let id: RpcHash = body.transaction_id.parse()?;
    for output in wanted {
        let matches: Vec<_> = response
            .0
            .entries
            .iter()
            .filter(|e| {
                e.outpoint.transaction_id == id && u64::from(e.outpoint.index) == output.index
            })
            .collect();
        ensure!(
            matches.len() == 1,
            "history integrity: output is spent or current evidence is absent"
        );
        let entry = &matches[0].utxo_entry;
        ensure!(
            entry.amount == output.amount
                && entry.script_public_key.version() == 0
                && hex::encode(entry.script_public_key.script()) == output.script_public_key,
            "history integrity: current output differs"
        );
        if let Some(covenant) = output.canonical_covenant_id() {
            ensure!(
                entry.covenant_id == Some(covenant.parse()?),
                "history integrity: current covenant differs"
            );
        } else {
            ensure!(
                entry.covenant_id.is_none(),
                "history unsupported: native identity absent from retained output"
            );
        }
    }
    Ok(())
}
