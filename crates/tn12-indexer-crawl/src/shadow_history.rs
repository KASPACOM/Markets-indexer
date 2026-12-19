//! Bounded current-output check for automatic historical correction admission.
use super::*;
use tn12_indexer_core::RestTransaction;

impl ShadowSource {
    /// A retained body proves past acceptance, not that its outputs are still
    /// spendable. Require current node evidence before creating missing state.
    pub async fn verify_history_outputs(&mut self, body: &RestTransaction) -> Result<()> {
        self.verify_history_outputs_with_spends(body, &[]).await
    }

    /// Spent indexes require a retained canonical spender, verified by the DB
    /// before and after this fresh source check. A current UTXO contradicts it.
    pub async fn verify_history_outputs_with_spends(&mut self, body: &RestTransaction, spent: &[u64]) -> Result<()> {
        let mut normalized = body.clone();
        normalized.normalize_missing_output_indexes();
        let body = &normalized;
        ensure!(
            body.inputs.len() <= 256 && body.outputs.len() <= 32,
            "history oversized: input frontier exceeds 256 or mutation outputs exceed 32"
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
        ensure!(spent.len() <= wanted.len() && spent.iter().copied().collect::<BTreeSet<_>>().len() == spent.len()
            && spent.iter().all(|index| wanted.iter().any(|o| o.index == *index)),
            "history integrity: invalid spent-output scope");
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
        match_history_state(body, &wanted, &response.0.entries, spent)
    }
}

#[cfg(test)]
fn match_history_outputs(
    body: &RestTransaction,
    wanted: &[&tn12_indexer_core::RestTxOutput],
    entries: &[RpcUtxosByAddressesEntry],
) -> Result<()> {
    match_history_state(body,wanted,entries,&[])
}

fn match_history_state(body: &RestTransaction, wanted: &[&tn12_indexer_core::RestTxOutput], entries: &[RpcUtxosByAddressesEntry], spent: &[u64]) -> Result<()> {
    ensure!(
        entries.len() <= crate::bounded_notification::MAX_CURRENT_UTXOS,
        "history oversized: UTXO response"
    );
    let id: RpcHash = body.transaction_id.parse()?;
    for output in wanted {
        let matches: Vec<_> = entries
            .iter()
            .filter(|e| {
                e.outpoint.transaction_id == id && u64::from(e.outpoint.index) == output.index
            })
            .collect();
        if spent.contains(&output.index) {
            ensure!(matches.is_empty(), "history integrity: current output contradicts retained spender");
            continue;
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (RestTransaction,RpcUtxosByAddressesEntry) {
        let script=hex::decode(format!("aa20{}87","71".repeat(32))).unwrap();
        let body=RestTransaction{transaction_id:hex::encode([1u8;32]),outputs:vec![tn12_indexer_core::RestTxOutput{index:0,amount:7,script_public_key:hex::encode(&script),..Default::default()}],..Default::default()};
        let entry=RpcUtxosByAddressesEntry{address:Some(RpcAddress::new(Prefix::Testnet,kaspa_addresses::Version::ScriptHash,&[0x71;32])),outpoint:RpcTransactionOutpoint{transaction_id:body.transaction_id.parse().unwrap(),index:0},utxo_entry:RpcUtxoEntry::new(7,kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0,script),0,false,None)};
        (body,entry)
    }
    #[test]
    fn history_source_requires_witnessed_spends_to_be_absent() {
        let (body,entry)=fixture(); let wanted=vec![&body.outputs[0]];
        match_history_state(&body,&wanted,&[],&[0]).unwrap();
        assert!(match_history_state(&body,&wanted,&[entry],&[0]).is_err());
        assert!(match_history_state(&body,&wanted,&[],&[]).is_err());
    }
    #[test]
    fn history_source_rejects_spent_missing_and_duplicate_outputs() {
        let (body,entry)=fixture();let wanted=vec![&body.outputs[0]];
        match_history_outputs(&body,&wanted,std::slice::from_ref(&entry)).unwrap();
        assert!(match_history_outputs(&body,&wanted,&[]).is_err());
        assert!(match_history_outputs(&body,&wanted,&[entry.clone(),entry]).is_err());
    }
    #[test]
    fn history_source_checks_inferred_script_amount_and_native_identity() {
        let (mut body,mut entry)=fixture();
        entry.utxo_entry.amount=8;
        assert!(match_history_outputs(&body,&[&body.outputs[0]],std::slice::from_ref(&entry)).is_err());
        entry.utxo_entry.amount=7;
        entry.utxo_entry.covenant_id=Some(hex::encode([2u8;32]).parse().unwrap());
        assert!(match_history_outputs(&body,&[&body.outputs[0]],std::slice::from_ref(&entry)).is_err());
        body.outputs[0].covenant_id=Some(hex::encode([2u8;32]));
        match_history_outputs(&body,&[&body.outputs[0]],std::slice::from_ref(&entry)).unwrap();
        body.outputs[0].covenant_id=Some(hex::encode([3u8;32]));
        assert!(match_history_outputs(&body,&[&body.outputs[0]],std::slice::from_ref(&entry)).is_err());
        body.outputs[0].covenant_id=Some(hex::encode([2u8;32]));
        entry.utxo_entry.script_public_key=kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0,vec![0x51]);
        assert!(match_history_outputs(&body,&[&body.outputs[0]],&[entry]).is_err());
    }
}
