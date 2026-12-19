//! Verify immutable transaction fields without trusting REST acceptance metadata.
use crate::RestTransaction;

// A zero reconstruction candidate is accepted only on an exact consensus hash.
pub fn output_commitment_matches(tx: &RestTransaction) -> bool {
    tx.version == 1 && parent_commitment_matches(tx)
}

fn parent_commitment_matches(tx: &RestTransaction) -> bool {
    use kaspa_consensus_core::tx::{
        CovenantBinding, ScriptPublicKey, Transaction, TransactionInput, TransactionOutpoint,
        TransactionOutput,
    };
    (|| -> Option<bool> {
        let version = u16::try_from(tx.version).ok()?;
        if version > 1 {
            return None;
        }
        let inputs = tx
            .inputs
            .iter()
            .map(|input| {
                Some(TransactionInput::new(
                    TransactionOutpoint::new(
                        input.previous_outpoint_hash.parse().ok()?,
                        input.previous_outpoint_index.parse().ok()?,
                    ),
                    vec![],
                    0,
                    0,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let outputs = tx
            .outputs
            .iter()
            .enumerate()
            .map(|(index, output)| {
                if output.index != index as u64 {
                    return None;
                }
                let binding = match (
                    output.canonical_covenant_id(),
                    output.covenant_authorizing_input(),
                ) {
                    (None, None) => None,
                    (Some(id), Some(input)) => Some(CovenantBinding::new(input, id.parse().ok()?)),
                    _ => return None,
                };
                // V0 IDs do not commit to native covenant bindings. Never
                // promote those uncommitted fields into authenticated evidence.
                if version == 0 && binding.is_some() { return None; }
                Some(TransactionOutput::with_covenant(
                    output.amount,
                    ScriptPublicKey::from_vec(0, hex::decode(&output.script_public_key).ok()?),
                    binding,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let reconstructed = Transaction::new(
            version,
            inputs,
            outputs,
            0,
            tx.subnetwork_id.parse().ok()?,
            0,
            hex::decode(tx.payload.as_deref().unwrap_or("")).ok()?,
        );
        Some(
            reconstructed
                .id()
                .to_string()
                .eq_ignore_ascii_case(&tx.transaction_id),
        )
    })()
    .unwrap_or(false)
}

/// Retain only fields covered by the transaction commitment. This body is not
/// an acceptance claim and cannot authorize importing outputs as current UTXOs.
pub fn authenticated_parent_body(tx: &RestTransaction) -> Option<RestTransaction> {
    if !parent_commitment_matches(tx) { return None; }
    let mut body = RestTransaction {
        transaction_id: tx.transaction_id.to_lowercase(), version: tx.version,
        subnetwork_id: tx.subnetwork_id.clone(), payload: tx.payload.clone(),
        ..Default::default()
    };
    body.inputs = tx.inputs.iter().map(|i| crate::RestTxInput {
        previous_outpoint_hash: i.previous_outpoint_hash.to_lowercase(),
        previous_outpoint_index: i.previous_outpoint_index.clone(), ..Default::default()
    }).collect();
    body.outputs = tx.outputs.iter().map(|o| {
        let mut o=o.clone(); o.transaction_id=body.transaction_id.clone();
        o.script_public_key_address=None; o.script_public_key_type=None; o
    }).collect();
    Some(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parent() -> RestTransaction {serde_json::from_str(include_str!("../../tn12-indexer-crawl/tests/fixtures/pruned_funding_parent.json")).unwrap()}
    #[test]
    fn parent_commitment_and_untrusted_claims() {
        let mut p=parent(); assert!(output_commitment_matches(&p));
        p.is_accepted=true; p.accepting_block_hash=Some("ff".repeat(32));
        p.outputs[4].script_public_key_address=Some("untrusted".into());
        let verified=authenticated_parent_body(&p).unwrap();
        assert!(!verified.is_accepted);assert!(verified.accepting_block_hash.is_none());
        assert!(verified.outputs[4].script_public_key_address.is_none());
        assert!(output_commitment_matches(&verified));
    }
    #[test]
    fn altered_parent_cannot_supply_a_prevout() {
        let mut p=parent();p.outputs[4].amount+=1;assert!(authenticated_parent_body(&p).is_none());
        let mut p=parent();p.inputs[0].previous_outpoint_hash="ff".repeat(32);assert!(authenticated_parent_body(&p).is_none());
        let mut p=parent();p.outputs[0].index=99;assert!(authenticated_parent_body(&p).is_none());
    }
}

#[cfg(test)]
mod legacy_parent_tests {
    use super::*;
    fn legacy() -> RestTransaction {
        serde_json::from_str(include_str!("../tests/fixtures/history_v0_parent.json")).unwrap()
    }
    #[test]
    fn ordinary_v0_parent_is_verified_without_changing_direct_sync_support() {
        let parent = legacy();
        assert!(!output_commitment_matches(&parent), "direct-sync V1 contract unchanged");
        let verified = authenticated_parent_body(&parent).expect("available V0 funding parent");
        assert!(authenticated_parent_body(&verified).is_some());
        assert!(!verified.is_accepted);
    }
    #[test]
    fn changed_v0_output_or_uncommitted_binding_cannot_supply_funding() {
        let mut parent = legacy();
        parent.outputs[0].amount += 1;
        assert!(authenticated_parent_body(&parent).is_none());
        let mut parent = legacy();
        parent.outputs[0].covenant_id = Some("ab".repeat(32));
        parent.outputs[0].covenant = Some(crate::RestCovenantBinding {
            covenant_id: Some("ab".repeat(32)), authorizing_input: Some(0),
        });
        assert!(authenticated_parent_body(&parent).is_none());
    }
}
