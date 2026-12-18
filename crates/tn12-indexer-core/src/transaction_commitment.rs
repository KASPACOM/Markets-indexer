//! Verify immutable transaction fields without trusting REST acceptance metadata.
use crate::RestTransaction;

// A zero reconstruction candidate is accepted only on an exact consensus hash.
pub fn output_commitment_matches(tx: &RestTransaction) -> bool {
    use kaspa_consensus_core::tx::{
        CovenantBinding, ScriptPublicKey, Transaction, TransactionInput, TransactionOutpoint,
        TransactionOutput,
    };
    (|| -> Option<bool> {
        let version = u16::try_from(tx.version).ok()?;
        if version != 1 {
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
    if !output_commitment_matches(tx) { return None; }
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
