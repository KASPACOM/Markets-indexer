//! Historical input proofs never create parent UTXOs or parent acceptance facts.
//! An accepted spend authenticates consumption, while the V1 parent commitment
//! and its script opening authenticate only the referenced output's identity.
use super::*;

#[derive(Clone, Debug)]
pub(super) struct HistoricalInput {
    pub family: Vec<u8>,
    pub address: String,
}
pub(super) type HistoricalInputs = HashMap<(String, i32), HistoricalInput>;

pub(super) async fn collect(
    conn: &mut sqlx::PgConnection,
    body: &mut RestTransaction,
) -> Result<Option<(HistoricalInputs, Vec<Value>)>> {
    anyhow::ensure!(
        body.inputs.len() <= 256,
        "history oversized: input proof frontier"
    );
    let mut missing = Vec::new();
    for (index, input) in body.inputs.iter().enumerate() {
        if !body.needs_input_identity(input) && !input.requires_covenant_identity() {
            continue;
        }
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=$1 AND vout=$2)",
        )
        .bind(hex::decode(&input.previous_outpoint_hash)?)
        .bind(input.previous_outpoint_index.parse::<i32>()?)
        .fetch_one(&mut *conn)
        .await?;
        if !exists {
            missing.push(index);
        }
    }
    if missing.is_empty() {
        return Ok(Some((HistoricalInputs::new(), Vec::new())));
    }
    if !shadow_history::retained_acceptance(conn, body).await? {
        return Ok(None);
    }
    let ids = missing
        .iter()
        .map(|&i| body.inputs[i].previous_outpoint_hash.to_ascii_lowercase())
        .collect();
    let parents = shadow_funding::repair_parents(conn, &ids).await?;
    let mut inputs = HistoricalInputs::new();
    let mut proofs = std::collections::BTreeMap::new();
    let registry = default_registry();
    for index in missing {
        let input = &mut body.inputs[index];
        let id = input.previous_outpoint_hash.to_ascii_lowercase();
        let Some((raw, _)) = parents.get(&id) else {
            return Ok(None);
        };
        let parent: RestTransaction = serde_json::from_value(raw.clone())?;
        let parent = tn12_indexer_core::authenticated_parent_body(&parent)
            .context("history integrity: covenant parent commitment mismatch")?;
        anyhow::ensure!(
            parent.transaction_id == id,
            "history integrity: covenant parent identity mismatch"
        );
        if parent.version != 1 {
            return Ok(None);
        }
        let vout = input.previous_outpoint_index.parse::<i32>()?;
        let output = parent
            .outputs
            .iter()
            .find(|o| o.index == vout as u64)
            .context("history integrity: covenant parent outpoint absent")?;
        let Some(family) = output.canonical_covenant_id() else {
            return Ok(None);
        };
        let family = hex::decode(family)?;
        let script = hex::decode(&output.script_public_key)?;
        let hash =
            p2sh_script_hash(&script).context("history unsupported: parent covenant script")?;
        let signature = hex::decode(&input.signature_script)?;
        let Some(reveal) = extract_last_push(&signature) else {
            return Ok(None);
        };
        anyhow::ensure!(
            blake2b_256(&reveal) == hash,
            "history integrity: parent input opening mismatch"
        );
        // Existing metadata is mandatory: this path cannot infer genesis or
        // bootstrap an unseen token. Fee templates need additional stored state.
        let metadata: Option<(Option<String>, Option<Value>)> = sqlx::query_as(
            "SELECT template_name,constructor_args FROM covenants WHERE covenant_id=$1",
        )
        .bind(&family)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((template, constructor)) = metadata else {
            return Ok(None);
        };
        if let Some(decoder) = registry.find_for_reveal(&reveal) {
            if decoder.name() != "KCC20"
                || template.as_deref() != Some("KCC20")
                || constructor.is_none()
            {
                return Ok(None);
            }
        } else if template.is_some() {
            return Ok(None);
        }
        let mut output = output.clone();
        let address =
            Address::new(kaspa_addresses::Prefix::Testnet, Version::ScriptHash, &hash).to_string();
        output.script_public_key_address = Some(address.clone());
        shadow_funding::hydrate_input(input, &output)?;
        inputs.insert((id.clone(), vout), HistoricalInput { family, address });
        proofs.insert(id, serde_json::to_value(parent)?);
    }
    Ok(Some((inputs, proofs.into_values().collect())))
}
