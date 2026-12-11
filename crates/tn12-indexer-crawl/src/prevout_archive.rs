//! Immutable plain-funding authentication, not historical/current-state import.
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};
use tn12_indexer_core::{blake2b_256, RestTransaction, RestTxOutput};
use tokio::io::AsyncReadExt;

pub(crate) const MAX_ARCHIVE_BYTES: usize = 4 * 1024 * 1024;
const MAX_PARENTS: usize = 32;
const VERIFIER: &str = "consensus-v1-zero-candidate/1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema: String,
    network: String,
    #[serde(deserialize_with = "bounded_parents")]
    transactions: Vec<RestTransaction>,
}

fn bounded_parents<'de, D>(deserializer: D) -> std::result::Result<Vec<RestTransaction>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Parents;
    impl<'de> serde::de::Visitor<'de> for Parents {
        type Value = Vec<RestTransaction>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("at most 32 parent transactions")
        }

        fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            let mut parents = Vec::with_capacity(MAX_PARENTS);
            while parents.len() < MAX_PARENTS {
                match seq.next_element()? {
                    Some(parent) => parents.push(parent),
                    None => return Ok(parents),
                }
            }
            if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                return Err(serde::de::Error::custom("archive transaction count limit"));
            }
            Ok(parents)
        }
    }
    deserializer.deserialize_seq(Parents)
}

pub(crate) struct ParentArchive {
    digest: String,
    network: String,
    parents: BTreeMap<String, RestTransaction>,
}

impl ParentArchive {
    pub(crate) async fn load(path: &Path, network: &str) -> Result<Self> {
        let entry = tokio::fs::symlink_metadata(path).await?;
        ensure!(
            entry.is_file() && entry.len() <= MAX_ARCHIVE_BYTES as u64,
            "direct parent archive must be a bounded regular file"
        );
        let file = tokio::fs::File::open(path)
            .await
            .context("open direct parent archive")?;
        let metadata = file.metadata().await?;
        ensure!(
            metadata.is_file() && metadata.len() <= MAX_ARCHIVE_BYTES as u64,
            "direct parent archive file exceeds byte limit or is not regular"
        );
        let mut bytes = Vec::new();
        file.take(MAX_ARCHIVE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .await?;
        Self::parse(&bytes, network)
    }

    pub(crate) fn parse(bytes: &[u8], network: &str) -> Result<Self> {
        ensure!(
            bytes.len() <= MAX_ARCHIVE_BYTES,
            "direct parent archive byte limit"
        );
        let manifest: Manifest =
            serde_json::from_slice(bytes).context("parse direct parent archive")?;
        ensure!(
            manifest.schema == "markets-prevout-archive/v1" && manifest.network == network,
            "direct parent archive schema/network mismatch"
        );
        ensure!(
            !manifest.transactions.is_empty() && manifest.transactions.len() <= MAX_PARENTS,
            "direct parent archive transaction count limit"
        );
        let mut parents = BTreeMap::new();
        for parent in manifest.transactions {
            ensure!(
                output_commitment_matches(&parent),
                "archive parent output commitment mismatch"
            );
            // Do not preserve uncommitted archive acceptance/address/witness claims.
            let mut normalized = RestTransaction::default();
            normalized.transaction_id = parent.transaction_id.to_lowercase();
            normalized.version = parent.version;
            normalized.subnetwork_id = parent.subnetwork_id;
            normalized.payload = parent.payload;
            normalized.inputs = parent
                .inputs
                .into_iter()
                .map(|i| tn12_indexer_core::RestTxInput {
                    previous_outpoint_hash: i.previous_outpoint_hash.to_lowercase(),
                    previous_outpoint_index: i.previous_outpoint_index,
                    ..Default::default()
                })
                .collect();
            normalized.outputs = parent
                .outputs
                .into_iter()
                .map(|mut o| {
                    o.transaction_id = normalized.transaction_id.clone();
                    o.script_public_key_address = None;
                    o.script_public_key_type = None;
                    o
                })
                .collect();
            ensure!(
                parents
                    .insert(normalized.transaction_id.clone(), normalized)
                    .is_none(),
                "duplicate archive parent"
            );
        }
        Ok(Self {
            digest: hex::encode(blake2b_256(bytes)),
            network: network.to_owned(),
            parents,
        })
    }

    pub(crate) fn plain_output(&self, txid: &str, index: u64) -> Result<(RestTxOutput, Value)> {
        let parent = self
            .parents
            .get(&txid.to_lowercase())
            .context("parent absent from archive")?;
        let output = parent
            .outputs
            .get(usize::try_from(index)?)
            .context("archive prevout index absent")?;
        ensure!(output.index == index, "archive prevout index mismatch");
        let script = hex::decode(&output.script_public_key)?;
        ensure!(
            output.canonical_covenant_id().is_none()
                && output.covenant_authorizing_input().is_none()
                && (matches!(script.as_slice(), [0x20, .., 0xac] if script.len() == 34)
                    || matches!(script.as_slice(), [0x21, .., 0xab] if script.len() == 35)),
            "archive fallback only permits unbound plain-KAS funding outputs"
        );
        let proof = json!({
            "kind":"txid-authenticated-plain-prevout", "network":self.network,
            "archive_digest":self.digest, "verifier":VERIFIER,
            "reconstruction":{"sequence":0,"lock_time":0,"gas":0,"script_version":0},
            "referenced_outpoint":{"txid":txid,"index":index}, "parent":parent
        });
        Ok((output.clone(), proof))
    }
}

// A zero reconstruction candidate is accepted only on an exact consensus hash.
pub(crate) fn output_commitment_matches(tx: &RestTransaction) -> bool {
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

#[cfg(test)]
#[path = "prevout_archive_tests.rs"]
mod tests;
