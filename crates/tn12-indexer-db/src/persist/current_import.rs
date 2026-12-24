//! Explicit TN10 current-state bootstrap. No historical transaction is invented.
//! Every output is checked against the node by the command before entering this
//! path. The full opening and observation remain in the fenced plan evidence.
use super::*;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CurrentOutput {
    pub txid: String,
    pub vout: u32,
    pub covenant_id: String,
    pub address: String,
    pub amount: u64,
    pub script_public_key: String,
    pub block_daa_score: u64,
    pub redeem_script_hex: String,
    #[serde(default)]
    pub extension: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CurrentImport {
    pub format: String,
    pub network: String,
    pub instance_id: String,
    pub outputs: Vec<CurrentOutput>,
}

pub struct DecodedCurrentOutput {
    pub template: String,
    pub state: Value,
    pub constructor: Value,
    pub script_hash: [u8; 32],
}

pub fn decode_outputs(outputs: &[CurrentOutput]) -> Result<Vec<DecodedCurrentOutput>> {
    anyhow::ensure!(
        !outputs.is_empty() && outputs.len() <= 256,
        "current import requires 1..256 outputs"
    );
    anyhow::ensure!(
        serde_json::to_vec(outputs)?.len() <= 4 * 1024 * 1024,
        "current import byte budget"
    );
    let registry = default_registry();
    let mut keys = BTreeSet::new();
    outputs
        .iter()
        .map(|output| {
            let txid = hex::decode(&output.txid)?;
            let covenant = hex::decode(&output.covenant_id)?;
            anyhow::ensure!(
                txid.len() == 32 && covenant.len() == 32 && output.vout <= i32::MAX as u32,
                "invalid current outpoint or identity"
            );
            anyhow::ensure!(
                keys.insert((txid, output.vout)),
                "duplicate current outpoint"
            );
            anyhow::ensure!(
                output.amount > 0 && output.amount <= i64::MAX as u64,
                "invalid current amount"
            );
            anyhow::ensure!(
                output.redeem_script_hex.len() <= 256 * 1024,
                "current script byte budget"
            );
            let script = hex::decode(&output.script_public_key)?;
            let hash = p2sh_script_hash(&script).context("current output must be P2SH")?;
            let reveal = hex::decode(&output.redeem_script_hex)?;
            anyhow::ensure!(
                blake2b_256(&reveal) == hash,
                "current script opening mismatch"
            );
            let expected =
                Address::new(kaspa_addresses::Prefix::Testnet, Version::ScriptHash, &hash)
                    .to_string();
            anyhow::ensure!(
                output.address == expected,
                "current address differs from script"
            );
            let decoder = registry
                .find_for_reveal(&reveal)
                .context("unknown current contract template")?;
            let template = decoder.name().to_owned();
            // Admission requires an exact recognized opening. Family dependency
            // closure remains an explicit operational qualification, never inferred.
            anyhow::ensure!(
                matches!(
                    template.as_str(),
                    "KCC20"
                        | "KCC20FeeTicket"
                        | "KCC20FeeEscrowV1"
                        | "KCC20FeeRecipientV1"
                        | "KCC20OrderbookFeeHolderV1"
                        | "KCC20OrderbookFeeRootV1"
                        | "KCC20OrderbookFeeAskV1"
                        | "KCC20OrderbookFeeBidV1"
                        | "KCC20WrapperFeeV2"
                        | "KCC20WrapperFeeArgentV2"
                        | "KCC20SnapshotController"
                        | "KCC20SnapshotBootstrap"
                        | "KCOMInitialize"
                        | "KCOMFactory"
                        | "KCOMVault"
                        | "KCOMSettlement"
                        | "KCOMClaimShard"
                        | "KCOMClaimCommitment"
                        | "KCOMEntitlement"
                ),
                "current import does not support this contract template"
            );
            let mut constructor = decoder.decode_constructor(&reveal)?;
            let mut state = if template == "KCC20" {
                serde_json::to_value(kcc20_standard::decode_reveal_state(&reveal)?)?
            } else if matches!(template.as_str(), "KCC20SnapshotController" | "KCC20SnapshotBootstrap") {
                Value::Object(constructor["state"].as_object()
                    .context("snapshot current output lacks decoded state")?.clone())
            } else {
                constructor.clone()
            };
            // Both native and Argent profiles decode as KCC20. Only the native
            // profile commits the extension format opened below.
            let native_extensions = if template == "KCC20" {
                tn12_indexer_decoder::token_profiles::profile_for_reveal(&reveal)
                    .context("unknown current KCC20 profile")?
                    .native_extensions
            } else {
                false
            };
            if native_extensions {
                let extension = output
                    .extension
                    .as_ref()
                    .context("native current output needs its extension opening")?;
                state = kcc20_standard::open_current_extension(&state, extension)?;
                constructor["state"] = state.clone();
                for key in [
                    "name",
                    "ticker",
                    "decimals",
                    "mintAuthorityExtension",
                    "holderExtensionCommitment",
                ] {
                    if let Some(value) = state.get(key) {
                        constructor[key] = value.clone();
                    }
                }
            } else {
                anyhow::ensure!(
                    output.extension.is_none(),
                    "extension supplied for a non-native contract"
                );
            }
            // Fee spends compare this state with the exact authenticated reveal.
            // Native covenant binding is retained in the import evidence, never
            // injected into templates that do not commit such a field.
            if matches!(
                template.as_str(),
                "KCC20WrapperFeeV2" | "KCC20WrapperFeeArgentV2"
            ) {
                anyhow::ensure!(
                    state["authenticatedMarketId"] == output.covenant_id,
                    "current wrapper market binding mismatch"
                );
            }
            Ok(DecodedCurrentOutput {
                template,
                state,
                constructor,
                script_hash: hash,
            })
        })
        .collect()
}

/// Refuse additive bootstrap over families already represented or awaiting decode.
pub async fn validate_available_families(
    conn: &mut sqlx::PgConnection,
    outputs: &[CurrentOutput],
) -> Result<()> {
    let families: Vec<Vec<u8>> = outputs
        .iter()
        .map(|o| hex::decode(&o.covenant_id))
        .collect::<std::result::Result<_, _>>()?;
    let occupied:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenants WHERE covenant_id=ANY($1)) OR EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE status='pending' AND covenant_ids && $1)")
        .bind(&families).fetch_one(&mut *conn).await?;
    anyhow::ensure!(
        !occupied,
        "current import cannot overwrite known or pending families"
    );
    for output in outputs {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=$1 AND vout=$2)",
        )
        .bind(hex::decode(&output.txid)?)
        .bind(i32::try_from(output.vout)?)
        .fetch_one(&mut *conn)
        .await?;
        anyhow::ensure!(!exists, "current import outpoint already exists");
    }
    Ok(())
}

impl PgPersister {
    pub(super) async fn import_current_effects(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        evidence: &Value,
    ) -> Result<()> {
        let outputs: Vec<CurrentOutput> = serde_json::from_value(evidence["outputs"].clone())?;
        let decoded = decode_outputs(&outputs)?;
        let anchor = &evidence["anchor"];
        let hash = hex::decode(
            anchor["hash"]
                .as_str()
                .context("missing bootstrap anchor")?,
        )?;
        let score = anchor["score"]
            .as_i64()
            .context("invalid bootstrap score")?;
        let time = anchor["time"].as_i64().context("invalid bootstrap time")?;
        let daa = anchor["daa"].as_u64().context("invalid bootstrap DAA")?;
        let scope: bool = sqlx::query_scalar("SELECT source_validated AND seed_manifest->>'format'='tn10-fresh-dev/1' AND history_start_hash=$1 AND history_start_score=$2 AND history_start_ms=$3 FROM shadow_v2.control")
            .bind(&hash).bind(score).bind(time).fetch_one(&mut **conn).await?;
        anyhow::ensure!(
            scope,
            "current import requires the exact fresh DEV seed floor"
        );
        anyhow::ensure!(
            outputs.iter().all(|o| o.block_daa_score < daa),
            "current output does not predate seed floor"
        );
        validate_available_families(&mut **conn, &outputs).await?;
        sqlx::query("INSERT INTO blocks(hash,blue_score,timestamp_ms,daa_score,parent_hashes,is_chain_block,indexed_at_ms) VALUES($1,$2,$3,$4,$5,true,$3) ON CONFLICT(hash) DO NOTHING")
            .bind(&hash).bind(score).bind(time).bind(i64::try_from(daa)?)
            .bind(anchor["parents"].as_array().context("bootstrap parents missing")?.iter().map(|v|hex::decode(v.as_str().unwrap_or("invalid"))).collect::<std::result::Result<Vec<_>,_>>()?)
            .execute(&mut **conn).await?;
        let anchor_matches:bool=sqlx::query_scalar("SELECT blue_score=$2 AND timestamp_ms=$3 AND daa_score=$4 AND is_chain_block FROM blocks WHERE hash=$1")
            .bind(&hash).bind(score).bind(time).bind(i64::try_from(daa)?).fetch_one(&mut **conn).await?;
        anyhow::ensure!(anchor_matches, "bootstrap anchor conflicts with database");
        // A lineage contains multiple output templates. Prefer its controller,
        // then root, then balance/account over orders and receipts, independent
        // of manifest order. Each UTXO keeps its own exact decoded state.
        let rank = |d: &DecodedCurrentOutput| {
            if d.template == "KCOMVault" {
                5
            } else if matches!(
                d.template.as_str(),
                "KCC20WrapperFeeV2" | "KCC20WrapperFeeArgentV2"
                    | "KCOMFactory" | "KCC20SnapshotController"
            ) {
                4
            } else if matches!(d.template.as_str(), "KCC20OrderbookFeeRootV1"
                | "KCOMInitialize" | "KCOMSettlement" | "KCC20SnapshotBootstrap")
                || (d.template == "KCC20FeeTicket" && d.state["modeName"] == "root")
            {
                3
            } else if matches!(d.template.as_str(), "KCC20" | "KCC20OrderbookFeeHolderV1"
                | "KCOMClaimShard" | "KCOMClaimCommitment" | "KCOMEntitlement")
                || (d.template == "KCC20FeeEscrowV1" && d.state["roleName"] == "account")
            {
                2
            } else {
                1
            }
        };
        let mut representatives: BTreeMap<&str, usize> = BTreeMap::new();
        for (i, output) in outputs.iter().enumerate() {
            let entry = representatives.entry(&output.covenant_id).or_insert(i);
            if rank(&decoded[i]) > rank(&decoded[*entry]) {
                *entry = i;
            }
        }
        for (family, i) in &representatives {
            let output = &outputs[*i];
            let d = &decoded[*i];
            let mut constructor = d.constructor.clone();
            constructor["currentStateBootstrap"] = serde_json::json!({"historyComplete":false,"currentStateComplete":false,"genesisKnown":false,"dependencyClosureVerified":false,"seedFloor":hex::encode(&hash)});
            // Legacy NOT NULL genesis columns hold an internal seed reference.
            // claim_source distinguishes it; read APIs suppress the genesis ID.
            sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,template_name,genesis_txid,genesis_vout,genesis_block,created_at_ms,constructor_args,classification_kind,classification_status,claim_source) VALUES($1,$2,0,$3,$4,$5,$6,$7,$8,$9,'covenant','matched','verified-current-utxo')")
                .bind(hex::decode(family)?).bind(&output.address).bind(d.script_hash.to_vec()).bind(&d.template)
                .bind(hex::decode(&output.txid)?).bind(output.vout as i32).bind(&hash).bind(time).bind(constructor)
                .execute(&mut **conn).await?;
        }
        for (output, d) in outputs.iter().zip(&decoded) {
            sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,state,created_block,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'active')")
                .bind(hex::decode(&output.txid)?).bind(output.vout as i32).bind(hex::decode(&output.covenant_id)?)
                .bind(&output.address).bind(output.amount as i64).bind(hex::decode(&output.script_public_key)?)
                .bind(&d.state).bind(&hash).execute(&mut **conn).await?;
        }
        for family in representatives.keys() {
            let family = hex::decode(family)?;
            refresh_kcc20_holders(conn, &family, time).await?;
            sqlx::query("SELECT finalize_deferred_covenant_summary($1)")
                .bind(&family)
                .execute(&mut **conn)
                .await?;
        }
        sqlx::query("UPDATE shadow_v2.control SET seed_manifest=jsonb_set(seed_manifest,'{current_imports_incomplete}','true'::jsonb)")
            .execute(&mut **conn).await?;
        repo::mark_kcc20_projection_dirty_tx(conn, "verified_current_import", None).await?;
        Ok(())
    }
}
