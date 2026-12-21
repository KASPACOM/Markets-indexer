//! Retained canonical spend facts let history progress without resurrecting outputs.
use super::*;

pub(super) async fn witnesses(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<Value> {
    let semantic: Vec<i64> = body
        .outputs
        .iter()
        .filter(|o| !shadow_funding::plain(o))
        .map(|o| i64::try_from(o.index))
        .collect::<std::result::Result<_, _>>()?;
    if semantic.is_empty() {
        return Ok(serde_json::json!([]));
    }
    let rows: Vec<(i64,Vec<u8>,Vec<u8>,i64)> = sqlx::query_as(
        "SELECT (i->>'previous_outpoint_index')::bigint,d.txid,d.block_hash,d.blue_score \
         FROM indexer_deferred_decodes d JOIN blocks b ON b.hash=d.block_hash AND b.is_chain_block \
         CROSS JOIN LATERAL jsonb_array_elements(d.raw_transaction->'inputs') i \
         WHERE d.status='pending' AND lower((d.raw_transaction->'inputs')::text)::jsonb @> $3 \
         AND lower(i->>'previous_outpoint_hash')=$1 AND (i->>'previous_outpoint_index')::bigint=ANY($2) \
         ORDER BY 1,d.txid LIMIT 33")
        .bind(body.transaction_id.to_ascii_lowercase()).bind(&semantic)
        .bind(serde_json::json!([{"previous_outpoint_hash":body.transaction_id.to_ascii_lowercase()}]))
        .fetch_all(&mut *conn).await?;
    anyhow::ensure!(
        rows.len() <= semantic.len(),
        "history integrity: conflicting retained spenders"
    );
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    for (vout, id, block, score) in rows {
        anyhow::ensure!(
            seen.insert(vout)
                && hex::encode(&id) != body.transaction_id
                && u64::try_from(score)?
                    >= body
                        .accepting_block_blue_score
                        .context("history creator score missing")?,
            "history integrity: conflicting or preceding retained spender"
        );
        let spender = RestTransaction {
            transaction_id: hex::encode(&id),
            accepting_block_hash: Some(hex::encode(&block)),
            ..Default::default()
        };
        anyhow::ensure!(
            shadow_history::retained_acceptance(conn, &spender).await?,
            "history evidence changed: retained spender acceptance missing or removed"
        );
        result.push(
            serde_json::json!({"vout":vout,"txid":hex::encode(id),"block":hex::encode(block)}),
        );
    }
    Ok(Value::Array(result))
}

/// All mutations, including final spent state and derived state, belong to the
/// same guarded step. Its undo must be captured before finish_step advances.
pub(super) async fn finish(
    conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    body: &RestTransaction,
    spent: &Value,
    undo_start: i64,
    historical_inputs: &shadow_history_inputs::HistoricalInputs,
) -> Result<()> {
    let mut families: HashSet<_> = historical_inputs.values().map(|p| p.family.clone()).collect();
    for witness in spent
        .as_array()
        .context("history spent proof is not an array")?
    {
        let vout = witness["vout"]
            .as_i64()
            .context("history spent index missing")?;
        let spender = hex::decode(
            witness["txid"]
                .as_str()
                .context("history spender missing")?,
        )?;
        let block = hex::decode(
            witness["block"]
                .as_str()
                .context("history spend block missing")?,
        )?;
        let family: Vec<u8>=sqlx::query_scalar(
            "UPDATE covenant_utxos SET status='spent',spent_by_txid=$3,spent_block=$4 \
             WHERE txid=$1 AND vout=$2 AND (status='active' OR (spent_by_txid=$3 AND spent_block=$4)) \
             RETURNING covenant_id")
            .bind(hex::decode(&body.transaction_id)?).bind(i32::try_from(vout)?)
            .bind(spender).bind(block).fetch_one(&mut **conn).await?;
        families.insert(family);
    }
    let touched:Vec<String>=sqlx::query_scalar("SELECT DISTINCT coalesce(after_row,before_row)->>'covenant_id' FROM shadow_v2.undo WHERE id>$1 AND table_name IN ('covenant_utxos','kcc20_holders') AND coalesce(after_row,before_row)->>'covenant_id' IS NOT NULL")
        .bind(undo_start).fetch_all(&mut **conn).await?;
    for id in touched {
        families.insert(hex::decode(id.trim_start_matches("\\x"))?);
    }
    for family in families {
        // Replay may already have refreshed holders with its older timestamp.
        // Preserve the maximum pre-repair timestamp from this step's undo.
        let time = holder_refresh_time(conn, &family, undo_start, body.accepting_block_time.unwrap_or(0) as i64).await?;
        refresh_kcc20_holders(conn, &family, time).await?;
        sqlx::query("SELECT finalize_deferred_covenant_summary($1)")
            .bind(&family)
            .execute(&mut **conn)
            .await?;
    }
    let dirty:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.undo WHERE id>$1 AND table_name IN ('kcc20_holders','kcc20_projection_dirty'))").bind(undo_start).fetch_one(&mut **conn).await?;
    if dirty {
        repo::mark_kcc20_projection_dirty_tx(
            conn,
            "history_retained_spend",
            Some(&hex::decode(&body.transaction_id)?),
        )
        .await?;
    }
    audit(conn, body, undo_start, historical_inputs).await
}

async fn holder_refresh_time(conn:&mut sqlx::PgConnection,family:&[u8],start:i64,time:i64)->Result<i64> {
    Ok(sqlx::query_scalar("SELECT greatest(coalesce((SELECT max((before_row->>'last_change_ms')::bigint) FROM shadow_v2.undo WHERE id>$1 AND table_name='kcc20_holders' AND before_row->>'covenant_id'=$3),0),coalesce((SELECT max(last_change_ms) FROM kcc20_holders WHERE covenant_id=$4),0),$2)")
        .bind(start).bind(time).bind(format!("\\x{}",hex::encode(family))).bind(family).fetch_one(conn).await?)
}

fn native_state_initialized(before:&Value,after:&Value,body:&RestTransaction)->Result<bool> {
    if before.get("state")!=Some(&Value::Null) || !after["state"].is_object() {return Ok(false);}
    for input in &body.inputs {
        if before["txid"]!=format!("\\x{}",input.previous_outpoint_hash) || before["vout"].as_i64()!=Some(input.previous_outpoint_index.parse()?) {continue;}
        let signature=hex::decode(&input.signature_script)?;
        let Some(reveal)=extract_last_push(&signature) else {continue;};
        if before["script_pubkey"]!=format!("\\xaa20{}87",hex::encode(blake2b_256(&reveal))) {continue;}
        let registry=default_registry();
        if registry.find_for_reveal(&reveal).is_none_or(|d| d.name()!="KCC20") {continue;}
        return Ok(after["state"]==serde_json::to_value(kcc20_standard::decode_reveal_state(&reveal)?)?);
    }
    Ok(false)
}

/// Fail closed on shared metadata or template-state mutations. Use the actual
/// guarded write set, so a new decoder cannot silently expand history's scope.
async fn audit(conn: &mut sqlx::PgConnection, body: &RestTransaction, start: i64,
    historical_inputs: &shadow_history_inputs::HistoricalInputs) -> Result<()> {
    let rows: Vec<(String, Option<Value>, Option<Value>)> = sqlx::query_as(
        "SELECT table_name,before_row,after_row FROM shadow_v2.undo WHERE id>$1 ORDER BY id",
    )
    .bind(start)
    .fetch_all(&mut *conn)
    .await?;
    let id = format!("\\x{}", body.transaction_id);
    let mut keys = HashSet::new();
    for input in &body.inputs {
        keys.insert((
            format!("\\x{}", input.previous_outpoint_hash),
            input.previous_outpoint_index.parse::<i64>()?,
        ));
    }
    for output in &body.outputs {
        keys.insert((id.clone(), i64::try_from(output.index)?));
    }
    let mut families: HashSet<_> = historical_inputs.values().map(|p| format!("\\x{}", hex::encode(&p.family))).collect();
    // An already-spent input may not produce an output mutation (full burns).
    // Its retained identity still bounds the action and derived write scope.
    for input in &body.inputs {
        let family:Option<Vec<u8>>=sqlx::query_scalar("SELECT covenant_id FROM covenant_utxos WHERE txid=$1 AND vout=$2")
            .bind(hex::decode(&input.previous_outpoint_hash)?).bind(input.previous_outpoint_index.parse::<i32>()?).fetch_optional(&mut *conn).await?;
        if let Some(family)=family {families.insert(format!("\\x{}",hex::encode(family)));}
    }
    let mut output_families = HashSet::new();
    for (table, before, after) in &rows {
        if table != "covenant_utxos" {
            continue;
        }
        for row in before.iter().chain(after.iter()) {
            let key = (
                row["txid"].as_str().unwrap_or("").to_owned(),
                row["vout"].as_i64().unwrap_or(-1),
            );
            anyhow::ensure!(
                keys.contains(&key),
                "history unsupported: unrelated output mutation"
            );
            let family = row["covenant_id"]
                .as_str()
                .context("history output family missing")?
                .to_owned();
            families.insert(family.clone());
            if key.0 == id {
                output_families.insert(family);
                let output = body
                    .outputs
                    .iter()
                    .find(|o| o.index == key.1 as u64)
                    .context("history output scope missing")?;
                anyhow::ensure!(
                    row["script_pubkey"] == format!("\\x{}", output.script_public_key)
                        && row["amount_sompi"].as_i64() == Some(i64::try_from(output.amount)?)
                        && row["created_block"]
                            == format!("\\x{}", body.accepting_block_hash.as_deref().unwrap_or("")),
                    "history integrity: output fields outside retained scope"
                );
            }
        }
        if let Some(before) = before {
            let after = after
                .as_ref()
                .context("history unsupported: output deletion")?;
            let mut left = before.clone();
            let mut right = after.clone();
            for field in ["status", "spent_by_txid", "spent_block"] {
                left.as_object_mut().unwrap().remove(field);
                right.as_object_mut().unwrap().remove(field);
            }
            if native_state_initialized(before,after,body)? {
                left.as_object_mut().unwrap().remove("state");
                right.as_object_mut().unwrap().remove("state");
            }
            anyhow::ensure!(
                left == right,
                "history unsupported: existing output identity or state would change"
            );
        }
    }
    let mut templates = HashSet::new();
    for family in &families {
        let name:Option<String>=sqlx::query_scalar("SELECT coalesce(template_name,claimed_template,'Unknown') FROM covenants WHERE covenant_id=$1")
            .bind(hex::decode(family.trim_start_matches("\\x"))?).fetch_optional(&mut *conn).await?;
        if let Some(name) = name {
            templates.insert(name);
        }
    }
    for (table, before, after) in &rows {
        if table == "covenants" {
            for row in before.iter().chain(after.iter()) {
                anyhow::ensure!(
                    families.contains(row["covenant_id"].as_str().unwrap_or("")),
                    "history unsupported: unrelated covenant mutation"
                );
                templates.insert(
                    row["template_name"]
                        .as_str()
                        .or(row["claimed_template"].as_str())
                        .unwrap_or("Unknown")
                        .to_owned(),
                );
            }
        }
    }
    let mut metadata: std::collections::BTreeMap<String, (Option<Value>, Option<Value>)> =
        std::collections::BTreeMap::new();
    for (table, before, after) in rows {
        if before == after {
            continue;
        }
        let values = before.iter().chain(after.iter());
        match table.as_str() {
            "covenants" => {
                let key = after
                    .as_ref()
                    .or(before.as_ref())
                    .and_then(|r| r["covenant_id"].as_str())
                    .context("history metadata key missing")?
                    .to_owned();
                metadata
                    .entry(key)
                    .and_modify(|pair| pair.1 = after.clone())
                    .or_insert((before, after));
            }
            "covenant_utxos" | "covenant_active_output_order" => {
                for row in values {
                    anyhow::ensure!(
                        keys.contains(&(
                            row["txid"].as_str().unwrap_or("").to_owned(),
                            row["vout"].as_i64().unwrap_or(-1)
                        )),
                        "history unsupported: unrelated output mutation"
                    );
                }
            }
            "covenant_actions" | "indexer_deferred_decodes" | "kcc20_projection_dirty" => {
                for row in values {
                    anyhow::ensure!(
                        row["txid"].as_str() == Some(&id),
                        "history unsupported: unrelated transaction mutation"
                    );
                }
            }
            "covenant_action_summaries"
            | "covenant_summaries"
            | "kcc20_holders"
            | "covenant_participants" => {
                for row in values {
                    anyhow::ensure!(
                        families.contains(row["covenant_id"].as_str().unwrap_or("")),
                        "history unsupported: unrelated derived family mutation"
                    );
                }
            }
            "covenant_template_summaries" => {
                for row in values {
                    anyhow::ensure!(
                        templates.contains(row["template"].as_str().unwrap_or("")),
                        "history unsupported: unrelated template summary mutation"
                    );
                }
            }
            "kcc20_fee_owner_trades" => {
                for row in values {
                    anyhow::ensure!(row["txid_hex"].as_str() == Some(body.transaction_id.as_str())
                        && families.contains(&format!("\\x{}", row["market_id"].as_str().unwrap_or(""))),
                        "history unsupported: unrelated fee owner trade");
                }
                let row = after.as_ref().context("history unsupported: fee owner trade deletion")?;
                if let Some(before) = before.as_ref() {
                    anyhow::ensure!(["source_action_id", "fill_index", "party"].iter().all(|key| before[*key] == row[*key]),
                        "history unsupported: fee owner trade identity changed");
                }
                anyhow::ensure!(fee_trades::historical_owner_row(conn, body, row).await?,
                    "history integrity: fee owner trade differs from verified source action");
            }
            "indexer_deferred_decode_capacity" => {}
            _ => anyhow::bail!("history unsupported: template state mutation in {table}"),
        }
    }
    for (family, (before, after)) in metadata {
        if before.is_none() {
            let row = after
                .as_ref()
                .context("history unsupported: new covenant removed")?;
            anyhow::ensure!(
                output_families.contains(&family)
                    && row["genesis_txid"].as_str() == Some(&id)
                    && body
                        .outputs
                        .iter()
                        .any(|o| Some(o.index) == row["genesis_vout"].as_u64()),
                "history unsupported: new covenant outside creator genesis scope"
            );
        }
        anyhow::ensure!(
            before.is_none()
                || metadata_preserved(
                    conn,
                    before.as_ref().unwrap(),
                    after.as_ref().context("history metadata removed")?,
                    body
                )
                .await?,
            "history unsupported: existing shared metadata would change: {}",
            after.as_ref().and_then(Value::as_object).map(|row| row.keys().filter(|key| before.as_ref().and_then(|b| b.get(*key)) != row.get(*key)).cloned().collect::<Vec<_>>().join(",")).unwrap_or_default()
        );
    }
    Ok(())
}

pub(super) async fn guard_coverage(conn: &mut sqlx::PgConnection) -> Result<i64> {
    let guarded:bool=sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace \
         WHERE n.nspname='public' AND c.relkind IN ('r','p') AND c.relname<>'_sqlx_migrations' AND NOT EXISTS( \
         SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND t.tgname='shadow_v2_write' \
         AND t.tgenabled IN ('O','A') AND t.tgfoid='shadow_v2.guard_write()'::regprocedure))")
        .fetch_one(&mut *conn).await?;
    anyhow::ensure!(
        guarded,
        "history unsupported: incomplete canonical undo guards"
    );
    Ok(
        sqlx::query_scalar("SELECT coalesce(max(id),0) FROM shadow_v2.undo")
            .fetch_one(conn)
            .await?,
    )
}

// Only exact first interpretation is allowed. Existing constructor/state values
// never gain arbitrary keys or get overwritten by an older transaction.
async fn metadata_preserved(
    conn: &mut sqlx::PgConnection,
    before: &Value,
    after: &Value,
    body: &RestTransaction,
) -> Result<bool> {
    if before == after {
        return Ok(true);
    }
    let mut unmatched = before.clone();
    if before["classification_kind"] == "unknown" && before["classification_status"] == "unrevealed"
    {
        unmatched["classification_status"] = Value::String("unmatched".into());
        if unmatched == *after {
            return Ok(true);
        }
    }
    if before.get("template_name") != Some(&Value::Null)
        || before.get("constructor_args") != Some(&Value::Null)
        || before["classification_kind"] != "unknown"
        || after["template_name"] != "KCC20"
        || after["classification_kind"] != "covenant"
        || after["classification_status"] != "matched"
    {
        return Ok(false);
    }
    let registry = default_registry();
    for input in &body.inputs {
        if before["genesis_txid"] != format!("\\x{}", input.previous_outpoint_hash)
            || before["genesis_vout"].as_i64() != Some(input.previous_outpoint_index.parse()?)
        {
            continue;
        }
        let signature = hex::decode(&input.signature_script)?;
        let Some(reveal) = extract_last_push(&signature) else {
            continue;
        };
        if before["script_hash"] != format!("\\x{}", hex::encode(blake2b_256(&reveal))) {
            continue;
        }
        let retained:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block AND b.is_chain_block WHERE u.txid=$1 AND u.vout=$2 AND u.created_block=$3 AND u.covenant_id=$4 AND u.script_pubkey=$5)")
            .bind(hex::decode(&input.previous_outpoint_hash)?).bind(input.previous_outpoint_index.parse::<i32>()?)
            .bind(hex::decode(before["genesis_block"].as_str().context("history genesis block missing")?.trim_start_matches("\\x"))?)
            .bind(hex::decode(before["covenant_id"].as_str().context("history family missing")?.trim_start_matches("\\x"))?)
            .bind(hex::decode(format!("aa20{}87",hex::encode(blake2b_256(&reveal))))?).fetch_one(&mut *conn).await?;
        if !retained {
            continue;
        }
        let Some(decoder) = registry.find_for_reveal(&reveal) else {
            continue;
        };
        if decoder.name() != "KCC20" {
            continue;
        }
        // The normal native classifier combines the authenticated opening with
        // this accepted transaction's decoded action. Reproduce that exact
        // interpretation rather than comparing against the opening alone.
        let mut interpreted = Some(decoder.decode_constructor(&reveal)?);
        if let Some(action) = kcc20_standard::decode_action_args_for_reveal(&signature, &reveal)? {
            merge_json_object(&mut interpreted, action);
        }
        let constructor = interpreted.context("history native interpretation missing")?;
        if after["constructor_args"] != constructor {
            continue;
        }
        let mut expected = before.clone();
        for field in [
            "template_name",
            "constructor_args",
            "classification_kind",
            "classification_status",
        ] {
            expected[field] = after[field].clone();
        }
        if before["claim_verified"] == false && after["claim_verified"] == true {
            if before["claimed_template"] != "KCC20"
                || before.get("claim_verified_at_ms") != Some(&Value::Null)
            {
                return Ok(false);
            }
            let mut claim = before["claimed_args"].clone();
            let Some(object) = claim.as_object_mut() else {
                return Ok(false);
            };
            object.insert("v".into(), Value::from(1));
            let Ok(claim) = serde_json::from_value::<claim::ClaimedDeployment>(claim) else {
                return Ok(false);
            };
            if !claim_matches_decoded_for_template(&claim, "KCC20", &constructor) {
                return Ok(false);
            }
            expected["claim_verified"] = Value::Bool(true);
            expected["claim_verified_at_ms"] =
                Value::from(body.accepting_block_time.unwrap_or(body.block_time as u64));
        }
        return Ok(expected == *after);
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[sqlx::test(migrations = "./migrations")]
    async fn native_first_interpretation_requires_genesis_and_matching_claim(pool: PgPool) {
        let state = json!({"amount":"100","owner":"11".repeat(32),"ownerScheme":0,"borrowScheme":0,"borrowGuard":"00".repeat(32),"extensionCommitment":"22".repeat(32)});
        let reveal = kcc20_standard::script_for_state_value(&state).unwrap();
        let registry = default_registry();
        let constructor = registry
            .find_for_reveal(&reveal)
            .unwrap()
            .decode_constructor(&reveal)
            .unwrap();
        let hash = blake2b_256(&reveal);
        let script = hex::decode(format!("aa20{}87", hex::encode(hash))).unwrap();
        sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,1,1,ARRAY[]::bytea[],1,true,1)").bind(vec![1u8;32]).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms,claimed_template,claimed_args) VALUES($1,'fixture',0,$2,$3,0,$4,1,'KCC20',$5)")
            .bind(vec![0x66u8;32]).bind(hash.to_vec()).bind(vec![2u8;32]).bind(vec![1u8;32])
            .bind(json!({"tmpl":"KCC20","args":[{"name":"creator","type":"bytes","value":"99".repeat(32)}]})).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,created_block,status) VALUES($1,0,$2,'fixture',1,$3,$4,'active')")
            .bind(vec![2u8;32]).bind(vec![0x66u8;32]).bind(script).bind(vec![1u8;32]).execute(&pool).await.unwrap();
        sqlx::raw_sql(crate::shadow::MIGRATION).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO kcc20_holders(covenant_id,owner_identifier,identifier_type,amount_total,utxo_count,is_minter,last_change_ms) VALUES($1,$2,0,100,1,false,9000)").bind(vec![0x66u8;32]).bind(vec![0x11u8;32]).execute(&pool).await.unwrap();
        assert_eq!(holder_refresh_time(&mut *pool.acquire().await.unwrap(),&[0x66u8;32],0,3).await.unwrap(),9000,"current holder time must survive even without a holder undo preimage");
        let before: Value =
            sqlx::query_scalar("SELECT to_jsonb(c) FROM covenants c WHERE covenant_id=$1")
                .bind(vec![0x66u8; 32])
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut after = before.clone();
        after["template_name"] = json!("KCC20");
        after["constructor_args"] = constructor;
        after["classification_kind"] = json!("covenant");
        after["classification_status"] = json!("matched");
        let mut signature = vec![0x4d];
        signature.extend((reveal.len() as u16).to_le_bytes());
        signature.extend(reveal);
        let mut body = RestTransaction {
            transaction_id: hex::encode([3u8; 32]),
            accepting_block_time: Some(3),
            inputs: vec![tn12_indexer_core::RestTxInput {
                previous_outpoint_hash: hex::encode([2u8; 32]),
                previous_outpoint_index: "0".into(),
                signature_script: hex::encode(signature),
                ..Default::default()
            }],
            ..Default::default()
        };
        let input:Value=sqlx::query_scalar("SELECT to_jsonb(u) FROM covenant_utxos u WHERE txid=$1 AND vout=0").bind(vec![2u8;32]).fetch_one(&pool).await.unwrap();
        let mut initialized=input.clone();
        let signature=hex::decode(&body.inputs[0].signature_script).unwrap();
        initialized["state"]=serde_json::to_value(kcc20_standard::decode_reveal_state(&extract_last_push(&signature).unwrap()).unwrap()).unwrap();
        assert!(native_state_initialized(&input,&initialized,&body).unwrap());
        let mut forged=initialized.clone();forged["state"]["amount"]=json!("999");
        assert!(!native_state_initialized(&input,&forged,&body).unwrap());
        assert!(!native_state_initialized(&initialized,&forged,&body).unwrap(),"known state cannot be overwritten");
        let mut wrong_script=input.clone();wrong_script["script_pubkey"]=json!("\\xaa20bad87");
        assert!(!native_state_initialized(&wrong_script,&initialized,&body).unwrap());
        let mut conn = pool.acquire().await.unwrap();
        assert!(metadata_preserved(&mut conn, &before, &after, &body)
            .await
            .unwrap());
        let mut forged = after.clone();
        forged["claim_verified"] = json!(true);
        forged["claim_verified_at_ms"] = json!(3);
        assert!(
            !metadata_preserved(&mut conn, &before, &forged, &body)
                .await
                .unwrap(),
            "a mismatched unchanged claim must not become verified"
        );
        body.inputs[0].previous_outpoint_index = "1".into();
        assert!(
            !metadata_preserved(&mut conn, &before, &after, &body)
                .await
                .unwrap(),
            "matching script on a different outpoint is not genesis proof"
        );
        body.inputs[0].previous_outpoint_index = "0".into();
        sqlx::query("UPDATE blocks SET is_chain_block=false")
            .execute(&mut *conn)
            .await
            .unwrap();
        assert!(
            !metadata_preserved(&mut conn, &before, &after, &body)
                .await
                .unwrap(),
            "removed genesis cannot classify a family"
        );
        let mut older = after.clone();
        older["constructor_args"]["state"]["owner"] = json!("55".repeat(32));
        assert!(
            !metadata_preserved(&mut conn, &after, &older, &body)
                .await
                .unwrap(),
            "older history cannot replace a known constructor"
        );
        let mut downgraded = after.clone();
        downgraded["classification_status"] = json!("unmatched");
        assert!(!metadata_preserved(&mut conn, &after, &downgraded, &body)
            .await
            .unwrap());
    }
}
