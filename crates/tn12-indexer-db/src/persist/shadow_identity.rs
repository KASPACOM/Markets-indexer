//! Raw-only identity obligations. Never invent or partially apply semantic state.
use super::*;

pub(super) async fn pending_raw_dependency(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<bool> {
    let any: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%')").fetch_one(&mut *conn).await?;
    if !any {
        return Ok(false);
    }
    let parents: Vec<Vec<u8>> = body
        .inputs
        .iter()
        .map(|i| hex::decode(&i.previous_outpoint_hash))
        .collect::<std::result::Result<_, _>>()?;
    let ids = deferred_decode::families(conn, std::slice::from_ref(body)).await?;
    Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE status='pending' AND reason LIKE 'identity_dependency:%' AND (txid=$1 OR txid=ANY($2) OR covenant_ids && $3))")
        .bind(hex::decode(&body.transaction_id)?).bind(parents).bind(ids).fetch_one(conn).await?)
}

pub(super) async fn missing_parent(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<Option<identity::MissingIdentityDependency>> {
    for input in &body.inputs {
        if !body.needs_input_identity(input) && !input.requires_covenant_identity() {
            continue;
        }
        let vout = input.previous_outpoint_index.parse::<i32>()?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=$1 AND vout=$2)",
        )
        .bind(hex::decode(&input.previous_outpoint_hash)?)
        .bind(vout)
        .fetch_one(&mut *conn)
        .await?;
        if !exists {
            return Ok(Some(identity::MissingIdentityDependency {
                txid: input.previous_outpoint_hash.clone(),
                vout,
            }));
        }
    }
    Ok(None)
}

pub(super) async fn retain(
    conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    body: &RestTransaction,
    missing: Option<&identity::MissingIdentityDependency>,
) -> Result<()> {
    let txid = hex::decode(&body.transaction_id)?;
    let block = hex::decode(
        body.accepting_block_hash
            .as_deref()
            .context("missing acceptance")?,
    )?;
    anyhow::ensure!(
        txid.len() == 32 && block.len() == 32 && body.is_accepted,
        "invalid identity obligation acceptance"
    );
    PgPersister::check_transaction_acceptance(conn, &txid, &block).await?;
    PgPersister::check_conflicting_output_content(conn, body).await?;
    let conflict: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE txid=$1 AND block_hash<>$2 AND status<>'reverted')")
        .bind(&txid).bind(&block).fetch_one(&mut **conn).await?;
    anyhow::ensure!(!conflict, "identity obligation acceptance conflict");
    // Deferral must not hide contradictory stored spends or authenticated reveals.
    for input in &body.inputs {
        let parent = hex::decode(&input.previous_outpoint_hash)?;
        let vout = input.previous_outpoint_index.parse::<i32>()?;
        anyhow::ensure!(parent.len() == 32 && vout >= 0, "invalid deferred outpoint");
        let row:Option<(Vec<u8>,i64,String,Option<Vec<u8>>,Option<Vec<u8>>,bool)>=sqlx::query_as("SELECT u.script_pubkey,u.amount_sompi,u.status,u.spent_by_txid,u.spent_block,b.is_chain_block FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.txid=$1 AND u.vout=$2")
            .bind(parent).bind(vout).fetch_optional(&mut **conn).await?;
        if let Some((script, amount, status, spender, spent_block, canonical)) = row {
            anyhow::ensure!(
                canonical
                    && ((status == "active" && spender.is_none() && spent_block.is_none())
                        || (status == "spent" && spender.is_some() && spent_block.is_some())),
                "deferred input has inconsistent canonical state"
            );
            if let Some(expected) = input.previous_outpoint_amount {
                anyhow::ensure!(
                    i64::try_from(expected)? == amount,
                    "deferred input amount conflicts with stored output"
                );
            }
            if let Some(expected) = input.previous_outpoint_script.as_deref() {
                anyhow::ensure!(
                    hex::decode(expected.strip_prefix("0000").unwrap_or(expected))? == script,
                    "deferred input script conflicts with stored output"
                );
            }
            anyhow::ensure!(
                spender.as_ref().is_none_or(|id| id == &txid)
                    && spent_block.as_ref().is_none_or(|id| id == &block),
                "deferred input conflicts with stored spend"
            );
            if let Some(expected) = p2sh_script_hash(&script) {
                let signature = hex::decode(&input.signature_script)?;
                let reveal =
                    extract_last_push(&signature).context("deferred input has no reveal")?;
                anyhow::ensure!(
                    blake2b_256(&reveal) == expected,
                    "deferred reveal does not match authenticated input"
                );
            }
        }
    }
    let score = i64::try_from(
        body.accepting_block_blue_score
            .context("missing acceptance score")?,
    )?;
    let time = i64::try_from(
        body.accepting_block_time
            .context("missing acceptance time")?,
    )?;
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,$2,0,ARRAY[]::bytea[],$3,true,$3) ON CONFLICT(hash) DO NOTHING")
        .bind(&block).bind(score).bind(time).execute(&mut **conn).await?;
    let ids = deferred_decode::families(&mut *conn, std::slice::from_ref(body)).await?;
    // Known families are not a complete scope proof when an input is absent.
    let reason = format!(
        "identity_dependency:{}",
        serde_json::json!({"scope":"unknown","missing":missing.map(|m|serde_json::json!({"txid":m.txid,"vout":m.vout})),"dependency":if missing.is_some(){"missing_parent"}else{"pending_parent_or_family"}})
    );
    deferred_decode::finish(&mut *conn, body, Some(&reason), &ids, false).await?;
    // Reacceptance can discover additional families. Never lose an earlier scope.
    sqlx::query("UPDATE indexer_deferred_decodes SET reason=$3,covenant_ids=ARRAY(SELECT DISTINCT x FROM unnest(covenant_ids || $4::bytea[]) AS x) WHERE txid=$1 AND block_hash=$2")
        .bind(txid).bind(block).bind(reason).bind(ids).execute(&mut **conn).await?;
    tracing::warn!(txid=%body.transaction_id,"identity dependency retained; unrelated ingestion continues");
    Ok(())
}
