//! A history-only proof that exact retained inputs bound a replay's scope.
//! This admits no missing parent state and never certifies family completeness.
use super::*;

pub(super) struct Scope {
    body: Value,
    parents: Vec<Vec<u8>>,
}

impl Scope {
    pub(super) async fn pending_dependency(
        &self,
        conn: &mut sqlx::PgConnection,
        body: &RestTransaction,
        before: i64,
    ) -> Result<bool> {
        anyhow::ensure!(
            self.body == serde_json::to_value(body)?,
            "history scope body changed"
        );
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes \
             WHERE status='pending' AND sequence<$1 AND (txid=$2 OR txid=ANY($3)))",
        )
        .bind(before)
        .bind(hex::decode(&body.transaction_id)?)
        .bind(&self.parents)
        .fetch_one(conn)
        .await?)
    }
}

/// First version deliberately admits only all-indexed P2SH inputs and native
/// continuation outputs plus unbound P2PK change. Ordinary funding hydration
/// retains its existing path.
/// Call again during canonical admission; a prepared marker is never a proof.
pub(super) async fn qualify(
    conn: &mut sqlx::PgConnection,
    body: &RestTransaction,
) -> Result<Option<Scope>> {
    if body.version != 1
        || body.inputs.is_empty()
        || body.inputs.len() > 256
        || body.outputs.len() > 32
        || serde_json::to_vec(body)?.len() > 2 * 1024 * 1024
    {
        return Ok(None);
    }
    let txid = hex::decode(&body.transaction_id)?;
    let Some(block) = body.accepting_block_hash.as_deref() else {
        return Ok(None);
    };
    let block = hex::decode(block)?;
    let mut keys = HashSet::new();
    let mut parents = Vec::new();
    let mut vouts = Vec::new();
    for input in &body.inputs {
        let parent = hex::decode(&input.previous_outpoint_hash)?;
        let vout = input.previous_outpoint_index.parse::<i32>()?;
        if parent.len() != 32 || vout < 0 || !keys.insert((parent.clone(), vout)) {
            return Ok(None);
        }
        parents.push(parent);
        vouts.push(vout);
    }
    type Row = (
        Vec<u8>,
        i32,
        Option<Vec<u8>>,
        Vec<u8>,
        i64,
        String,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        bool,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT u.txid,u.vout,u.covenant_id,u.script_pubkey,u.amount_sompi,u.status,u.spent_by_txid,u.spent_block,b.is_chain_block \
         FROM unnest($1::bytea[],$2::integer[]) WITH ORDINALITY AS k(txid,vout,n) \
         JOIN covenant_utxos u ON u.txid=k.txid AND u.vout=k.vout JOIN blocks b ON b.hash=u.created_block ORDER BY k.n",
    ).bind(&parents).bind(vouts).fetch_all(&mut *conn).await?;
    if rows.len() != body.inputs.len() {
        return Ok(None);
    }
    let mut families = HashSet::new();
    for (input, (_, _, family, script, amount, status, spender, spent_block, canonical)) in
        body.inputs.iter().zip(rows)
    {
        let Some(family) = family else {
            return Ok(None);
        };
        let Some(hash) = p2sh_script_hash(&script) else {
            return Ok(None);
        };
        if !canonical
            || family.len() != 32
            || amount < 0
            || !((status == "active" && spender.is_none() && spent_block.is_none())
                || (status == "spent"
                    && spender.as_ref() == Some(&txid)
                    && spent_block.as_ref() == Some(&block)))
        {
            return Ok(None);
        }
        if input
            .previous_outpoint_amount
            .is_some_and(|v| i64::try_from(v).ok() != Some(amount))
        {
            return Ok(None);
        }
        if let Some(expected) = input.previous_outpoint_script.as_deref() {
            if hex::decode(expected.strip_prefix("0000").unwrap_or(expected))? != script {
                return Ok(None);
            }
        }
        let signature = hex::decode(&input.signature_script)?;
        let Some(reveal) = extract_last_push(&signature) else {
            return Ok(None);
        };
        if blake2b_256(&reveal) != hash {
            return Ok(None);
        }
        families.insert(family);
    }
    let mut output_indexes = HashSet::new();
    for output in &body.outputs {
        let script = hex::decode(&output.script_public_key)?;
        if !output_indexes.insert(output.index) || i64::try_from(output.amount).is_err() {
            return Ok(None);
        }
        if let Some(id) = output.canonical_covenant_id() {
            if !families.contains(&hex::decode(id)?) || p2sh_script_hash(&script).is_none() {
                return Ok(None);
            }
        } else if output.covenant.is_some()
            || output.covenant_id.is_some()
            || script.len() != 34
            || script[0] != 0x20
            || script[33] != 0xac
        {
            // Only ordinary unbound P2PK change has no new covenant identity.
            // Unknown scripts and malformed/native bindings remain ineligible.
            return Ok(None);
        }
    }
    Ok(Some(Scope {
        body: serde_json::to_value(body)?,
        parents,
    }))
}
