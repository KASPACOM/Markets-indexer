//! Per-fill accounting derived only after fee-role successor verification.
//! Keep actual ABI entrypoints intact; one leader action owns the ordered fills.
use anyhow::{Context, Result};
use serde_json::{json, Value};
use tn12_indexer_core::RestTransaction;

pub(super) fn records(
    entrypoint: &str,
    taker: Option<&Value>,
    sources: &[(usize, Value)],
    outputs: &[(i32, Value)],
) -> Result<Value> {
    let holders = outputs
        .iter()
        .filter(|(_, state)| state["mode"] == "0")
        .collect::<Vec<_>>();
    let count = if entrypoint == "crossWithBid" {
        1
    } else {
        sources.len()
    };
    anyhow::ensure!(
        count > 0 && holders.len() >= count,
        "missing authenticated trade holders"
    );
    let mut result = Vec::with_capacity(count);
    for (slot, (input, source)) in sources.iter().take(count).enumerate() {
        let (output, buyer) = holders[slot];
        let amount = buyer["amount"]
            .as_str()
            .context("trade amount")?
            .parse::<u128>()?;
        let available = source["amount"]
            .as_str()
            .context("source amount")?
            .parse::<u128>()?;
        let price = source["unitPrice"]
            .as_str()
            .context("trade price")?
            .parse::<u128>()?;
        let scale = source["priceScale"]
            .as_str()
            .context("trade price scale")?
            .parse::<u128>()?;
        anyhow::ensure!(
            amount > 0 && amount <= available && scale > 0,
            "invalid verified trade amount"
        );
        let product = amount.checked_mul(price).context("trade gross overflows")?;
        anyhow::ensure!(product % scale == 0, "trade gross is not exact");
        let (side, trader) = match entrypoint {
            "buyAsks" => ("buy", &buyer["owner"]),
            "sellIntoBids" => ("sell", &taker.context("seller authority")?["owner"]),
            "crossWithBid" => ("cross", &buyer["owner"]),
            _ => anyhow::bail!("unsupported fee trade leader"),
        };
        for owner in [&source["owner"], trader] {
            let text = owner.as_str().context("trade owner")?;
            anyhow::ensure!(
                text.len() == 64 && hex::decode(text)?.len() == 32,
                "invalid trade owner"
            );
        }
        result.push(
            json!({"slot":slot, "inputIndex":input, "buyerOutputIndex":output,
            "side":side, "maker":source["owner"], "taker":trader,
            "makerScheme":source["owner_scheme"], "takerScheme":if entrypoint == "sellIntoBids" { &taker.context("seller authority")?["owner_scheme"] } else { &buyer["owner_scheme"] },
            "canonicalTokenId":source["canonicalTokenId"], "amount":amount.to_string(),
            "unitPriceSompi":price.to_string(), "priceScale":scale.to_string(),
            "priceSompi":(product / scale).to_string()}),
        );
    }
    Ok(Value::Array(result))
}

pub(super) async fn annotate(
    conn: &mut sqlx::PgConnection,
    tx: &RestTransaction,
    block: &[u8],
    market: &[u8],
    leader: usize,
    mut records: Value,
) -> Result<bool> {
    for record in records.as_array_mut().context("fee trade record array")? {
        let index = usize::try_from(record["inputIndex"].as_u64().context("trade input")?)?;
        let input = tx.inputs.get(index).context("trade order input")?;
        record["orderId"] = json!(format!(
            "{}:{}",
            input.previous_outpoint_hash, input.previous_outpoint_index
        ));
    }
    let source = tx.inputs.get(leader).context("fee trade leader input")?;
    let changed = sqlx::query(
        "UPDATE covenant_actions SET decoded_args=decoded_args || jsonb_build_object('feeTrades',$1::jsonb) \
         WHERE covenant_id=$2 AND txid=$3 AND block_hash=$4 AND action='spend' \
         AND inputs->'previousOutpoint'->>'hash'=$5 AND inputs->'previousOutpoint'->>'index'=$6 \
         AND decoded_args->'feeTrades' IS DISTINCT FROM $1::jsonb")
        .bind(&records).bind(market).bind(hex::decode(&tx.transaction_id)?).bind(block)
        .bind(&source.previous_outpoint_hash).bind(&source.previous_outpoint_index)
        .execute(&mut *conn).await.context("annotate verified fee trade fills")?.rows_affected();
    anyhow::ensure!(changed <= 1, "fee trade leader matched duplicate actions");
    // This bounded materialization is part of the same commit as the verified
    // fill annotation. Source-action deletion cascades through both parties.
    let owner_sql = format!(r#"
        INSERT INTO kcc20_fee_owner_trades
          (source_action_id,fill_index,party,owner,owner_scheme,address,txid_hex,block_time_ms,
           canonical_token_id,market_id,amount,direction,entrypoint,input_outpoints,output_outpoints)
        {}
        ON CONFLICT (source_action_id,fill_index,party) DO UPDATE SET
          owner=EXCLUDED.owner,
          owner_scheme=EXCLUDED.owner_scheme,
          address=EXCLUDED.address,
          txid_hex=EXCLUDED.txid_hex,
          block_time_ms=EXCLUDED.block_time_ms,
          canonical_token_id=EXCLUDED.canonical_token_id,
          market_id=EXCLUDED.market_id,
          amount=EXCLUDED.amount,
          direction=EXCLUDED.direction,
          entrypoint=EXCLUDED.entrypoint,
          input_outpoints=EXCLUDED.input_outpoints,
          output_outpoints=EXCLUDED.output_outpoints
        WHERE (kcc20_fee_owner_trades.owner,kcc20_fee_owner_trades.owner_scheme,kcc20_fee_owner_trades.address,kcc20_fee_owner_trades.txid_hex,kcc20_fee_owner_trades.block_time_ms,kcc20_fee_owner_trades.canonical_token_id,kcc20_fee_owner_trades.market_id,kcc20_fee_owner_trades.amount,kcc20_fee_owner_trades.direction,kcc20_fee_owner_trades.entrypoint,kcc20_fee_owner_trades.input_outpoints,kcc20_fee_owner_trades.output_outpoints)
          IS DISTINCT FROM (EXCLUDED.owner,EXCLUDED.owner_scheme,EXCLUDED.address,EXCLUDED.txid_hex,EXCLUDED.block_time_ms,EXCLUDED.canonical_token_id,EXCLUDED.market_id,EXCLUDED.amount,EXCLUDED.direction,EXCLUDED.entrypoint,EXCLUDED.input_outpoints,EXCLUDED.output_outpoints)
        "#, include_str!("queries/fee_owner_trade_rows.sql"));
    let owners = sqlx::query(sqlx::AssertSqlSafe(owner_sql)).bind(market).bind(hex::decode(&tx.transaction_id)?).bind(block)
        .bind(&source.previous_outpoint_hash).bind(&source.previous_outpoint_index)
        .execute(&mut *conn).await.context("persist fee trade owner history")?.rows_affected();
    Ok(changed > 0 || owners > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn order(amount: &str, owner: &str) -> Value {
        json!({"amount":amount,"owner":owner.repeat(32),"owner_scheme":0,"unitPrice":"30000000000000000",
            "priceScale":"100000000","canonicalTokenId":"33".repeat(32)})
    }
    fn holder(amount: &str, owner: &str) -> Value {
        let mut state = order(amount, owner);
        state["mode"] = json!("0");
        state
    }
    #[test]
    fn grouped_buy_records_each_seller_once_at_display_price() {
        let fills = records(
            "buyAsks",
            None,
            &[(0, order("3", "11")), (1, order("1", "22"))],
            &[(0, holder("2", "44")), (3, holder("1", "44"))],
        )
        .unwrap();
        assert_eq!(fills[0]["priceSompi"], "600000000");
        assert_eq!(fills[1]["priceSompi"], "300000000");
        assert_eq!(fills[0]["maker"], "11".repeat(32));
        assert_eq!(fills[1]["maker"], "22".repeat(32));
        assert_eq!(fills[1]["taker"], "44".repeat(32));
    }
    #[test]
    fn seller_change_is_not_an_extra_fill_and_cross_counts_once() {
        let seller = order("10", "11");
        let outputs = vec![(0, holder("2", "22")), (2, holder("8", "11"))];
        let fills = records(
            "sellIntoBids",
            Some(&seller),
            &[(1, order("2", "22"))],
            &outputs,
        )
        .unwrap();
        assert_eq!(fills.as_array().unwrap().len(), 1);
        assert_eq!(fills[0]["taker"], seller["owner"]);
        let cross = records(
            "crossWithBid",
            None,
            &[(0, order("2", "11")), (1, order("2", "22"))],
            &outputs[..1],
        )
        .unwrap();
        assert_eq!(cross.as_array().unwrap().len(), 1);
        assert_eq!(cross[0]["side"], "cross");
        assert!(records("buyAsks", None, &[(0, order("1", "11"))], &outputs[..1]).is_err());
    }
}

/// Check a historical derived row against the normal authenticated action projection.
pub(super) async fn historical_owner_row(
    conn: &mut sqlx::PgConnection, body: &RestTransaction, row: &Value,
) -> Result<bool> {
    if row["txid_hex"].as_str() != Some(body.transaction_id.as_str()) { return Ok(false); }
    let action: Option<(Vec<u8>, String, String)> = sqlx::query_as(
        "SELECT covenant_id,inputs->'previousOutpoint'->>'hash',inputs->'previousOutpoint'->>'index' \
         FROM covenant_actions WHERE id=$1 AND txid=$2 AND block_hash=$3 AND action='spend' \
         AND entrypoint IN ('buyAsks','sellIntoBids','crossWithBid')")
        .bind(row["source_action_id"].as_i64().context("history owner trade action missing")?)
        .bind(hex::decode(&body.transaction_id)?)
        .bind(hex::decode(body.accepting_block_hash.as_deref().context("history owner trade block missing")?)?)
        .fetch_optional(&mut *conn).await?;
    let Some((market, parent, vout)) = action else { return Ok(false); };
    if row["market_id"] != hex::encode(&market) { return Ok(false); }
    let query = format!("SELECT to_jsonb(r) FROM ({}) r WHERE source_action_id=$6 AND fill_index=$7 AND party=$8",
        include_str!("queries/fee_owner_trade_rows.sql"));
    let expected: Option<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(market).bind(hex::decode(&body.transaction_id)?)
        .bind(hex::decode(body.accepting_block_hash.as_deref().unwrap())?).bind(parent).bind(vout)
        .bind(row["source_action_id"].as_i64().unwrap())
        .bind(row["fill_index"].as_i64().context("history owner trade fill missing")?)
        .bind(row["party"].as_str().context("history owner trade party missing")?)
        .fetch_optional(conn).await?;
    Ok(expected.as_ref() == Some(row))
}
