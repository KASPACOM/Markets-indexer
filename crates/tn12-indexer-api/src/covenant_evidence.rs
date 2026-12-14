//! Bounded retained evidence observations. These never certify token compatibility.
use super::AppState;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Candidate {
    txid: String,
    blue_score: i64,
    origin: &'static str,
}
#[derive(Default, Deserialize)]
pub(crate) struct Page {
    after: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[serde(tag = "phase", deny_unknown_fields)]
enum Cursor {
    Active { score: i64, txid: String, vout: i32 },
    Deferred { sequence: i64 },
}
fn bad() -> (StatusCode, String) {
    (
        StatusCode::BAD_REQUEST,
        "Invalid evidence cursor or covenant ID".into(),
    )
}
fn parse_id(id: &str) -> Result<Vec<u8>, (StatusCode, String)> {
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad());
    }
    hex::decode(id).map_err(|_| bad())
}
fn decode_cursor(after: Option<&str>) -> Result<Cursor, (StatusCode, String)> {
    let Some(after) = after else {
        return Ok(Cursor::Active {
            score: i64::MAX,
            txid: "ff".repeat(32),
            vout: i32::MAX,
        });
    };
    if after.len() > 512 {
        return Err(bad());
    }
    let cursor: Cursor =
        serde_json::from_slice(&hex::decode(after).map_err(|_| bad())?).map_err(|_| bad())?;
    match &cursor {
        Cursor::Active { score, txid, vout } => {
            parse_id(txid)?;
            if *score < 0 || *vout < 0 {
                return Err(bad());
            }
        }
        Cursor::Deferred { sequence } => {
            if *sequence < 0 {
                return Err(bad());
            }
        }
    }
    Ok(cursor)
}
fn encode_cursor(cursor: Cursor) -> String {
    hex::encode(serde_json::to_vec(&cursor).expect("fixed cursor is serializable"))
}

pub(crate) async fn lookup(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(page): Query<Page>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let id = parse_id(&id)?;
    let cursor = decode_cursor(page.after.as_deref())?;
    let p = state.persister.as_ref().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "Evidence locator requires PostgreSQL".into(),
    ))?;
    let mut tx = p.pool().begin().await.map_err(super::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(super::internal)?;
    sqlx::query("SET LOCAL statement_timeout = '2s'")
        .execute(&mut *tx)
        .await
        .map_err(super::internal)?;
    let active_complete: bool = sqlx::query_scalar("SELECT COALESCE((SELECT phase='ready' FROM covenant_active_output_order_progress WHERE singleton),false)")
        .fetch_one(&mut *tx).await.map_err(super::internal)?;
    let mut candidates = Vec::new();
    let next = match cursor {
        Cursor::Active { score, txid, vout } => {
            // Existing family/order index permits an early five-row stop.
            let rows=sqlx::query("SELECT encode(txid,'hex') AS txid,blue_score,vout FROM covenant_active_output_order AS outputs WHERE covenant_id=$1 AND (blue_score,outputs.txid,vout)<($2,$3,$4) ORDER BY blue_score DESC,outputs.txid DESC,vout DESC LIMIT 5")
                .bind(&id).bind(score).bind(parse_id(&txid)?).bind(vout).fetch_all(&mut *tx).await.map_err(super::internal)?;
            let more = rows.len() == 5;
            let mut last = None;
            for row in rows.into_iter().take(4) {
                let txid: String = row.try_get("txid").map_err(super::internal)?;
                let score: i64 = row.try_get("blue_score").map_err(super::internal)?;
                last = Some(Cursor::Active {
                    score,
                    txid: txid.clone(),
                    // Recovery consumes the whole transaction. Skip all remaining
                    // outputs of the last emitted transaction on the next page.
                    vout: 0,
                });
                if !candidates.iter().any(|c: &Candidate| c.txid == txid) {
                    candidates.push(Candidate {
                        txid,
                        blue_score: score,
                        origin: "current_output",
                    });
                }
            }
            Some(encode_cursor(if more {
                last.expect("five rows include a continuation")
            } else {
                Cursor::Deferred { sequence: 0 }
            }))
        }
        Cursor::Deferred { sequence } => {
            // Scan a bounded sequence prefix before filtering. This avoids sorting
            // an unbounded GIN match set and preserves progress across nonmatches.
            let rows=sqlx::query("SELECT sequence,encode(txid,'hex') AS txid,blue_score,status,covenant_ids @> ARRAY[$1]::bytea[] AS matches FROM indexer_deferred_decodes WHERE sequence>$2 ORDER BY sequence LIMIT 129")
                .bind(&id).bind(sequence).fetch_all(&mut *tx).await.map_err(super::internal)?;
            let count = rows.len();
            let mut consumed = 0;
            let mut last = sequence;
            for row in rows.into_iter().take(128) {
                consumed += 1;
                last = row.try_get("sequence").map_err(super::internal)?;
                let status: String = row.try_get("status").map_err(super::internal)?;
                let matches: bool = row.try_get("matches").map_err(super::internal)?;
                if status == "pending" && matches {
                    candidates.push(Candidate {
                        txid: row.try_get("txid").map_err(super::internal)?,
                        blue_score: row.try_get("blue_score").map_err(super::internal)?,
                        origin: "deferred_decode",
                    });
                    if candidates.len() == 4 {
                        break;
                    }
                }
            }
            (consumed < count).then(|| encode_cursor(Cursor::Deferred { sequence: last }))
        }
    };
    tx.commit().await.map_err(super::internal)?;
    Ok(Json(
        serde_json::json!({"network":state.network_id,"covenantId":hex::encode(id),"transactions":candidates,
        "truncated":next.is_some(),"nextAfter":next,"historyComplete":false,"activeEvidenceComplete":active_complete,"scope":"retained_evidence","requiresSourceVerification":true}),
    ))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_invalid_cursors_and_ids() {
        assert!(parse_id(&"ab".repeat(32)).is_ok());
        assert!(parse_id(&"g".repeat(64)).is_err());
        assert!(decode_cursor(Some("bad")).is_err());
        assert!(decode_cursor(Some(&encode_cursor(Cursor::Deferred { sequence: -1 }))).is_err());
    }
}
