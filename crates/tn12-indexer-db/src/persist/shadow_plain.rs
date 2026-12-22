//! Bounded no-covenant-effect batches. Canonical evidence and every cursor remain durable.
use super::*;
use sqlx::Row;

const MAX_STEPS: i64 = 128;
const MAX_BODY_BYTES: i32 = 128 * 1024;
const MAX_BATCH_BYTES: i64 = 256 * 1024;
const MAX_BATCH_INPUTS: usize = 512;

fn hash32(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn public_key_script(value: &str) -> bool {
    hex::decode(value).is_ok_and(|s| s.len() == 34 && s[0] == 0x20 && s[33] == 0xac)
}

pub(super) fn candidate(body: &RestTransaction, decoders: &DecoderRegistry) -> bool {
    body.version == 0
        && body.subnetwork_id == "0000000000000000000000000000000000000000"
        && body.payload.as_deref().is_none_or(str::is_empty)
        && body.is_accepted
        && hash32(&body.transaction_id)
        && body.accepting_block_hash.as_deref().is_some_and(hash32)
        && body
            .accepting_block_blue_score
            .is_some_and(|s| i64::try_from(s).is_ok())
        && body
            .accepting_block_time
            .is_some_and(|s| s > 0 && i64::try_from(s).is_ok())
        && !body.inputs.is_empty()
        && !body.outputs.is_empty()
        && body.inputs.iter().all(|i| {
            hash32(&i.previous_outpoint_hash)
                && i.previous_outpoint_index
                    .parse::<i32>()
                    .is_ok_and(|v| v >= 0)
                && i.sig_op_count.parse::<u8>().is_ok_and(|count| count > 0)
                && !i.requires_covenant_identity()
                && i.previous_outpoint_script
                    .as_deref()
                    .is_none_or(|s| public_key_script(s.strip_prefix("0000").unwrap_or(s)))
                && hex::decode(&i.signature_script).is_ok_and(|s| {
                    s.len() == 66 && s[0] == 0x41 && decoders.find_for_reveal(&s[1..]).is_none()
                })
        })
        && body.outputs.iter().enumerate().all(|(index, o)| {
            o.index == index as u64
                && o.covenant.is_none()
                && o.covenant_id.is_none()
                && i64::try_from(o.amount).is_ok()
                && public_key_script(&o.script_public_key)
        })
        && deferred_decode::unsupported_reason(body, decoders).is_none()
}

impl PgPersister {
    /// Return the number of consecutive proven-plain steps committed, or zero
    /// for scalar fallback. No covenant mutation, deferral or guard is skipped.
    pub async fn apply_shadow_plain_batch(
        &self,
        epoch: i64,
        plan: i64,
        cursor: i64,
    ) -> Result<i64> {
        let end = cursor
            .checked_add(MAX_STEPS)
            .context("shadow cursor overflow")?;
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let stored: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .fetch_one(&mut *tx)
            .await?;
        anyhow::ensure!(stored == cursor, "shadow plain batch is out of order");
        self.acquire_persist_writer_lock(&mut tx).await?;
        // Bound transferred JSON before decoding. A large or non-apply step
        // terminates the prefix; it is never omitted from the scalar path.
        let mut bodies = Vec::new();
        let mut batch_bytes = 0i64;
        let mut batch_inputs = 0usize;
        // Probe the first body before reading ahead, so a covenant-heavy window
        // does not repeatedly decode the next 128 bodies for scalar fallback.
        'prefix: for upper in [cursor + 1, end] {
            let rows = sqlx::query("WITH sized AS (SELECT ordinal,kind,evidence,octet_length(evidence::text) AS bytes FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal>=$2 AND ordinal<$3), bounded AS (SELECT *,sum(bytes) OVER (ORDER BY ordinal) AS running_bytes FROM sized) SELECT ordinal,kind,bytes,CASE WHEN bytes<=$4 AND running_bytes<=$5 THEN evidence ELSE NULL END AS evidence FROM bounded ORDER BY ordinal")
                .bind(plan).bind(cursor + bodies.len() as i64).bind(upper).bind(MAX_BODY_BYTES).bind(MAX_BATCH_BYTES - batch_bytes).fetch_all(&mut *tx).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                anyhow::ensure!(
                    row.get::<i64, _>("ordinal") == cursor + bodies.len() as i64,
                    "shadow plain prefix gap"
                );
                if row.get::<String, _>("kind") != "apply" {
                    break 'prefix;
                }
                let Some(evidence) = row.get::<Option<Value>, _>("evidence") else {
                    break 'prefix;
                };
                let body: RestTransaction = serde_json::from_value(evidence)?;
                if body.inputs.len() > MAX_BATCH_INPUTS - batch_inputs
                    || !candidate(&body, &self.decoders)
                {
                    break 'prefix;
                }
                batch_bytes += i64::from(row.get::<i32, _>("bytes"));
                batch_inputs += body.inputs.len();
                bodies.push(body);
            }
        }
        if bodies.is_empty() {
            tx.rollback().await?;
            return Ok(0);
        }
        let count = self
            .apply_shadow_plain_bodies(&mut tx, epoch, plan, cursor, &bodies)
            .await?;
        if count == 0 {
            tx.rollback().await?;
            return Ok(0);
        }
        tx.commit().await?;
        tracing::debug!(plan, cursor, count, "shadow plain transfer batch committed");
        Ok(count)
    }
    /// Caller holds the canonical fence and writer lock. No effects occur on
    /// fallback; a successful prefix records every acceptance and step cursor.
    pub(super) async fn apply_shadow_plain_bodies(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        epoch: i64,
        plan: i64,
        cursor: i64,
        bodies: &[RestTransaction],
    ) -> Result<i64> {
        let txids: Vec<Vec<u8>> = bodies
            .iter()
            .map(|b| hex::decode(&b.transaction_id))
            .collect::<std::result::Result<_, _>>()?;
        let hashes: Vec<Vec<u8>> = bodies
            .iter()
            .map(|b| hex::decode(b.accepting_block_hash.as_deref().unwrap()))
            .collect::<std::result::Result<_, _>>()?;
        let scores: Vec<i64> = bodies
            .iter()
            .map(|b| b.accepting_block_blue_score.unwrap() as i64)
            .collect();
        let times: Vec<i64> = bodies
            .iter()
            .map(|b| b.accepting_block_time.unwrap() as i64)
            .collect();
        let parents: Vec<Vec<u8>> = bodies
            .iter()
            .flat_map(|b| b.inputs.iter())
            .map(|input| hex::decode(&input.previous_outpoint_hash))
            .collect::<std::result::Result<_, _>>()?;
        let vouts: Vec<i32> = bodies
            .iter()
            .flat_map(|b| b.inputs.iter())
            .map(|input| input.previous_outpoint_index.parse())
            .collect::<std::result::Result<_, _>>()?;
        // Any stored involvement needs scalar processing, even if the source
        // presents a standard signature and public-key outputs.
        let involved: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=ANY($1)) OR EXISTS(SELECT 1 FROM covenant_actions WHERE txid=ANY($1)) OR EXISTS(SELECT 1 FROM covenants WHERE genesis_txid=ANY($1)) OR EXISTS(SELECT 1 FROM covenant_utxos u JOIN unnest($2::bytea[],$3::int[]) p(txid,vout) ON u.txid=p.txid AND u.vout=p.vout)")
            .bind(&txids).bind(&parents).bind(&vouts).fetch_one(&mut **tx).await?;
        let blocks_match: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM unnest($1::bytea[],$2::bigint[],$3::bigint[]) e(hash,score,time) LEFT JOIN blocks b ON b.hash=e.hash WHERE b.hash IS NULL OR NOT b.is_chain_block OR b.blue_score IS DISTINCT FROM e.score OR b.timestamp_ms IS DISTINCT FROM e.time)")
            .bind(&hashes).bind(scores).bind(times).fetch_one(&mut **tx).await?;
        if involved
            || !blocks_match
            || deferred_decode::pending_dependency(tx, &bodies, &[], None).await?
        {
            return Ok(0);
        }
        // Includes historical acceptance-map guards and block replacements.
        Self::check_transactions_acceptance(tx, &txids, &hashes).await?;
        let count = bodies.len() as i64;
        let cursors: Vec<i64> = (cursor..cursor + count).collect();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) SELECT $1,e.cursor,'accepted',e.txid,e.hash FROM unnest($2::bigint[],$3::bytea[],$4::bytea[]) e(cursor,txid,hash)")
            .bind(plan).bind(&cursors).bind(txids).bind(hashes).execute(&mut **tx).await?;
        // The fence and writer lock remain held for this entire transaction.
        // There are no public effects between these ordinals. Keep every step
        // journal/revision while avoiding repeated updates of the same rows.
        let recorded: i64 = sqlx::query_scalar(
            "WITH bumped AS (
                UPDATE shadow_v2.control
                SET revision=revision+$4, heartbeat_at=clock_timestamp()
                WHERE epoch=$1 AND active_plan=$2 AND owner_id IS NOT NULL
                  AND $4 BETWEEN 1 AND 128
                RETURNING revision
             ), advanced AS (
                UPDATE shadow_v2.plans p SET cursor=p.cursor+$4
                FROM bumped
                WHERE p.id=$2 AND p.status='applying' AND p.cursor=$3
                  AND p.cursor+$4<=p.step_count
                RETURNING p.cursor
             ), recorded AS (
                INSERT INTO shadow_v2.journal(plan_id,epoch,revision,cursor,phase)
                SELECT $2,$1,b.revision-$4+n.i,$3+n.i,'step'
                FROM bumped b CROSS JOIN advanced a
                CROSS JOIN generate_series(1::bigint,$4::bigint) n(i)
                ORDER BY n.i
                RETURNING id
             ) SELECT count(*) FROM recorded",
        )
        .bind(epoch)
        .bind(plan)
        .bind(cursor)
        .bind(count)
        .fetch_one(&mut **tx)
        .await?;
        anyhow::ensure!(recorded == count, "shadow plain progress update mismatch");
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn candidate_rejects_nonstandard_or_ambiguous_evidence() {
        let source = serde_json::json!({"transaction_id":"01".repeat(32),"subnetwork_id":"00".repeat(20),"version":0,"is_accepted":true,"payload":"","accepting_block_hash":"02".repeat(32),"accepting_block_blue_score":10,"accepting_block_time":1000,"inputs":[{"previous_outpoint_hash":"03".repeat(32),"previous_outpoint_index":"0","sig_op_count":"1","signature_script":format!("41{}","11".repeat(65))}],"outputs":[{"index":0,"amount":1,"script_public_key":format!("20{}ac","22".repeat(32))}]});
        let registry = tn12_indexer_decoder::default_registry();
        assert!(candidate(
            &serde_json::from_value(source.clone()).unwrap(),
            &registry
        ));
        let cases = [
            ("/version", serde_json::json!(1)),
            ("/is_accepted", serde_json::json!(false)),
            ("/payload", serde_json::json!("aa")),
            ("/transaction_id", serde_json::json!("invalid")),
            ("/accepting_block_time", serde_json::json!(null)),
            ("/inputs/0/signature_script", serde_json::json!("00")),
            ("/inputs/0/previous_outpoint_index", serde_json::json!("-1")),
            (
                "/inputs/0/previous_outpoint_script",
                serde_json::json!(format!("aa20{}87", "11".repeat(32))),
            ),
            (
                "/outputs/0/script_public_key",
                serde_json::json!(format!("aa20{}87", "11".repeat(32))),
            ),
            ("/outputs/0/index", serde_json::json!(3)),
        ];
        for (path, value) in cases {
            let mut altered = source.clone();
            if path == "/inputs/0/previous_outpoint_script" {
                altered["inputs"][0]["previous_outpoint_script"] = value;
            } else {
                *altered.pointer_mut(path).unwrap() = value;
            }
            assert!(
                !candidate(&serde_json::from_value(altered).unwrap(), &registry),
                "accepted {path}"
            );
        }
        let mut multi = source.clone();
        let mut input = multi["inputs"][0].clone();
        input["sig_op_count"] = serde_json::json!("2");
        multi["inputs"].as_array_mut().unwrap().push(input);
        assert!(candidate(
            &serde_json::from_value(multi.clone()).unwrap(),
            &registry
        ));
        for count in ["0", "256", "not-a-count", ""] {
            let mut bad = multi.clone();
            bad["inputs"][1]["sig_op_count"] = serde_json::json!(count);
            assert!(!candidate(&serde_json::from_value(bad).unwrap(), &registry));
        }
        multi["inputs"][1]["previous_outpoint_script"] =
            serde_json::json!(format!("aa20{}87", "11".repeat(32)));
        assert!(!candidate(
            &serde_json::from_value(multi).unwrap(),
            &registry
        ));
        let mut bound = source;
        bound["outputs"][0]["covenant_id"] = serde_json::json!("04".repeat(32));
        assert!(!candidate(
            &serde_json::from_value(bound).unwrap(),
            &registry
        ));
    }
}
