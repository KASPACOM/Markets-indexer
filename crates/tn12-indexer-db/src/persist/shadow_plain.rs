//! Bounded no-covenant-effect batches. Canonical evidence and every cursor remain durable.
use super::*;
use sqlx::Row;
use std::collections::HashMap;

const MAX_STEPS: i64 = 128;
const MAX_BODY_BYTES: i32 = 128 * 1024;
const MAX_BATCH_BYTES: i64 = 256 * 1024;
const MAX_BATCH_INPUTS: usize = 512;

fn hash32(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn public_key_script(value: &str) -> bool {
    hex::decode(value).is_ok_and(|script| public_key_script_bytes(&script))
}

fn public_key_script_bytes(script: &[u8]) -> bool {
    script.len() == 34 && script[0] == 0x20 && script[33] == 0xac
}

pub(super) struct AuthenticatedPlainOutput {
    pub(super) amount: u64,
    pub(super) script: Vec<u8>,
    pub(super) address: Option<String>,
}

fn input_matches_plain_output(
    input: &tn12_indexer_core::RestTxInput,
    amount: u64,
    script: &[u8],
    address: Option<&str>,
) -> bool {
    public_key_script_bytes(script)
        && input.previous_outpoint_amount.is_none_or(|value| value == amount)
        && input.previous_outpoint_script.as_deref().is_none_or(|value| {
            hex::decode(value.strip_prefix("0000").unwrap_or(value))
                .is_ok_and(|value| value == script)
        })
        && input
            .previous_outpoint_address
            .as_deref()
            .zip(address)
            .is_none_or(|(actual, expected)| actual == expected)
}

/// Fill only the source metadata proven by an immutable plain-output fact.
/// This deliberately does not create a historical transaction body or a
/// funding-repair proof; callers still need the normal identity checks.
pub(super) fn hydrate_input_from_authenticated_plain_output(
    input: &mut tn12_indexer_core::RestTxInput,
    output: &AuthenticatedPlainOutput,
) -> Result<()> {
    if let Some(script) = input.previous_outpoint_script.as_deref() {
        anyhow::ensure!(
            hex::decode(script.strip_prefix("0000").unwrap_or(script))? == output.script,
            "funding input script conflicts with authenticated plain output"
        );
    }
    anyhow::ensure!(
        input
            .previous_outpoint_amount
            .is_none_or(|amount| amount == output.amount),
        "funding input amount conflicts with authenticated plain output"
    );
    if let (Some(actual), Some(expected)) = (
        &input.previous_outpoint_address,
        &output.address,
    ) {
        anyhow::ensure!(
            actual == expected,
            "funding input address conflicts with authenticated plain output"
        );
    }
    input.previous_outpoint_script = Some(hex::encode(&output.script));
    input.previous_outpoint_amount = Some(output.amount);
    input.previous_outpoint_address = output.address.clone();
    Ok(())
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
        Ok(self.try_shadow_plain_window(epoch, plan, cursor).await?.0)
    }

    /// Process one bounded window, returning (processed steps, plain steps).
    /// A denied candidate prefix uses scalar processing once per ordinal instead
    /// of repeatedly probing overlapping windows. Each scalar commit retains its
    /// own fence, ordering, recovery and deferral checks.
    pub async fn apply_shadow_ingestion_window(
        &self,
        epoch: i64,
        plan: i64,
        cursor: i64,
    ) -> Result<(i64, i64)> {
        let (committed, examined) = self.try_shadow_plain_window(epoch, plan, cursor).await?;
        if committed > 0 {
            return Ok((committed, committed));
        }
        let count = examined.max(1);
        for ordinal in cursor..cursor + count {
            self.apply_shadow_prepared_step(epoch, plan, ordinal).await?;
        }
        Ok((count, 0))
    }

    // The second count carries the denied prefix to the caller. It is local to
    // this attempt, never a cached classification or permission to skip work.
    async fn try_shadow_plain_window(
        &self,
        epoch: i64,
        plan: i64,
        cursor: i64,
    ) -> Result<(i64, i64)> {
        let end = cursor
            .checked_add(MAX_STEPS)
            .context("shadow cursor overflow")?;
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        // Preparation reads immutable evidence without holding the canonical
        // fence. A takeover or retirement is checked again before any effects.
        let classification_started = std::time::Instant::now();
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
            return Ok((0, 0));
        }
        tx.rollback().await?;
        tracing::debug!(
            stage = "plain_classification",
            transactions = bodies.len(),
            elapsed_us = classification_started.elapsed().as_micros() as u64,
            "shadow stage timing"
        );
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let stored: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .fetch_one(&mut *tx)
            .await?;
        if stored > cursor {
            tx.rollback().await?;
            return Ok((0, 0));
        }
        anyhow::ensure!(stored == cursor, "shadow plain batch is out of order");
        self.acquire_persist_writer_lock(&mut tx).await?;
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
            .bind(&txids).bind(&parents).bind(&vouts).fetch_one(&mut *tx).await?;
        let blocks_match: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM unnest($1::bytea[],$2::bigint[],$3::bigint[]) e(hash,score,time) LEFT JOIN blocks b ON b.hash=e.hash WHERE b.hash IS NULL OR NOT b.is_chain_block OR b.blue_score IS DISTINCT FROM e.score OR b.timestamp_ms IS DISTINCT FROM e.time)")
            .bind(&hashes).bind(scores).bind(times).fetch_one(&mut *tx).await?;
        if involved
            || !blocks_match
            || deferred_decode::pending_dependency(&mut tx, &bodies, &[], None).await?
            || !authenticated_plain_inputs(&mut tx, &bodies).await?
        {
            tx.rollback().await?;
            return Ok((0, bodies.len() as i64));
        }
        // Includes historical acceptance-map guards and block replacements.
        Self::check_transactions_acceptance(&mut tx, &txids, &hashes).await?;
        let count = bodies.len() as i64;
        let cursors: Vec<i64> = (cursor..cursor + count).collect();
        sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) SELECT $1,e.cursor,'accepted',e.txid,e.hash FROM unnest($2::bigint[],$3::bytea[],$4::bytea[]) e(cursor,txid,hash)")
            .bind(plan).bind(&cursors).bind(txids).bind(hashes).execute(&mut *tx).await?;
        // The optional fact store is written only after the same fenced
        // acceptance/authentication checks that admitted these plain bodies.
        // It is a compaction prerequisite, never a permission to retire data.
        self.persist_authenticated_plain_output_facts(&mut tx, plan, cursor, &bodies)
            .await?;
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
        .fetch_one(&mut *tx)
        .await?;
        anyhow::ensure!(recorded == count, "shadow plain progress update mismatch");
        tx.commit().await?;
        tracing::debug!(plan, cursor, count, "shadow plain transfer batch committed");
        Ok((count, count))
    }
}

pub(super) async fn authenticated_plain_output_facts(
    conn: &mut sqlx::PgConnection,
    parents: &[Vec<u8>],
) -> Result<HashMap<(Vec<u8>, i32), AuthenticatedPlainOutput>> {
    let installed: bool = sqlx::query_scalar(
        "SELECT to_regclass('shadow_v2.authenticated_plain_outputs') IS NOT NULL",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !installed {
        return Ok(HashMap::new());
    }
    let rows: Vec<(Vec<u8>, i32, i64, Vec<u8>, Option<String>, Vec<u8>)> = sqlx::query_as(
        "WITH current_facts AS ( \
           SELECT DISTINCT ON (f.txid,f.vout) \
                  f.txid,f.vout,f.amount_sompi,f.script_pubkey, \
                  f.script_public_key_address,f.evidence_digest \
             FROM shadow_v2.authenticated_plain_outputs f \
             JOIN shadow_v2.identity i ON i.network=f.network \
             JOIN shadow_v2.acceptance_events a \
               ON a.plan_id=f.acceptance_plan_id AND a.cursor=f.acceptance_cursor \
              AND a.kind='accepted' AND a.txid=f.txid \
              AND a.block_hash=f.acceptance_block_hash \
             JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block \
            WHERE f.txid=ANY($1::bytea[]) \
              AND NOT EXISTS ( \
                  SELECT 1 FROM shadow_v2.acceptance_events newer \
                  JOIN blocks newer_block ON newer_block.hash=newer.block_hash \
                                           AND newer_block.is_chain_block \
                   WHERE newer.txid=f.txid AND newer.kind='accepted' \
                     AND (newer.plan_id,newer.cursor)>(a.plan_id,a.cursor) \
              ) \
            ORDER BY f.txid,f.vout,f.acceptance_plan_id DESC,f.acceptance_cursor DESC \
         ) SELECT txid,vout,amount_sompi,script_pubkey,script_public_key_address,evidence_digest \
             FROM current_facts",
    )
    .bind(parents)
    .fetch_all(&mut *conn)
    .await?;
    let mut facts = HashMap::new();
    for (txid, vout, amount, script, address, evidence_digest) in rows {
        anyhow::ensure!(
            txid.len() == 32
                && vout >= 0
                && amount >= 0
                && evidence_digest.len() == 32
                && public_key_script_bytes(&script),
            "invalid authenticated plain-output fact"
        );
        anyhow::ensure!(
            facts
                .insert(
                    (txid, vout),
                    AuthenticatedPlainOutput {
                        amount: amount as u64,
                        script,
                        address,
                    },
                )
                .is_none(),
            "duplicate current authenticated plain-output fact"
        );
    }
    Ok(facts)
}

/// A P2PK-looking signature is not proof of the previous locking script. Use
/// canonical retained bodies, their immutable authenticated output facts, and
/// earlier outputs in this batch—never a negative cache hit or source-supplied
/// prevout hints. Missing proof takes the normal full-processing path; it is
/// not silently discarded.
async fn authenticated_plain_inputs(
    conn: &mut sqlx::PgConnection,
    bodies: &[RestTransaction],
) -> Result<bool> {
    let parents: Vec<Vec<u8>> = bodies
        .iter()
        .flat_map(|b| &b.inputs)
        .map(|i| hex::decode(&i.previous_outpoint_hash))
        .collect::<std::result::Result<std::collections::BTreeSet<_>, _>>()?
        .into_iter()
        .collect();
    // At most MAX_BATCH_INPUTS parent lookups. Bound aggregate bytes in SQL,
    // before JSON materialization, even when individual retained bodies are huge.
    let rows: Vec<(Vec<u8>, Vec<u8>, Option<Value>)> = sqlx::query_as(
        "WITH found AS (
           SELECT p.txid,a.block_hash,s.evidence,octet_length(s.evidence::text)::bigint AS bytes
           FROM unnest($1::bytea[]) p(txid)
           JOIN LATERAL (
             SELECT a.plan_id,a.cursor,a.block_hash FROM shadow_v2.acceptance_events a
             JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block
             WHERE a.txid=p.txid AND a.kind='accepted'
             ORDER BY a.plan_id DESC,a.cursor DESC LIMIT 1
           ) a ON true
           JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor AND s.kind='apply'
         ), bounded AS (
           SELECT *,sum(bytes) OVER (ORDER BY txid) AS total_bytes FROM found
         ) SELECT txid,block_hash,CASE WHEN total_bytes<=2097152 THEN evidence END
           FROM bounded ORDER BY txid",
    )
    .bind(&parents)
    .fetch_all(&mut *conn)
    .await?;
    let mut known = HashMap::<Vec<u8>, RestTransaction>::new();
    for (id, block, evidence) in rows {
        let Some(evidence) = evidence else { continue };
        let parent: RestTransaction = serde_json::from_value(evidence)?;
        anyhow::ensure!(
            parent.is_accepted
                && hex::decode(&parent.transaction_id)? == id
                && parent
                    .accepting_block_hash
                    .as_deref()
                    .map(hex::decode)
                    .transpose()?
                    == Some(block),
            "plain funding evidence differs from canonical receipt"
        );
        known.insert(id, parent);
    }
    // Absent retained evidence is eligible for this narrow fallback only when
    // the optional store proves the exact current canonical acceptance. With no
    // migration, this is an empty map and the reference behavior is unchanged.
    let facts = authenticated_plain_output_facts(conn, &parents).await?;
    for body in bodies {
        for input in &body.inputs {
            let id = hex::decode(&input.previous_outpoint_hash)?;
            let index = input.previous_outpoint_index.parse::<i32>()?;
            let matches = if let Some(parent) = known.get(&id) {
                let mut outputs = parent.outputs.iter().filter(|output| output.index == index as u64);
                let Some(output) = outputs.next() else { return Ok(false) };
                outputs.next().is_none()
                    && output.covenant.is_none()
                    && output.covenant_id.is_none()
                    && hex::decode(&output.script_public_key).is_ok_and(|script| {
                        input_matches_plain_output(
                            input,
                            output.amount,
                            &script,
                            output.script_public_key_address.as_deref(),
                        )
                    })
            } else if let Some(fact) = facts.get(&(id, index)) {
                input_matches_plain_output(input, fact.amount, &fact.script, fact.address.as_deref())
            } else {
                false
            };
            if !matches {
                return Ok(false);
            }
        }
        known.insert(hex::decode(&body.transaction_id)?, body.clone());
    }
    Ok(true)
}

impl PgPersister {
    async fn persist_authenticated_plain_output_facts(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        plan: i64,
        cursor: i64,
        bodies: &[RestTransaction],
    ) -> Result<()> {
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regclass('shadow_v2.authenticated_plain_outputs') IS NOT NULL",
        )
        .fetch_one(&mut **conn)
        .await?;
        if !installed {
            return Ok(());
        }
        for (offset, body) in bodies.iter().enumerate() {
            let step_cursor = cursor
                .checked_add(i64::try_from(offset)?)
                .context("shadow plain fact cursor overflow")?;
            let txid = hex::decode(&body.transaction_id)?;
            let block = hex::decode(body.accepting_block_hash.as_deref().context("plain fact lacks acceptance")?)?;
            let evidence = serde_json::to_value(body)?;
            for output in &body.outputs {
                let affected = sqlx::query(
                    "INSERT INTO shadow_v2.authenticated_plain_outputs( \
                        network,txid,vout,acceptance_plan_id,acceptance_cursor, \
                        acceptance_block_hash,evidence_digest,amount_sompi,script_pubkey, \
                        script_public_key_address \
                     ) \
                     SELECT i.network,$1,$2,$3,$4,a.block_hash, \
                            pg_catalog.sha256(convert_to(s.evidence::text,'UTF8')),$5,decode($6,'hex'),$7 \
                       FROM shadow_v2.identity i \
                       JOIN shadow_v2.acceptance_events a \
                         ON a.plan_id=$3 AND a.cursor=$4 AND a.kind='accepted' \
                        AND a.txid=$1 AND a.block_hash=$8 \
                       JOIN shadow_v2.steps s \
                         ON s.plan_id=a.plan_id AND s.ordinal=a.cursor AND s.kind='apply' \
                      WHERE s.evidence=$9",
                )
                .bind(&txid)
                .bind(i32::try_from(output.index)?)
                .bind(plan)
                .bind(step_cursor)
                .bind(i64::try_from(output.amount)?)
                .bind(&output.script_public_key)
                .bind(&output.script_public_key_address)
                .bind(&block)
                .bind(&evidence)
                .execute(&mut **conn)
                .await?
                .rows_affected();
                anyhow::ensure!(
                    affected == 1,
                    "authenticated plain-output fact lacks exact fenced acceptance evidence"
                );
            }
        }
        Ok(())
    }
}
