//! Background preparation only. Repairs must be admitted by the canonical owner.
use super::*;

pub async fn prepare(pool: &PgPool, network: &str, once: bool) -> Result<()> {
    let mut lease = pool.acquire().await?;
    lease.close_on_drop();
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(73421005)")
        .fetch_one(&mut *lease)
        .await?;
    ensure!(locked, "history preparation worker already running");
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    loop {
        // A separate pool and persistent cursor isolate history errors from intake.
        let cursor: i64 = sqlx::query_scalar(
            "SELECT cursor FROM shadow_v2.worker_watermarks WHERE worker='history_prepare'",
        )
        .fetch_one(pool)
        .await?;
        let candidates = writer.shadow_identity_repair_candidates(cursor, 16).await?;
        let next = candidates.last().map_or(0, |(sequence, _)| *sequence);
        let mut tx = pool.begin().await?;
        for (_, txid) in candidates {
            sqlx::query(
                "INSERT INTO shadow_v2.repair_queue(txid) VALUES($1) ON CONFLICT(txid) DO UPDATE SET state='pending',plan_id=NULL,evidence=NULL,next_attempt_at=greatest(shadow_v2.repair_queue.next_attempt_at,clock_timestamp()+interval '5 seconds') WHERE shadow_v2.repair_queue.state='complete' OR (shadow_v2.repair_queue.state='admitted' AND EXISTS(SELECT 1 FROM shadow_v2.plans p WHERE p.id=shadow_v2.repair_queue.plan_id AND p.status='completed'))",
            )
            .bind(hex::decode(txid)?)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("UPDATE shadow_v2.worker_watermarks SET cursor=$1,updated_at=clock_timestamp() WHERE worker='history_prepare'")
            .bind(next).execute(&mut *tx).await?;
        tx.commit().await?;
        let ready: bool = sqlx::query_scalar("SELECT b.timestamp_ms >= (extract(epoch FROM clock_timestamp())*1000)::bigint-5000 FROM shadow_v2.control c JOIN blocks b ON b.hash=c.checkpoint_hash")
            .fetch_one(pool).await?;
        if ready {
            let pending: Vec<Vec<u8>> = sqlx::query_scalar("SELECT txid FROM shadow_v2.repair_queue WHERE state='pending' AND next_attempt_at<=clock_timestamp() ORDER BY next_attempt_at,txid LIMIT 2").fetch_all(pool).await?;
            // join! runs at most two bounded preparation futures, never state writes.
            let first = pending.first().cloned();
            let second = pending.get(1).cloned();
            let (a, b) = tokio::join!(
                prepare_one(pool, &writer, first),
                prepare_one(pool, &writer, second)
            );
            a?;
            b?;
        }
        if once {
            return Ok(());
        }
        tokio::select! { _=tokio::time::sleep(Duration::from_secs(5))=>{}, _=tokio::signal::ctrl_c()=>return Ok(()) }
    }
}

async fn prepare_one(pool: &PgPool, writer: &PgPersister, id: Option<Vec<u8>>) -> Result<()> {
    let Some(id) = id else {
        return Ok(());
    };
    let (hash, revision): (Vec<u8>, i64) =
        sqlx::query_as("SELECT checkpoint_hash,revision FROM shadow_v2.control")
            .fetch_one(pool)
            .await?;
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        writer.prepare_shadow_funding_repair(&hex::encode(&id)),
    )
    .await;
    match result {
        Ok(Ok(evidence)) => {
            sqlx::query("UPDATE shadow_v2.repair_queue SET state='prepared',base_hash=$2,base_revision=$3,evidence=$4,last_error=NULL,updated_at=clock_timestamp() WHERE txid=$1")
                .bind(id).bind(hash).bind(revision).bind(evidence).execute(pool).await?;
        }
        _ => {
            // Evidence absence remains a pending dependency, never a zero balance.
            sqlx::query("UPDATE shadow_v2.repair_queue SET attempts=attempts+1,next_attempt_at=clock_timestamp()+make_interval(secs=>least(300,power(2,least(attempts,8)))::int),last_error='available evidence incomplete or preparation deadline exceeded',updated_at=clock_timestamp() WHERE txid=$1")
                .bind(id).execute(pool).await?;
        }
    }
    Ok(())
}

/// Called only at an idle source boundary, by the one canonical committer.
pub async fn admit(pool: &PgPool, writer: &PgPersister, owner: &str) -> Result<Option<(i64, i64)>> {
    let mut tx = pool.begin().await?;
    let row: Option<(Vec<u8>,Vec<u8>,i64,Value)> = sqlx::query_as("SELECT txid,base_hash,base_revision,evidence FROM shadow_v2.repair_queue WHERE state='prepared' ORDER BY updated_at LIMIT 1 FOR UPDATE SKIP LOCKED")
        .fetch_optional(&mut *tx).await?;
    let Some((id, base, revision, evidence)) = row else {
        return Ok(None);
    };
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire($1)")
        .bind(owner)
        .fetch_one(&mut *tx)
        .await?;
    let (hash, score, current, active): (Vec<u8>, i64, i64, Option<i64>) = sqlx::query_as(
        "SELECT checkpoint_hash,checkpoint_score,revision,active_plan FROM shadow_v2.control",
    )
    .fetch_one(&mut *tx)
    .await?;
    if active.is_some() || hash != base || current != revision {
        tx.rollback().await?;
        sqlx::query("UPDATE shadow_v2.repair_queue SET state='pending',evidence=NULL,next_attempt_at=clock_timestamp()+interval '1 second' WHERE txid=$1 AND state='prepared'")
            .bind(id).execute(pool).await?;
        return Ok(None);
    }
    let checked = writer
        .prepare_shadow_funding_repair(&hex::encode(&id))
        .await?;
    ensure!(
        checked == evidence,
        "repair evidence changed before canonical admission"
    );
    let child_score = evidence["evidence"]["body"]["accepting_block_blue_score"]
        .as_i64()
        .context("missing repair score")?;
    ensure!(
        score.saturating_sub(child_score) >= 1000,
        "repair transaction is not mature"
    );
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,$3,$4)")
        .bind(epoch)
        .bind(hash)
        .bind(score)
        .bind(serde_json::json!([evidence]))
        .fetch_one(&mut *tx)
        .await?;
    // The durable plan now owns retries. A crash resumes its exact cursor.
    sqlx::query("UPDATE shadow_v2.repair_queue SET state='admitted',plan_id=$2,evidence=NULL,attempts=attempts+1,next_attempt_at=clock_timestamp()+interval '5 seconds',updated_at=clock_timestamp() WHERE txid=$1").bind(id).bind(plan).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some((epoch, plan)))
}
