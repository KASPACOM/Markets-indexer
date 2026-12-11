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
            sqlx::query("SELECT shadow_v2.queue_repair($1)")
                .bind(hex::decode(txid)?)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("UPDATE shadow_v2.worker_watermarks SET cursor=$1,updated_at=clock_timestamp() WHERE worker='history_prepare'")
            .bind(next).execute(&mut *tx).await?;
        tx.commit().await?;
        let ready = checkpoint_is_fresh(pool).await?;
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

// A removed checkpoint block is a not-ready observation during recovery.
// Keep the control row mandatory, and propagate actual database errors.
async fn checkpoint_is_fresh(pool: &PgPool) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT COALESCE(b.timestamp_ms >= (extract(epoch FROM clock_timestamp())*1000)::bigint-5000,false) FROM shadow_v2.control c LEFT JOIN blocks b ON b.hash=c.checkpoint_hash")
        .fetch_one(pool).await?)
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
    let (source_epoch, invalid): (i64, bool) =
        sqlx::query_as("SELECT reorg_epoch,invalidation_pending FROM shadow_v2.serving")
            .fetch_one(&mut *tx)
            .await?;
    if invalid {
        return Ok(None);
    }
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
    let child_score = evidence["evidence"]["body"]["accepting_block_blue_score"].as_i64();
    if !child_score.is_some_and(|child| child >= 0 && score.saturating_sub(child) >= 1000) {
        tx.rollback().await?;
        defer_prepared(pool, &id, "repair transaction is not mature").await?;
        return Ok(None);
    }
    let checked = tokio::time::timeout(
        Duration::from_secs(3),
        writer.prepare_shadow_funding_repair(&hex::encode(&id)),
    )
    .await;
    if !matches!(checked, Ok(Ok(ref current)) if current == &evidence) {
        // Missing/changed evidence is an individual repair retry, not an intake
        // failure. Release canonical authority before rescheduling it.
        tx.rollback().await?;
        defer_prepared(
            pool,
            &id,
            "repair evidence changed, unavailable, or timed out",
        )
        .await?;
        return Ok(None);
    }
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,$3,$4,$5)")
        .bind(epoch)
        .bind(hash)
        .bind(score)
        .bind(serde_json::json!([evidence]))
        .bind(source_epoch)
        .fetch_one(&mut *tx)
        .await?;
    // The durable plan now owns retries. A crash resumes its exact cursor.
    sqlx::query("UPDATE shadow_v2.repair_queue SET state='admitted',plan_id=$2,evidence=NULL,attempts=attempts+1,next_attempt_at=clock_timestamp()+interval '5 seconds',updated_at=clock_timestamp() WHERE txid=$1").bind(id).bind(plan).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some((epoch, plan)))
}

async fn defer_prepared(pool: &PgPool, id: &[u8], reason: &str) -> Result<()> {
    sqlx::query("UPDATE shadow_v2.repair_queue SET state='pending',evidence=NULL,attempts=attempts+1,next_attempt_at=clock_timestamp()+make_interval(secs=>least(300,power(2,least(attempts+1,8)))::int),last_error=$2,updated_at=clock_timestamp() WHERE txid=$1 AND state='prepared'")
        .bind(id).bind(reason).execute(pool).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn readiness_fixture(pool: &PgPool) {
        sqlx::raw_sql(shadow::MIGRATION).execute(pool).await.unwrap();
        sqlx::raw_sql("CREATE TABLE blocks(hash bytea PRIMARY KEY,timestamp_ms bigint NOT NULL); UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex')")
            .execute(pool).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn missing_checkpoint_block_defers_and_recovers_without_restart(pool: PgPool) {
        readiness_fixture(&pool).await;
        assert!(!checkpoint_is_fresh(&pool).await.unwrap());
        sqlx::query("INSERT INTO blocks SELECT checkpoint_hash,(extract(epoch FROM clock_timestamp())*1000)::bigint FROM shadow_v2.control")
            .execute(&pool).await.unwrap();
        assert!(checkpoint_is_fresh(&pool).await.unwrap());
        sqlx::query("UPDATE blocks SET timestamp_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint-10000")
            .execute(&pool).await.unwrap();
        assert!(!checkpoint_is_fresh(&pool).await.unwrap());
        sqlx::query("DELETE FROM blocks").execute(&pool).await.unwrap();
        assert!(!checkpoint_is_fresh(&pool).await.unwrap());
        sqlx::query("INSERT INTO blocks SELECT checkpoint_hash,(extract(epoch FROM clock_timestamp())*1000)::bigint FROM shadow_v2.control")
            .execute(&pool).await.unwrap();
        assert!(checkpoint_is_fresh(&pool).await.unwrap());
    }

    #[sqlx::test(migrations = false)]
    async fn missing_control_and_database_failures_are_still_errors(pool: PgPool) {
        readiness_fixture(&pool).await;
        sqlx::query("DELETE FROM shadow_v2.control").execute(&pool).await.unwrap();
        let error = checkpoint_is_fresh(&pool).await.unwrap_err();
        assert!(matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::RowNotFound)));
        sqlx::query("INSERT INTO shadow_v2.control DEFAULT VALUES").execute(&pool).await.unwrap();
        sqlx::query("DROP TABLE blocks").execute(&pool).await.unwrap();
        let error = checkpoint_is_fresh(&pool).await.unwrap_err();
        assert!(matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(_))));
    }

    #[sqlx::test(migrations = false)]
    async fn immature_unavailable_and_locked_repairs_do_not_hold_canonical_progress(pool: PgPool) {
        sqlx::raw_sql(shadow::MIGRATION)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001'); UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=2000,source_validated=true,seed_manifest='{\"decoder_revision\":\"fixture\"}'; CREATE TABLE blocks(hash bytea PRIMARY KEY,is_chain_block boolean); CREATE TABLE indexer_deferred_decodes(txid bytea,raw_transaction jsonb,sequence bigint,block_hash bytea,status text,reason text)")
            .execute(&pool).await.unwrap();
        let mut migration = pool.begin().await.unwrap();
        sqlx::raw_sql(include_str!(
            "../../tn12-indexer-db/shadow-migrations/003_worker_split.sql"
        ))
        .execute(&mut *migration)
        .await
        .unwrap();
        migration.commit().await.unwrap();
        let writer = PgPersister::new(pool.clone());
        for (id, score, locked) in [(1_u8, 1999, false), (2, 1000, false), (3, 1000, true)] {
            let evidence =
                serde_json::json!({"evidence":{"body":{"accepting_block_blue_score":score}}});
            sqlx::query("INSERT INTO shadow_v2.repair_queue(txid,state,base_hash,base_revision,evidence) VALUES($1,'prepared',$2,0,$3)")
                .bind(vec![id;32]).bind(vec![0_u8;32]).bind(evidence).execute(&pool).await.unwrap();
            let mut blocker = pool.begin().await.unwrap();
            if locked {
                sqlx::query("LOCK TABLE indexer_deferred_decodes IN ACCESS EXCLUSIVE MODE")
                    .execute(&mut *blocker)
                    .await
                    .unwrap();
            }
            let result =
                tokio::time::timeout(Duration::from_secs(5), admit(&pool, &writer, "repair-test"))
                    .await
                    .expect("repair admission exceeded its bound")
                    .unwrap();
            assert!(result.is_none());
            blocker.rollback().await.unwrap();
            let row:(String,i32,bool)=sqlx::query_as("SELECT state,attempts,next_attempt_at>clock_timestamp() FROM shadow_v2.repair_queue WHERE txid=$1")
                .bind(vec![id;32]).fetch_one(&pool).await.unwrap();
            assert_eq!(row, ("pending".into(), 1, true));
            let free: bool = sqlx::query_scalar(
                "SELECT owner_id IS NULL AND active_plan IS NULL FROM shadow_v2.control",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(free, "deferred repair retained canonical authority");
        }
        // Unrelated canonical progress can proceed immediately after the retries.
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('canonical')")
            .fetch_one(&pool)
            .await
            .unwrap();
        let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$2,2000,'[]')")
            .bind(epoch)
            .bind(vec![0_u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,'ingestor')")
            .bind(epoch)
            .bind(plan)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("SELECT shadow_v2.complete_canonical($1,$2,0)")
            .bind(epoch)
            .bind(plan)
            .execute(&pool)
            .await
            .unwrap();
    }
}
