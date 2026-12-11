//! Independent history preparation. Only the canonical loop calls apply_one.
use super::*;

pub async fn installed(pool: &PgPool) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT to_regclass('shadow_v2.history_control') IS NOT NULL")
            .fetch_one(pool)
            .await?,
    )
}

pub async fn prepare(pool: &PgPool, network: &str, once: bool) -> Result<()> {
    // Fail closed on an accidentally privileged worker deployment.
    let restricted: bool = sqlx::query_scalar("SELECT NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb AND NOT has_table_privilege(current_user,'public.covenant_utxos','INSERT,UPDATE,DELETE') AND NOT has_table_privilege(current_user,'shadow_v2.control','UPDATE') FROM pg_roles WHERE rolname=current_user")
        .fetch_one(pool).await?;
    ensure!(
        restricted,
        "history worker must use its restricted database login"
    );
    let owner = format!(
        "history-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    loop {
        let result: Result<()> = async {
            sqlx::query("SELECT shadow_v2.history_discover($1,16)").bind(shadow::repair_decoder_revision()).execute(pool).await?;
            let jobs: Vec<(i64,i64,i64,String)> = sqlx::query_as("SELECT id,lease_epoch,obligation_sequence,decoder_revision FROM shadow_v2.history_claim($1,2)").bind(&owner).fetch_all(pool).await?;
            let (a,b) = tokio::join!(prepare_one(pool,&writer,&owner,jobs.first()),prepare_one(pool,&writer,&owner,jobs.get(1)));
            a?; b?;
            Ok(())
        }.await;
        if once {
            return result;
        }
        if let Err(error) = result {
            tracing::warn!(error=%format!("{error:#}"),"history preparation failed; canonical ingestion independent");
        }
        tokio::select! { _=tokio::time::sleep(Duration::from_secs(2))=>{}, _=tokio::signal::ctrl_c()=>return Ok(()) }
    }
}

fn failure_kind(error: &str) -> &'static str {
    if error.contains("oversized") || error.contains("budget exceeded") {
        "oversized"
    } else if error.contains("integrity")
        || error.contains("conflict")
        || error.contains("mismatch")
    {
        "integrity"
    } else if error.contains("unsupported") {
        "unsupported"
    } else if error.contains("evidence changed") {
        "changed"
    } else {
        "unexpected"
    }
}

async fn prepare_one(
    pool: &PgPool,
    writer: &PgPersister,
    owner: &str,
    job: Option<&(i64, i64, i64, String)>,
) -> Result<()> {
    let Some((id, epoch, sequence, decoder)) = job else {
        return Ok(());
    };
    let result = writer.prepare_history_job(*sequence, decoder).await;
    let (kind, error) = match result {
        Ok(Some((evidence, affected, source_epoch))) => {
            // A lease lost to another worker cannot publish this preparation.
            let result = sqlx::query("SELECT shadow_v2.history_prepared($1,$2,$3,$4,$5,$6)")
                .bind(id)
                .bind(epoch)
                .bind(owner)
                .bind(evidence)
                .bind(affected)
                .bind(source_epoch)
                .execute(pool)
                .await;
            match result {
                Ok(_) => return Ok(()),
                Err(error) => ("database", error.to_string()),
            }
        }
        Ok(None) => (
            "source_unavailable",
            "retained evidence or preceding dependency unavailable; coverage remains incomplete"
                .into(),
        ),
        Err(error) => {
            let message = format!("{error:#}");
            (failure_kind(&message), message)
        }
    };
    sqlx::query("SELECT shadow_v2.history_failed($1,$2,$3,$4,$5)")
        .bind(id)
        .bind(epoch)
        .bind(owner)
        .bind(kind)
        .bind(error)
        .execute(pool)
        .await?;
    Ok(())
}

/// The freshness proxy is deliberately conservative, and is not reported as
/// accepted-to-queryable p95. Missing samples disable repair admission.
pub async fn pressure(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT shadow_v2.history_sample() ")
        .execute(pool)
        .await?;
    Ok(())
}

/// One source check may run outside the canonical loop; it owns no DB lease.
#[derive(Default)]
pub struct Admission {
    pending: Option<tokio::task::JoinHandle<(i64, Result<std::time::Instant>)>>,
}
impl Drop for Admission {
    fn drop(&mut self) {
        if let Some(task) = self.pending.take() {
            task.abort();
        }
    }
}

/// Called after direct-sync priority, at an idle boundary or every ten completed
/// source windows. All failures are confined to this job and rolled back first.
pub async fn apply_one(
    pool: &PgPool,
    writer: &PgPersister,
    owner: &str,
    network: &str,
    endpoint: &str,
    admission: &mut Admission,
) -> Result<bool> {
    if admission.pending.is_none() {
        let job: Option<(i64,Value)> = sqlx::query_as("SELECT j.id,j.evidence FROM shadow_v2.history_jobs j CROSS JOIN shadow_v2.history_control c CROSS JOIN shadow_v2.control w WHERE j.state='prepared' AND c.mode='apply' AND c.pause_reason IS NULL AND c.healthy_since<=clock_timestamp()-interval '60 seconds' AND c.last_sample_at>=clock_timestamp()-interval '5 seconds' AND (c.last_commit_at IS NULL OR c.last_commit_at<clock_timestamp()-interval '1 second') AND w.active_plan IS NULL AND NOT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE expires_at>clock_timestamp()) AND j.decoder_revision=$1 ORDER BY j.prepared_at,j.id LIMIT 1")
        .bind(shadow::repair_decoder_revision()).fetch_optional(pool).await?;
        let Some((id, evidence)) = job else {
            return Ok(false);
        };
        let endpoint = endpoint.to_owned();
        let network = network.to_owned();
        admission.pending = Some(tokio::spawn(async move {
            let checked: Result<std::time::Instant> = async {
                let body: tn12_indexer_core::RestTransaction =
                    serde_json::from_value(evidence["evidence"]["body"].clone())?;
                let mut source = ShadowSource::connect(&endpoint, &network).await?;
                ensure!(
                    source
                        .direct_block_is_canonical(
                            body.accepting_block_hash
                                .as_deref()
                                .context("missing acceptance hash")?,
                            body.accepting_block_blue_score
                                .context("missing acceptance score")?
                        )
                        .await?,
                    "history evidence changed: source acceptance"
                );
                source.verify_history_outputs(&body).await?;
                Ok(std::time::Instant::now())
            }
            .await;
            (id, checked)
        }));
        return Ok(false);
    }
    if !admission
        .pending
        .as_ref()
        .is_some_and(|task| task.is_finished())
    {
        return Ok(false);
    }
    let (id, checked) = admission.pending.take().unwrap().await?;
    let result: Result<bool> = async {
        let observed = checked?;
        ensure!(
            observed.elapsed() <= Duration::from_secs(3),
            "history evidence changed: prepared source observation expired"
        );
        let mut tx = pool.begin().await?;
        let Some((epoch, plan)) = writer.apply_history_job_in(&mut tx, id, owner).await? else {
            return Ok(false);
        };
        // A preflight may overlap a canonical window that retains an undecoded
        // descendant without creating a spent UTXO row. Recheck under ownership.
        let raw: Value = sqlx::query_scalar("SELECT evidence->'evidence'->'body' FROM shadow_v2.history_jobs WHERE id=$1").bind(id).fetch_one(&mut *tx).await?;
        let body: tn12_indexer_core::RestTransaction = serde_json::from_value(raw)?;
        let mut source=ShadowSource::connect(endpoint,network).await?;
        source.verify_history_outputs(&body).await?;
        // Preserve the existing direct-ledger verification contract. No changes
        // to the other session's tx-sync implementation are needed.
        super::direct_sync::verify_for_publication(&mut tx, network, Some(endpoint), plan).await?;
        let verified: bool=sqlx::query_scalar("SELECT direct_sync_verified AND NOT invalidation_pending FROM shadow_v2.control CROSS JOIN shadow_v2.serving").fetch_one(&mut *tx).await?;
        ensure!(verified,"history evidence changed: publication verification failed");
        writer
            .finish_history_job_in(&mut tx, id, epoch, plan)
            .await?;
        // No elapsed-time cancellation wraps this commit.
        tx.commit().await?;
        Ok(true)
    }
    .await;
    match result {
        Ok(committed) => Ok(committed),
        Err(error) => {
            // An uncertain COMMIT is resolved by the durable receipt. This UPDATE
            // also waits for any still-running transaction before rescheduling.
            let message = format!("{error:#}");
            sqlx::query("SELECT shadow_v2.history_admission_failed($1,$2,$3)")
                .bind(id)
                .bind(failure_kind(&message))
                .bind(&message)
                .execute(pool)
                .await?;
            let committed: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM shadow_v2.history_receipts WHERE job_id=$1)",
            )
            .bind(id)
            .fetch_one(pool)
            .await?;
            tracing::warn!(job=id,committed,error=%message,"historical correction outcome reconciled; live ingestion continues");
            Ok(committed)
        }
    }
}
