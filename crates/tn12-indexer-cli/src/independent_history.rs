//! Independent history preparation. Only the canonical loop calls apply_one.
use super::*;

#[path = "history_pacing.rs"]
mod pacing;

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
    let source_url=std::env::var("SHADOW_HISTORY_REST_URL").ok();
    let rest=source_url.as_ref().map(tn12_indexer_crawl::RestClient::new).transpose()?;
    if rest.is_some() {
        ensure!(sqlx::query_scalar::<_,bool>("SELECT to_regclass('shadow_v2.history_parent_bodies') IS NOT NULL").fetch_one(pool).await?, "history parent migration required before enabling collection");
    }
    let owner = format!(
        "history-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let writer = PgPersister::for_wrpc(pool.clone(), network.to_owned())?;
    loop {
        let result: Result<usize> = async {
            sqlx::query("SELECT shadow_v2.history_discover($1,16)").bind(shadow::repair_decoder_revision()).execute(pool).await?;
            let jobs: Vec<(i64,i64,i64,String)> = sqlx::query_as("SELECT id,lease_epoch,obligation_sequence,decoder_revision FROM shadow_v2.history_claim($1,2)").bind(&owner).fetch_all(pool).await?;
            let (a,b) = tokio::join!(prepare_one(pool,&writer,&owner,jobs.first(),rest.as_ref(),source_url.as_deref()),prepare_one(pool,&writer,&owner,jobs.get(1),rest.as_ref(),source_url.as_deref()));
            Ok(usize::from(a?) + usize::from(b?))
        }.await;
        if once {
            return result.map(|_| ());
        }
        let delay = pacing::delay(result.as_ref().ok().copied());
        if let Err(error) = result {
            tracing::warn!(error=%format!("{error:#}"),"history preparation failed; canonical ingestion independent");
        }
        tokio::select! { _=tokio::time::sleep(delay)=>{}, _=tokio::signal::ctrl_c()=>return Ok(()) }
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
    } else if error.contains("source_unavailable") {
        "source_unavailable"
    } else if error.contains("evidence changed") {
        "changed"
    } else {
        "unexpected"
    }
}

#[cfg(test)]
mod failure_tests {
    use super::failure_kind;

    #[test]
    fn availability_context_does_not_hide_network_or_output_integrity() {
        assert_eq!(failure_kind("history source_unavailable: shadow source_unavailable: node is unsynced"), "source_unavailable");
        assert_eq!(failure_kind("history source_unavailable: connection refused"), "source_unavailable");
        assert_eq!(failure_kind("history source_unavailable: shadow source network mismatch"), "integrity");
        assert_eq!(failure_kind("history source_unavailable: history integrity: current output differs"), "integrity");
    }
}

async fn prepare_one(
    pool: &PgPool,
    writer: &PgPersister,
    owner: &str,
    job: Option<&(i64, i64, i64, String)>,
    rest: Option<&tn12_indexer_crawl::RestClient>,
    source: Option<&str>,
) -> Result<bool> {
    let Some((id, epoch, sequence, decoder)) = job else {
        return Ok(false);
    };
    let result: Result<(Option<(Value,Value,i64)>, Option<String>)> = async {
        // Network availability must not regress a repair already supported locally.
        let local=writer.prepare_history_job(*sequence, decoder).await?;
        if local.is_some() {return Ok((local,None));}
        let collected = if let (Some(rest),Some(source),Some(job))=(rest,source,job) {
            super::history_parents::collect(pool,rest,source,owner,job).await?
        } else {return Ok((None,None));};
        let prepared=writer.prepare_history_job(*sequence, decoder).await?;
        if prepared.is_none() && collected == super::history_parents::Collection::More {
            // Retain the page checkpoint and promptly yield to another job. The
            // subsequent failure report is lease-fenced and cannot overwrite it.
            sqlx::query("SELECT shadow_v2.history_parent_continue($1,$2,$3)")
                .bind(id).bind(epoch).bind(owner).execute(pool).await?;
        }
        let missing=match collected {
            super::history_parents::Collection::Missing(id)=>Some(id),
            _=>None,
        };
        Ok((prepared,missing))
    }.await;
    let (kind, error) = match result {
        Ok((Some((evidence, affected, source_epoch)), _)) => {
            // A lease lost to another worker cannot publish this preparation.
            let result: std::result::Result<bool, sqlx::Error> = sqlx::query_scalar("SELECT shadow_v2.history_prepared($1,$2,$3,$4,$5,$6)")
                .bind(id)
                .bind(epoch)
                .bind(owner)
                .bind(evidence)
                .bind(affected)
                .bind(source_epoch)
                .fetch_one(pool)
                .await;
            match result {
                Ok(prepared) => return Ok(prepared),
                Err(error) => ("database", error.to_string()),
            }
        }
        Ok((None, Some(parent))) => (
            "source_missing",
            format!("source returned missing parent {parent}; coverage remains incomplete"),
        ),
        Ok((None, None)) => (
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
    Ok(false)
}

/// The freshness proxy is deliberately conservative, and is not reported as
/// accepted-to-queryable p95. Scheduling uses live work, not this age proxy.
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

/// Called after direct-sync priority, at an idle boundary or every five completed
/// source windows. All failures are confined to this job and rolled back first.
pub async fn apply_one(
    pool: &PgPool,
    writer: &PgPersister,
    owner: &str,
    network: &str,
    endpoint: &str,
    admission: &mut Admission,
) -> Result<bool> {
    // A dense canonical window can outlive a previously completed source check.
    // Refresh it at this boundary instead of losing another entire live window.
    let mut ready = None;
    if admission
        .pending
        .as_ref()
        .is_some_and(|task| task.is_finished())
    {
        let checked = admission.pending.take().unwrap().await?;
        if checked
            .1
            .as_ref()
            .is_ok_and(|at| at.elapsed() > Duration::from_secs(3))
        {
            tracing::info!(
                job = checked.0,
                "history source observation expired during canonical work; refreshing at boundary"
            );
        } else {
            ready = Some(checked);
        }
    }
    if ready.is_none() && admission.pending.is_none() {
        let job: Option<(i64,Value)> = sqlx::query_as("SELECT j.id,j.evidence FROM shadow_v2.history_jobs j CROSS JOIN shadow_v2.history_control c CROSS JOIN shadow_v2.control w WHERE j.state='prepared' AND c.mode='apply' AND (c.last_commit_at IS NULL OR c.last_commit_at<clock_timestamp()-interval '1 second') AND w.active_plan IS NULL AND NOT EXISTS(SELECT 1 FROM shadow_v2.tx_sync_requests WHERE expires_at>clock_timestamp()) AND j.decoder_revision=$1 ORDER BY j.prepared_at,j.id LIMIT 1")
        .bind(shadow::repair_decoder_revision()).fetch_optional(pool).await?;
        let Some((id, evidence)) = job else {
            return Ok(false);
        };
        let endpoint = endpoint.to_owned();
        let network = network.to_owned();
        admission.pending = Some(tokio::spawn(async move {
            let started = std::time::Instant::now();
            let checked: Result<std::time::Instant> = async {
                let body: tn12_indexer_core::RestTransaction =
                    serde_json::from_value(evidence["evidence"]["body"].clone())?;
                let mut source = ShadowSource::connect(&endpoint, &network)
                    .await
                    .context("history source_unavailable")?;
                // Historical acceptance is proven by the immutable ingestion
                // receipt and canonical block, rechecked under writer ownership.
                // Requiring old headers here deadlocks repair after node pruning.
                // Current outputs still require fresh independent node evidence.
                let spent: Vec<u64> = evidence["evidence"]["spentOutputs"]
                    .as_array()
                    .map(|values| {
                        values
                            .iter()
                            .map(|v| {
                                v["vout"]
                                    .as_u64()
                                    .context("history spent output index missing")
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                source
                    .verify_history_outputs_with_spends(&body, &spent)
                    .await
                    .context("history source_unavailable")?;
                Ok(std::time::Instant::now())
            }
            .await;
            tracing::info!(job=id,elapsed_ms=started.elapsed().as_millis() as u64,success=checked.is_ok(),"history source validation finished");
            (id, checked)
        }));
    }
    if ready.is_none() {
        // This is a soft scheduling yield, not cancellation of the source task
        // or a timeout around persistence. No DB transaction/lease is held here.
        let completed = tokio::select! {
            result = admission.pending.as_mut().unwrap() => Some(result),
            _ = tokio::time::sleep(Duration::from_millis(250)) => None,
        };
        let Some(completed) = completed else {
            return Ok(false);
        };
        admission.pending.take();
        ready = Some(completed?);
    }
    let (id, checked) = ready.unwrap();
    let result: Result<bool> = async {
        let observed = checked?;
        if observed.elapsed() > Duration::from_secs(3) {
            return Ok(false);
        }
        let mut tx = pool.begin().await?;
        let Some((epoch, plan)) = writer.apply_history_job_in(&mut tx, id, owner).await? else {
            return Ok(false);
        };
        // A repair preserves the checkpoint and direct ledger. The DB checks
        // their existing publication proof and scoped descendants under ownership.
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

#[cfg(test)]
#[path = "independent_history_tests.rs"]
pub(crate) mod admission_tests;
