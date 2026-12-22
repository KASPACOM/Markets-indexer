//! Soft scheduling targets, never transaction validity or execution deadlines.
use super::*;
use sqlx::Row;
use std::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct ShadowChunkPolicy {
    pub max_steps: usize,
    pub max_bytes: usize,
    pub max_elapsed: Duration,
}
impl Default for ShadowChunkPolicy {
    fn default() -> Self {
        Self {
            max_steps: 16,
            max_bytes: 256 * 1024,
            max_elapsed: Duration::from_millis(100),
        }
    }
}
impl ShadowChunkPolicy {
    /// Keep the deployed scalar dispatcher available until replay and live
    /// qualification gates pass. This switch changes scheduling, not coverage.
    pub fn configured() -> Result<Option<Self>> {
        match std::env::var("TN10_SHADOW_ORDERED_CHUNKS").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("0") => Ok(None),
            Ok("1") => Ok(Some(Self::from_env()?)),
            _ => anyhow::bail!("TN10_SHADOW_ORDERED_CHUNKS must be 0 or 1"),
        }
    }

    pub fn from_env() -> Result<Self> {
        let defaults = Self::default();
        let read = |name: &str, fallback: usize| -> Result<usize> {
            std::env::var(name)
                .ok()
                .map(|s| s.parse().with_context(|| format!("invalid {name}")))
                .unwrap_or(Ok(fallback))
        };
        let policy = Self {
            max_steps: read("TN10_SHADOW_CHUNK_STEPS", defaults.max_steps)?,
            max_bytes: read("TN10_SHADOW_CHUNK_BYTES", defaults.max_bytes)?,
            max_elapsed: Duration::from_millis(read("TN10_SHADOW_CHUNK_MS", 100)? as u64),
        };
        policy.validate()?;
        Ok(policy)
    }
    fn validate(self) -> Result<()> {
        anyhow::ensure!(
            (1..=128).contains(&self.max_steps)
                && self.max_bytes > 0
                && self.max_bytes <= 32 * 1024 * 1024
                && !self.max_elapsed.is_zero(),
            "invalid shadow chunk scheduling configuration"
        );
        Ok(())
    }
}
#[derive(Default, Debug)]
pub struct ShadowChunkResult {
    pub plain_steps: i64,
    pub scalar_steps: i64,
}
impl ShadowChunkResult {
    pub fn steps(&self) -> i64 {
        self.plain_steps + self.scalar_steps
    }
}

struct Step {
    kind: String,
    evidence: Value,
    body: Option<RestTransaction>,
}
impl PgPersister {
    pub async fn apply_shadow_chunk(
        &self,
        epoch: i64,
        plan: i64,
        cursor: i64,
        policy: ShadowChunkPolicy,
    ) -> Result<ShadowChunkResult> {
        policy.validate()?;
        let started = Instant::now();
        let mut tx = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut tx).await?;
        let stored: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.fence($1,$2)")
            .bind(epoch)
            .bind(plan)
            .fetch_one(&mut *tx)
            .await?;
        if stored > cursor {
            tx.rollback().await?;
            return Ok(ShadowChunkResult::default());
        }
        anyhow::ensure!(stored == cursor, "shadow chunk is out of order");
        self.acquire_persist_writer_lock(&mut tx).await?;
        let end = cursor
            .checked_add(policy.max_steps as i64)
            .context("shadow chunk cursor overflow")?;
        // Always admit the first durable step, even when it exceeds the soft
        // byte target. Later bodies cannot expand this bounded read unchecked.
        let rows=sqlx::query("WITH sized AS (SELECT ordinal,kind,evidence,octet_length(evidence::text)::bigint AS bytes FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal>=$2 AND ordinal<$3), bounded AS (SELECT *,sum(bytes) OVER (ORDER BY ordinal) AS running_bytes FROM sized) SELECT ordinal,kind,CASE WHEN ordinal=$2 OR running_bytes<=$4 THEN evidence ELSE NULL END AS evidence FROM bounded ORDER BY ordinal")
            .bind(plan).bind(cursor).bind(end).bind(policy.max_bytes as i64).fetch_all(&mut *tx).await?;
        let mut steps = std::collections::VecDeque::new();
        let mut accepting_hash = None;
        for row in rows {
            anyhow::ensure!(
                row.get::<i64, _>("ordinal") == cursor + steps.len() as i64,
                "shadow chunk prefix gap"
            );
            let Some(evidence) = row.get::<Option<Value>, _>("evidence") else {
                break;
            };
            let kind: String = row.get("kind");
            if kind != "apply" {
                if steps.is_empty() {
                    steps.push_back(Step {
                        kind,
                        evidence,
                        body: None,
                    });
                }
                break;
            }
            // Never prepare a later body across an acceptance-block boundary.
            let hash = evidence["accepting_block_hash"].as_str().map(str::to_owned);
            if !steps.is_empty() && accepting_hash != hash {
                break;
            }
            accepting_hash = hash;
            let body = serde_json::from_value(evidence.clone())?;
            steps.push_back(Step {
                kind,
                evidence,
                body: Some(body),
            });
        }
        anyhow::ensure!(!steps.is_empty(), "shadow chunk has no durable step");
        let setup_ms = started.elapsed().as_millis() as u64;
        let application = Instant::now();
        let mut result = ShadowChunkResult::default();
        while !steps.is_empty() {
            if result.steps() > 0 && application.elapsed() >= policy.max_elapsed {
                break;
            }
            let at = cursor + result.steps();
            let mut plain = Vec::new();
            let mut inputs = 0usize;
            for step in &steps {
                let Some(body) = &step.body else {
                    break;
                };
                if !shadow_plain::candidate(body, &self.decoders)
                    || body.inputs.len() > 512 - inputs
                    || step.evidence.to_string().len() > 128 * 1024
                {
                    break;
                }
                inputs += body.inputs.len();
                plain.push(body.clone());
            }
            let plain_count = if plain.is_empty() {
                0
            } else {
                if plain.len() > 1 {
                    sqlx::query("SAVEPOINT shadow_plain_chunk")
                        .execute(&mut *tx)
                        .await?;
                    let attempt = self
                        .apply_shadow_plain_bodies(&mut tx, epoch, plan, at, &plain)
                        .await;
                    let count = match attempt {
                        Err(error) if statement_timed_out(&error) => {
                            sqlx::query("ROLLBACK TO SAVEPOINT shadow_plain_chunk")
                                .execute(&mut *tx)
                                .await?;
                            // Known rollback, not ambiguous commit. Apply the first
                            // transaction alone below; the elapsed target then yields.
                            tracing::warn!(
                                plan,
                                cursor = at,
                                "plain chunk exceeded SQL timeout; continuing with one step"
                            );
                            0
                        }
                        result => result?,
                    };
                    sqlx::query("RELEASE SAVEPOINT shadow_plain_chunk")
                        .execute(&mut *tx)
                        .await?;
                    count
                } else {
                    self.apply_shadow_plain_bodies(&mut tx, epoch, plan, at, &plain)
                        .await?
                }
            };
            if plain_count > 0 {
                for _ in 0..plain_count {
                    steps.pop_front();
                }
                result.plain_steps += plain_count;
            } else {
                let step = steps.pop_front().unwrap();
                self.apply_shadow_loaded_step(
                    &mut tx,
                    epoch,
                    plan,
                    at,
                    &step.kind,
                    step.evidence,
                    step.body,
                )
                .await?;
                result.scalar_steps += 1;
            }
        }
        let application_ms = application.elapsed().as_millis() as u64;
        let commit = Instant::now();
        tx.commit().await?;
        tracing::debug!(
            plan,
            cursor,
            plain_steps = result.plain_steps,
            scalar_steps = result.scalar_steps,
            setup_ms,
            application_ms,
            commit_ms = commit.elapsed().as_millis() as u64,
            over_target = application.elapsed() > policy.max_elapsed,
            "ordered shadow chunk committed"
        );
        Ok(result)
    }
}

fn statement_timed_out(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(db))
        if db.code().as_deref()==Some("57014") && db.message().contains("statement timeout"))
}
