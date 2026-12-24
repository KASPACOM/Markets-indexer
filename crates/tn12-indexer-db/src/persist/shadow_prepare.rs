//! Speculative parsing of one immutable step, without canonical or writer locks.
//! Results are observations only. Dependency checks and all effects stay fenced.
use super::*;

const MAX_PREPARE_BYTES: i32 = 4 * 1024 * 1024;
const MAX_PREPARE_INPUTS: usize = 4096;

pub(super) struct PreparedReveals {
    inputs: Vec<Option<Result<Option<RevealClassification>>>>,
}

impl PreparedReveals {
    fn new(body: &RestTransaction, decoders: &DecoderRegistry) -> Self {
        Self {
            inputs: body.inputs.iter().map(|input| {
                let signature = hex::decode(&input.signature_script).unwrap_or_default();
                // Keep errors until the scalar path actually needs this input.
                // Opaque or missing-parent routing can bypass them legitimately.
                Some(match extract_last_push(&signature) {
                    Some(reveal) => classify_reveal_checked(decoders, &signature, &reveal),
                    None => Ok(None),
                })
            }).collect(),
        }
    }

    pub(super) fn take(&mut self, input: usize) -> Option<Result<Option<RevealClassification>>> {
        self.inputs.get_mut(input).and_then(Option::take)
    }
}

pub(super) struct PreparedStep {
    pub(super) evidence: Value,
    pub(super) reveals: PreparedReveals,
}

impl PgPersister {
    pub(super) async fn prepare_shadow_step(&self, plan: i64, cursor: i64) -> Result<Option<PreparedStep>> {
        let started = std::time::Instant::now();
        let mut read = self.pool.begin().await?;
        Self::set_persist_query_limits(&mut read).await?;
        // Oversized, missing, non-apply and malformed steps retain scalar handling.
        // Neither the control row nor the advisory writer lock is acquired here.
        let evidence: Option<Value> = sqlx::query_scalar(
            "SELECT evidence FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=$2 AND kind='apply' AND octet_length(evidence::text)<=$3",
        ).bind(plan).bind(cursor).bind(MAX_PREPARE_BYTES)
            .fetch_optional(&mut *read).await?;
        read.rollback().await?;
        let Some(evidence) = evidence else { return Ok(None) };
        let Ok(body) = serde_json::from_value::<RestTransaction>(evidence.clone()) else { return Ok(None) };
        if body.inputs.len() > MAX_PREPARE_INPUTS { return Ok(None) }
        let fetch_us = started.elapsed().as_micros() as u64;
        let decoders = self.decoders.clone();
        let (reveals, decode_us) = tokio::task::spawn_blocking(move || {
            let decode_started = std::time::Instant::now();
            let reveals = PreparedReveals::new(&body, &decoders);
            (reveals, decode_started.elapsed().as_micros() as u64)
        }).await.context("prepare shadow reveal task")?;
        tracing::debug!(stage = "protocol_preparation", plan, cursor,
            inputs = reveals.inputs.len(), fetch_us, decode_us, elapsed_us = started.elapsed().as_micros() as u64,
            "shadow stage timing");
        Ok(Some(PreparedStep { evidence, reveals }))
    }
}
