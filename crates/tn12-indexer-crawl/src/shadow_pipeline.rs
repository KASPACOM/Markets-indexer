//! Bounded speculative preparation. Only the canonical committer owns progress.
use crate::{
    durable_inbox::ChainAnchor,
    shadow_source::{ShadowBatchHint, ShadowPlan, ShadowSource},
};
use anyhow::Result;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
};

pub struct PreparedWindow {
    pub base: ChainAnchor,
    pub plan: ShadowPlan,
    pub prepared_at: std::time::Instant,
    pub source_epoch: i64,
    // Reserve a full 256 MiB serialized-plan slot before preparation.
    // Two slots bound queued + applying serialized payloads to 512 MiB.
    // Decoded objects, caches and temporary copies need separate process headroom.
    _slot: OwnedSemaphorePermit,
}

impl PreparedWindow {
    pub fn is_expired(&self) -> bool {
        self.prepared_at.elapsed() > Duration::from_secs(30)
    }

    /// Call only after admission commits; keep the slot until application ends.
    pub fn release_committed_spool(&mut self) {
        self.plan.spooled.take();
    }
}

pub struct PreparedWindows {
    receiver: mpsc::Receiver<Result<PreparedWindow>>,
    task: JoinHandle<()>,
    idle: Arc<AtomicBool>,
}

impl PreparedWindows {
    pub fn spawn(
        endpoint: String,
        anchor: ChainAnchor,
        confirmations: u64,
        ceiling: usize,
        coordination: sqlx::PgPool,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(2);
        let idle = Arc::new(AtomicBool::new(false));
        let source_idle = idle.clone();
        let task = tokio::spawn(async move {
            let result: Result<()> = async {
                let mut hint = ShadowBatchHint::new(ceiling)?;
                let mut source = ShadowSource::connect(&endpoint, &anchor.network).await?;
                source.fence_serving_on_removal(coordination.clone());
                source.enable_parallel_fetch(&endpoint).await?;
                let slots = Arc::new(Semaphore::new(2));
                let mut base = anchor;
                loop {
                    let slot = slots.clone().acquire_owned().await?;
                    source_idle.store(false, Ordering::Relaxed);
                    let mut source_epoch: i64 =
                        sqlx::query_scalar("SELECT reorg_epoch FROM shadow_v2.serving")
                            .fetch_one(&coordination)
                            .await?;
                    let started = std::time::Instant::now();
                    let Some(plan) = source
                        .prepare_adaptive(&base, confirmations, &mut hint)
                        .await?
                    else {
                        source_idle.store(true, Ordering::Relaxed);
                        drop(slot);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    tracing::info!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        steps = plan.step_count(),
                        "split source prepared"
                    );
                    if let Some(epoch) = source.observed_reorg_epoch() {
                        source_epoch = epoch;
                    }
                    let next = plan.target.clone();
                    let window = PreparedWindow {
                        base,
                        plan,
                        source_epoch,
                        prepared_at: std::time::Instant::now(),
                        _slot: slot,
                    };
                    if sender.send(Ok(window)).await.is_err() {
                        return Ok(());
                    }
                    base = next;
                }
            }
            .await;
            if let Err(error) = result {
                let _ = sender.send(Err(error)).await;
            }
        });
        Self {
            receiver,
            task,
            idle,
        }
    }

    pub fn is_idle(&self) -> bool {
        self.idle.load(Ordering::Relaxed)
    }

    pub async fn next(&mut self) -> Result<PreparedWindow> {
        self.receiver
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("source worker stopped"))?
    }
}

impl Drop for PreparedWindows {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod spool_release_tests {
    use super::*;
    #[tokio::test]
    async fn shadow_committed_spool_release_keeps_application_slot() {
        let slots=Arc::new(Semaphore::new(1));
        let anchor=ChainAnchor{network:"testnet-10".into(),block_hash:"00".repeat(32),blue_score:0};
        let mut spool=crate::preparation_spool::StepSpool::new().unwrap();
        spool.push(&serde_json::json!({"kind":"apply","evidence":{}})).unwrap();
        let mut window=PreparedWindow{base:anchor.clone(),plan:ShadowPlan{target:anchor,steps:serde_json::json!([]),spooled:Some(spool)},prepared_at:std::time::Instant::now(),source_epoch:0,_slot:slots.clone().acquire_owned().await.unwrap()};
        assert!(!window.is_expired());
        window.prepared_at = std::time::Instant::now() - Duration::from_secs(31);
        assert!(window.is_expired(), "queued work must retain its original observation age");
        window.release_committed_spool();
        assert!(window.plan.spooled.is_none());
        assert_eq!(slots.available_permits(),0);
        drop(window);
        assert_eq!(slots.available_permits(),1);
    }
}
