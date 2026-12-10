//! Bounded speculative preparation. Only the canonical committer owns progress.
use crate::{
    durable_inbox::ChainAnchor,
    shadow_source::{ShadowBatchHint, ShadowPlan, ShadowSource},
};
use anyhow::Result;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
};

pub struct PreparedWindow {
    pub base: ChainAnchor,
    pub plan: ShadowPlan,
    pub prepared_at: std::time::Instant,
    // Reserve a full 32 MiB slot before preparation, not after allocation.
    // Keep it while applying too, bounding queued + applying payloads to 64 MiB.
    _slot: OwnedSemaphorePermit,
}

pub struct PreparedWindows {
    receiver: mpsc::Receiver<Result<PreparedWindow>>,
    task: JoinHandle<()>,
}

impl PreparedWindows {
    pub fn spawn(
        endpoint: String,
        anchor: ChainAnchor,
        confirmations: u64,
        ceiling: usize,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(2);
        let task = tokio::spawn(async move {
            let result: Result<()> = async {
                let mut hint = ShadowBatchHint::new(ceiling)?;
                let mut source = ShadowSource::connect(&endpoint, &anchor.network).await?;
                source.enable_parallel_fetch(&endpoint).await?;
                let slots = Arc::new(Semaphore::new(2));
                let mut base = anchor;
                loop {
                    let slot = slots.clone().acquire_owned().await?;
                    let started = std::time::Instant::now();
                    let Some(plan) = source
                        .prepare_adaptive(&base, confirmations, &mut hint)
                        .await?
                    else {
                        drop(slot);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    tracing::info!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        steps = plan.steps.as_array().map_or(0, Vec::len),
                        "split source prepared"
                    );
                    let next = plan.target.clone();
                    let window = PreparedWindow {
                        base,
                        plan,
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
        Self { receiver, task }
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
