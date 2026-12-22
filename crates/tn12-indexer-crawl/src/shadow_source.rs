//! Pull-based bounded wRPC adapter. The committed hash is the durable intake
//! cursor, so disconnects never require buffering an unbounded notification tail.
#[path = "shadow_direct.rs"]
mod direct;
#[path = "shadow_history.rs"]
mod history;
#[path = "shadow_work_target.rs"]
mod work_target;
use work_target::WindowWorkTarget;
use crate::{
    durable_inbox::ChainAnchor,
    durable_join::{DurableJoin, JOIN_CACHE_BYTES, JOIN_PLAN_BYTES as PLAN_BYTES},
};
use anyhow::{ensure, Context, Result};
use borsh::{BorshDeserialize, BorshSerialize};
use futures::{SinkExt, StreamExt};
use kaspa_addresses::Prefix;
use kaspa_rpc_core::api::ops::RpcApiOps;
use kaspa_wrpc_client::prelude::*;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tn12_indexer_db::persist::current_import::CurrentOutput;
use tokio_tungstenite::{
    tungstenite::{protocol::WebSocketConfig, Message},
    MaybeTlsStream, WebSocketStream,
};
use workflow_rpc::messages::borsh::{BorshReqHeader, BorshServerMessage, ServerMessageKind};
use workflow_serializer::prelude::Serializable;

// Accepted-ID replies can exceed 8 MiB before local prefix truncation.
// Keep a hard transport limit as well as the cumulative fetch budget.
const FRAME_BYTES: usize = crate::bounded_notification::SHADOW_CHAIN_FRAME_BYTES;
const FETCH_BYTES: usize = 256 * 1024 * 1024;
const FETCH_BLOCKS: usize = 2048;
const REMOVAL_BLOCKS: usize = 2048;
const CURRENT_ADDRESSES: usize = 256;
static SHADOW_DECODES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

#[derive(Debug, thiserror::Error)]
#[error("shadow source window byte budget exceeded")]
struct WindowFetchBudgetExceeded;
struct WireCharge(Arc<AtomicUsize>, usize);
impl Drop for WireCharge {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

fn charge_window(budget: &AtomicUsize, bytes: usize) -> Result<()> {
    budget
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            used.checked_add(bytes)
                .filter(|total| *total <= FETCH_BYTES)
        })
        .map_err(|_| WindowFetchBudgetExceeded)?;
    Ok(())
}

#[cfg(test)]
mod split_budget_tests {
    use super::*;
    #[test]
    fn shadow_parallel_sockets_share_one_predecode_byte_limit() {
        let budget = Arc::new(AtomicUsize::new(FETCH_BYTES - 12 * 1024 * 1024));
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let budget = budget.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    charge_window(&budget, 4 * 1024 * 1024).is_ok()
                })
            })
            .collect();
        let accepted = handles
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum::<usize>();
        assert_eq!(accepted, 3);
        assert_eq!(budget.load(Ordering::Relaxed), FETCH_BYTES);
        assert!(charge_window(&budget, usize::MAX).is_err());
        assert_eq!(budget.load(Ordering::Relaxed), FETCH_BYTES);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("shadow window evicted required evidence from the bounded join cache")]
struct WindowCacheEvicted;

#[derive(Debug, thiserror::Error)]
#[error("shadow body hydration block budget exceeded")]
struct WindowBodyBudgetExceeded;
type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

fn validate_current_floor(block: &RpcBlock, anchor: &ChainAnchor) -> Result<()> {
    ensure!(
        block.header.hash.to_string() == anchor.block_hash
            && block.header.blue_score == anchor.blue_score,
        "current import floor identity mismatch"
    );
    let verbose = block
        .verbose_data
        .as_ref()
        .context("current import floor lacks canonical membership evidence")?;
    ensure!(
        verbose.hash == block.header.hash && verbose.blue_score == block.header.blue_score,
        "current import floor verbose identity mismatch"
    );
    // Pinned rusty-kaspa 98a4ccd populates this via async_is_chain_block:
    // consensus checks is_chain_ancestor_of(hash, get_sink()). It proves the
    // supplied block is on the selected-parent chain without fetching the
    // potentially unbounded path from an old seed floor to today's virtual tip.
    ensure!(
        verbose.is_chain_block,
        "current import floor is not on the selected chain"
    );
    Ok(())
}

/// Process-local fetch sizing only; never records canonical progress.
pub struct ShadowBatchHint {
    ceiling: usize,
    next: usize,
    successes: u8,
}

impl ShadowBatchHint {
    pub fn new(ceiling: usize) -> Result<Self> {
        ensure!((1..=16).contains(&ceiling), "batch blocks must be 1..16");
        Ok(Self {
            ceiling,
            next: ceiling,
            successes: 0,
        })
    }

    fn observed(&mut self, used: usize) {
        if used < self.next {
            self.next = used;
            self.successes = 0;
        } else if self.next < self.ceiling {
            self.successes += 1;
            if self.successes == 64 {
                self.next = (self.next * 2).min(self.ceiling);
                self.successes = 0;
            }
        }
    }
}

pub struct ShadowSource {
    socket: Socket,
    id: u64,
    network: String,
    bytes: usize,
    body_sources: Vec<ShadowSource>,
    budget: Arc<AtomicUsize>,
    serving_coordination: Option<sqlx::PgPool>,
    invalidation_epoch: Option<i64>,
    spooling: bool,
    work_target: WindowWorkTarget,
}
pub struct ShadowPlan {
    pub target: ChainAnchor,
    pub steps: Value,
    pub spooled: Option<crate::preparation_spool::StepSpool>,
}

impl ShadowPlan {
    pub fn step_count(&self) -> usize {
        self.steps.as_array().map_or(0, Vec::len) + self.spooled.as_ref().map_or(0, |s| s.len())
    }
    pub fn visit_steps(&self, mut visit: impl FnMut(&Value) -> Result<()>) -> Result<()> {
        self.any_step(|step| {visit(step)?;Ok(false)}).map(|_| ())
    }
    pub fn any_step(&self, mut predicate: impl FnMut(&Value) -> Result<bool>) -> Result<bool> {
        for step in self.steps.as_array().context("missing plan prefix")? {
            if predicate(step)? {return Ok(true);}
        }
        if let Some(spool) = &self.spooled {
            for page in spool.pages() {
                for step in page?.as_array().context("missing spooled page")? {
                    if predicate(step)? {return Ok(true);}
                }
            }
        }
        Ok(false)
    }
}

// Scheduling targets, never rejection limits for a single valid block.
fn enforce_work_target(target: WindowWorkTarget, blocks: usize, inputs: usize, bytes: usize) -> Result<()> {
    ensure!(target.allows(blocks, inputs, bytes),
        "shadow source work target exceeded");
    Ok(())
}

fn preparation_overflow(error: &anyhow::Error) -> bool {
    error.is::<WindowCacheEvicted>()
        || error.is::<WindowBodyBudgetExceeded>()
        || error.is::<WindowFetchBudgetExceeded>()
        || error.chain().any(|e| {
            let text = e.to_string();
            text == "shadow prepared plan exceeds budget"
                || text == "shadow source work target exceeded"
                || text.starts_with("joined effect exceeds budget")
                || text.starts_with("event metadata exceeds preparation budget")
                || text.contains("live recovery intent exceeds 32 MiB")
                || text.contains("live recovery intent exceeds serialized byte budget")
                || text == "shadow removal window block budget exceeded"
        })
}

// Count scheduled bodies, not just completed fetches. Admission happens before
// converting hashes to strings, including for a large decoded merge set.
fn schedule_body(
    queue: &mut VecDeque<RpcHash>,
    scheduled: &mut BTreeSet<RpcHash>,
    hash: RpcHash,
) -> Result<()> {
    schedule_body_limit(queue, scheduled, hash, FETCH_BLOCKS)
}
fn schedule_body_limit(
    queue: &mut VecDeque<RpcHash>,
    scheduled: &mut BTreeSet<RpcHash>,
    hash: RpcHash,
    limit: usize,
) -> Result<()> {
    if !scheduled.contains(&hash) {
        if scheduled.len() >= limit {
            return Err(WindowBodyBudgetExceeded.into());
        }
        scheduled.insert(hash);
        queue.push_back(hash);
    }
    Ok(())
}

struct Hydration {
    cache: DurableJoin,
    queue: VecDeque<RpcHash>,
    scheduled: BTreeSet<RpcHash>,
    headers: BTreeMap<RpcHash, Value>,
    body_limit: usize,
}

impl Hydration {
    fn new_mode(
        limit: usize,
        event: &VirtualChainChangedNotification,
        anchor: &RpcBlock,
        spool: bool,
    ) -> Result<Self> {
        let mut state = Self {
            cache: if spool {
                DurableJoin::new_spooled(limit)?
            } else {
                DurableJoin::new(limit)?
            },
            queue: VecDeque::new(),
            scheduled: BTreeSet::from([anchor.header.hash]),
            headers: BTreeMap::new(),
            // Charge admitted block coordinates at the same conservative size
            // as DurableJoin; body data is staged separately in spill mode.
            body_limit: if spool { limit / 2048 } else { FETCH_BLOCKS },
        };
        for hash in event
            .removed_chain_block_hashes
            .iter()
            .chain(event.added_chain_block_hashes.iter())
        {
            schedule_body_limit(
                &mut state.queue,
                &mut state.scheduled,
                *hash,
                state.body_limit,
            )?;
        }
        Ok(state)
    }

    fn remember(
        &mut self,
        block: RpcBlock,
        event: &VirtualChainChangedNotification,
        prefix: Prefix,
    ) -> Result<()> {
        let hash = block.header.hash;
        let verbose = block
            .verbose_data
            .as_ref()
            .context("node omitted selected parent evidence")?;
        ensure!(!verbose.is_header_only, "node omitted transaction bodies");
        if event.added_chain_block_hashes.contains(&hash)
            || event.removed_chain_block_hashes.contains(&hash)
        {
            schedule_body_limit(
                &mut self.queue,
                &mut self.scheduled,
                verbose.selected_parent_hash,
                self.body_limit,
            )?;
            if event.added_chain_block_hashes.contains(&hash) {
                for hash in verbose
                    .merge_set_blues_hashes
                    .iter()
                    .chain(verbose.merge_set_reds_hashes.iter())
                {
                    schedule_body_limit(
                        &mut self.queue,
                        &mut self.scheduled,
                        *hash,
                        self.body_limit,
                    )?;
                }
                self.headers.insert(hash,json!({"hash":hash.to_string(),"score":block.header.blue_score,"time":block.header.timestamp,"daa":block.header.daa_score,"parents":block.header.parents_by_level.first().map(|v|v.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap_or_default()}));
            }
        }
        self.cache.remember_block(&block, prefix)?;
        if self.cache.has_evicted() {
            return Err(WindowCacheEvicted.into());
        }
        Ok(())
    }

    async fn fetch(
        &mut self,
        mut idle: Vec<&mut ShadowSource>,
        event: &VirtualChainChangedNotification,
        prefix: Prefix,
    ) -> Result<()> {
        async fn fetch_one(
            source: &mut ShadowSource,
            hash: RpcHash,
            ordinal: usize,
        ) -> (
            &mut ShadowSource,
            usize,
            Result<(RpcBlock, Option<WireCharge>)>,
        ) {
            let result = source.block_reserved(&hash.to_string()).await;
            (source, ordinal, result)
        }
        let ahead_limit = idle.len() * 2;
        let (mut dispatched, mut remembered) = (0usize, 0usize);
        let mut ready = BTreeMap::new();
        let mut pending = futures::stream::FuturesUnordered::new();
        loop {
            while !idle.is_empty()
                && !self.queue.is_empty()
                && dispatched - remembered < ahead_limit
            {
                pending.push(fetch_one(
                    idle.pop().unwrap(),
                    self.queue.pop_front().unwrap(),
                    dispatched,
                ));
                dispatched += 1;
            }
            let Some((source, ordinal, block)) = pending.next().await else {
                break;
            };
            idle.push(source);
            ready.insert(ordinal, block);
            // Preserve first-body provenance and dependency admission order.
            // A slow peer can retain at most twice the pool width in completed
            // plus in-flight replies, all inside the shared window byte cap.
            while let Some(block) = ready.remove(&remembered) {
                remembered += 1;
                let result = block.and_then(|(block, _charge)| self.remember(block, event, prefix));
                if let Err(mut error) = result {
                    // Cache shrinking reuses these sockets. Drain every issued
                    // reply before retrying, including ones behind the bad row.
                    for (_, result) in ready {
                        if let Err(rpc_error) = result {
                            error = rpc_error;
                        }
                    }
                    while let Some((_, _, result)) = pending.next().await {
                        if let Err(rpc_error) = result {
                            error = rpc_error;
                        }
                    }
                    return Err(error);
                }
            }
        }

        Ok(())
    }
}

fn current_addresses(outputs: &[CurrentOutput]) -> Result<Vec<RpcAddress>> {
    ensure!(
        !outputs.is_empty() && outputs.len() <= crate::bounded_notification::MAX_CURRENT_UTXOS,
        "current import output count outside limits"
    );
    let mut addresses = BTreeSet::new();
    let mut outpoints = BTreeSet::new();
    for output in outputs {
        ensure!(
            output.address.len() <= 128,
            "current import address too long"
        );
        let address = RpcAddress::try_from(output.address.as_str())?;
        ensure!(
            address.prefix == Prefix::Testnet,
            "current import requires TN10 addresses"
        );
        ensure!(
            output.txid.len() == 64 && output.covenant_id.len() == 64,
            "invalid current import hash length"
        );
        let txid: RpcHash = output.txid.parse()?;
        let _: RpcHash = output.covenant_id.parse()?;
        ensure!(
            outpoints.insert((txid, output.vout)),
            "duplicate current import outpoint"
        );
        addresses.insert(address);
        ensure!(
            addresses.len() <= CURRENT_ADDRESSES,
            "current import address limit exceeded"
        );
    }
    Ok(addresses.into_iter().collect())
}

fn match_current_outputs(
    outputs: &[CurrentOutput],
    entries: &[RpcUtxosByAddressesEntry],
    floor_daa_score: u64,
) -> Result<()> {
    ensure!(
        entries.len() <= crate::bounded_notification::MAX_CURRENT_UTXOS,
        "current UTXO response limit exceeded"
    );
    let mut by_outpoint = BTreeMap::new();
    for entry in entries {
        ensure!(
            by_outpoint
                .insert((entry.outpoint.transaction_id, entry.outpoint.index), entry)
                .is_none(),
            "duplicate node UTXO outpoint"
        );
    }
    for output in outputs {
        let txid: RpcHash = output.txid.parse()?;
        let covenant_id: RpcHash = output.covenant_id.parse()?;
        let entry = by_outpoint
            .get(&(txid, output.vout))
            .context("import outpoint is not currently unspent")?;
        let utxo = &entry.utxo_entry;
        ensure!(
            entry.address.as_ref().map(ToString::to_string).as_deref()
                == Some(output.address.as_str()),
            "current import address mismatch"
        );
        ensure!(
            utxo.amount == output.amount,
            "current import amount mismatch"
        );
        ensure!(
            utxo.script_public_key.version() == 0
                && hex::encode(utxo.script_public_key.script()) == output.script_public_key,
            "current import script mismatch"
        );
        ensure!(
            utxo.covenant_id == Some(covenant_id),
            "current import covenant mismatch"
        );
        ensure!(
            utxo.block_daa_score == output.block_daa_score,
            "current import DAA mismatch"
        );
        ensure!(
            output.block_daa_score < floor_daa_score,
            "current import output is not older than the seed floor"
        );
    }
    Ok(())
}

// The pinned node keeps an addition only when sink_score - block_score is
// strictly greater than min_confirmation_count. Never weaken the caller's floor.
fn prefix_confirmations(requested: u64, sink: u64, last_score: u64) -> u64 {
    requested.max(sink.saturating_sub(last_score).saturating_sub(1))
}

impl ShadowSource {
    pub async fn connect(endpoint: &str, network: &str) -> Result<Self> {
        let work_target = WindowWorkTarget::from_env().map_err(anyhow::Error::msg)?;
        let (socket, _) = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_tungstenite::connect_async_with_config(
                endpoint,
                Some(WebSocketConfig {
                    max_message_size: Some(FRAME_BYTES),
                    max_frame_size: Some(FRAME_BYTES),
                    max_write_buffer_size: 1024 * 1024,
                    ..Default::default()
                }),
                true,
            ),
        )
        .await
        .context("shadow node connect deadline")??;
        let mut source = Self {
            socket,
            id: 0,
            network: network.into(),
            bytes: 0,
            body_sources: Vec::new(),
            budget: Arc::new(AtomicUsize::new(0)),
            serving_coordination: None,
            invalidation_epoch: None,
            spooling: false,
            work_target,
        };
        let info: Serializable<GetServerInfoResponse> = source
            .call(
                RpcApiOps::GetServerInfo,
                Serializable(GetServerInfoRequest {}),
            )
            .await?;
        ensure!(
            info.0.network_id.to_string() == network,
            "shadow source network mismatch"
        );
        ensure!(
            info.0.is_synced,
            "shadow source_unavailable: node is unsynced"
        );
        Ok(source)
    }

    pub fn fence_serving_on_removal(&mut self, pool: sqlx::PgPool) {
        self.serving_coordination = Some(pool);
    }

    pub fn observed_reorg_epoch(&self) -> Option<i64> {
        self.invalidation_epoch
    }

    async fn invalidate_serving(&mut self) -> Result<()> {
        if self.invalidation_epoch.is_some() {
            return Ok(());
        }
        if let Some(pool) = self.serving_coordination.clone() {
            let mut tx = pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock(73421001)")
                .execute(&mut *tx)
                .await?;
            let epoch=sqlx::query_scalar("UPDATE shadow_v2.serving SET ready=false,invalidation_pending=true,reorg_epoch=reorg_epoch+1 RETURNING reorg_epoch")
                .fetch_one(&mut *tx).await?;
            tx.commit().await?;
            self.invalidation_epoch = Some(epoch);
        }
        Ok(())
    }

    /// Optional split-runtime hydration pool. Every socket is network-verified.
    /// A failed request discards this whole source before reconnecting.
    pub async fn enable_parallel_fetch(&mut self, endpoint: &str) -> Result<()> {
        ensure!(
            self.body_sources.is_empty(),
            "body pool already initialized"
        );
        let concurrency = match std::env::var("SHADOW_BODY_CONCURRENCY") {
            Ok(value) => value.parse::<usize>()?,
            Err(std::env::VarError::NotPresent) => 4,
            Err(error) => return Err(error.into()),
        };
        ensure!(
            matches!(concurrency, 4 | 8),
            "body concurrency must be 4 or 8"
        );
        for _ in 0..concurrency {
            let mut source = Self::connect(endpoint, &self.network).await?;
            source.budget = self.budget.clone();
            self.body_sources.push(source);
        }
        tracing::info!(
            concurrency,
            decode_concurrency = 2,
            window_input_target = self.work_target.inputs,
            window_body_bytes_target = self.work_target.body_bytes,
            "shadow body fetch policy"
        );
        Ok(())
    }

    async fn call<Q: BorshSerialize, R: BorshDeserialize + Send + 'static>(
        &mut self,
        op: RpcApiOps,
        request: Q,
    ) -> Result<R> {
        let (reply, _charge) = self.call_reserved(op, request).await?;
        Ok(reply)
    }

    async fn call_reserved<Q: BorshSerialize, R: BorshDeserialize + Send + 'static>(
        &mut self,
        op: RpcApiOps,
        request: Q,
    ) -> Result<(R, Option<WireCharge>)> {
        self.id = self.id.checked_add(1).context("RPC id exhausted")?;
        let id = self.id;
        let mut request_bytes = borsh::to_vec(&BorshReqHeader::new(Some(id), op))?;
        request_bytes.extend(borsh::to_vec(&request)?);
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(15), async {
            self.socket.send(Message::Binary(request_bytes)).await?;
            loop {
                let frame = self
                    .socket
                    .next()
                    .await
                    .context("shadow node disconnected")??;
                let bytes = match frame {
                    Message::Binary(bytes) => bytes,
                    Message::Ping(_) => {
                        self.socket.flush().await?;
                        continue;
                    }
                    Message::Pong(_) => continue,
                    _ => anyhow::bail!("unexpected shadow RPC frame"),
                };
                // Charge every socket to the same window before deserialization.
                charge_window(&self.budget, bytes.len())?;
                // Spilled preparation retains bounded replies, not the entire
                // wire history. The rolling fetch queue bounds decoded bodies.
                let wire_charge = self.spooling.then(|| WireCharge(self.budget.clone(), bytes.len()));
                self.bytes = self
                    .bytes
                    .checked_add(bytes.len())
                    .context("source byte overflow")?;
                ensure!(
                    self.spooling || self.bytes <= FETCH_BYTES,
                    "shadow source window byte budget exceeded"
                );
                let reply: BorshServerMessage<RpcApiOps, u64> = bytes.as_slice().try_into()?;
                ensure!(
                    matches!(reply.header.kind, ServerMessageKind::Success)
                        && reply.header.id == Some(id),
                    "shadow response identity mismatch"
                );
                let payload = reply.payload.to_vec();
                let wire_bytes = bytes.len();
                let rpc_wait_us = started.elapsed().as_micros() as u64;
                drop(reply);
                drop(bytes);
                let permit = SHADOW_DECODES.acquire().await?;
                let decode_started = std::time::Instant::now();
                let decode_queue_us = started.elapsed().as_micros() as u64 - rpc_wait_us;
                let result = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    crate::bounded_notification::validate_shadow_response(op, &payload)?;
                    Ok((std::result::Result::<R, workflow_rpc::error::ServerError>::try_from_slice(&payload)??,wire_charge))
                }).await?;
                tracing::debug!(?op, wire_bytes, rpc_wait_us, decode_queue_us,
                    decode_us = decode_started.elapsed().as_micros() as u64,
                    "shadow source RPC phases");
                return result;

            }
        })
        .await
        .context("shadow RPC deadline exceeded")?
    }

    async fn block(&mut self, hash: &str) -> Result<RpcBlock> {
        let (block, _charge) = self.block_reserved(hash).await?;
        Ok(block)
    }

    async fn block_reserved(&mut self, hash: &str) -> Result<(RpcBlock, Option<WireCharge>)> {
        let (reply, charge): (Serializable<GetBlockResponse>, _) = self
            .call_reserved(
                RpcApiOps::GetBlock,
                Serializable(GetBlockRequest::new(hash.parse()?, true)),
            )
            .await?;
        ensure!(
            reply.0.block.header.hash.to_string() == hash,
            "node returned another block"
        );
        Ok((reply.0.block, charge))
    }

    /// Verify an operator-selected anchor for an explicitly incomplete DEV reset.
    /// No state from before this block is claimed to have been imported.
    pub async fn fresh_dev_anchor(&mut self, hash: &str) -> Result<(ChainAnchor, u64)> {
        ensure!(self.network == "testnet-10", "fresh DEV requires TN10");
        self.bytes = 0;
        self.budget.store(0, Ordering::Relaxed);
        let block = self.block(hash).await?;
        let response: Serializable<GetVirtualChainFromBlockResponse> = self
            .call(
                RpcApiOps::GetVirtualChainFromBlock,
                Serializable(GetVirtualChainFromBlockRequest::new(
                    hash.parse()?,
                    false,
                    Some(10),
                )),
            )
            .await?;
        ensure!(
            response.0.removed_chain_block_hashes.is_empty(),
            "fresh DEV anchor is not on the selected chain"
        );
        Ok((
            ChainAnchor {
                network: self.network.clone(),
                block_hash: block.header.hash.to_string(),
                blue_score: block.header.blue_score,
            },
            block.header.timestamp,
        ))
    }

    /// Authenticate a bounded current-state import without inventing historical
    /// acceptance. This proves only the supplied outpoints, not wallet coverage.
    pub async fn verify_current_outputs(
        &mut self,
        anchor: &ChainAnchor,
        outputs: &[CurrentOutput],
    ) -> Result<Value> {
        ensure!(
            self.network == "testnet-10" && anchor.network == self.network,
            "current import requires TN10"
        );
        let addresses = current_addresses(outputs)?;
        self.bytes = 0;
        self.budget.store(0, Ordering::Relaxed);
        let block = self.block(&anchor.block_hash).await?;
        validate_current_floor(&block, anchor)?;
        let response: Serializable<GetUtxosByAddressesResponse> = self
            .call(
                RpcApiOps::GetUtxosByAddresses,
                Serializable(GetUtxosByAddressesRequest::new(addresses)),
            )
            .await?;
        match_current_outputs(outputs, &response.0.entries, block.header.daa_score)?;
        Ok(json!({
            "hash": block.header.hash.to_string(),
            "score": block.header.blue_score,
            "time": block.header.timestamp,
            "daa": block.header.daa_score,
            "parents": block.header.parents_by_level.first().map(|parents| parents.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap_or_default()
        }))
    }

    /// Complete a bounded, source-ordered plan before its first state change.
    /// An oversized window stops safely; it never skips hashes to reach the tip.
    pub async fn prepare(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        batch_blocks: usize,
    ) -> Result<Option<ShadowPlan>> {
        self.prepare_with_cache_budget(anchor, confirmations, batch_blocks, JOIN_CACHE_BYTES)
            .await
    }

    /// Reuse a process-local hint across source reconnections. A failed or
    /// empty preparation does not report successful progress to the hint.
    pub async fn prepare_adaptive(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        hint: &mut ShadowBatchHint,
    ) -> Result<Option<ShadowPlan>> {
        let (plan, used) = self
            .prepare_sized_with_cache_budget(anchor, confirmations, hint.next, JOIN_CACHE_BYTES)
            .await?;
        if plan.is_some() {
            hint.observed(used);
        }
        Ok(plan)
    }

    async fn prepare_with_cache_budget(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        batch_blocks: usize,
        cache_bytes: usize,
    ) -> Result<Option<ShadowPlan>> {
        self.prepare_sized_with_cache_budget(anchor, confirmations, batch_blocks, cache_bytes)
            .await
            .map(|(plan, _)| plan)
    }

    async fn prepare_sized_with_cache_budget(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        batch_blocks: usize,
        cache_bytes: usize,
    ) -> Result<(Option<ShadowPlan>, usize)> {
        ensure!(
            (1..=16).contains(&batch_blocks),
            "batch blocks must be 1..16"
        );
        self.invalidation_epoch = None;
        self.spooling = false;
        let mut prefix = batch_blocks;
        loop {
            match self
                .prepare_prefix(anchor, confirmations, prefix, cache_bytes)
                .await
            {
                Err(error) if preparation_overflow(&error) && prefix > 1 => {
                    let smaller = prefix / 2;
                    tracing::warn!(
                        batch_blocks = prefix,
                        retry_blocks = smaller,
                        reason = %error,
                        "shadow source budget reached; retrying smaller canonical prefix"
                    );
                    prefix = smaller;
                }
                Err(error) if preparation_overflow(&error) && !self.spooling => {
                    tracing::warn!(reason=%error, "single canonical block requires disk-backed preparation");
                    self.spooling = true;
                }
                result => return result.map(|plan| (plan, prefix)),
            }
        }
    }

    /// Discover a bounded prefix without requesting every transaction ID in
    /// the node's much larger historical page. The cutoff is only a fetch hint;
    /// the final response still supplies all canonical acceptance evidence.
    async fn chain_page(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        batch_blocks: usize,
    ) -> Result<GetVirtualChainFromBlockResponse> {
        let preview: Serializable<GetVirtualChainFromBlockResponse> = self
            .call(
                RpcApiOps::GetVirtualChainFromBlock,
                Serializable(GetVirtualChainFromBlockRequest::new(
                    anchor.block_hash.parse()?,
                    false,
                    Some(confirmations),
                )),
            )
            .await?;
        ensure!(
            preview.0.accepted_transaction_ids.is_empty(),
            "hash-only chain reply contained acceptance data"
        );
        // Even a reorg beyond this worker's bounded replay capacity invalidates
        // published state. Fence reads before rejecting the oversized window.
        if !preview.0.removed_chain_block_hashes.is_empty() {
            self.invalidate_serving().await?;
        }
        ensure!(
            self.spooling || preview.0.removed_chain_block_hashes.len() <= REMOVAL_BLOCKS,
            "shadow removal window block budget exceeded"
        );
        if preview.0.added_chain_block_hashes.is_empty() {
            return Ok(preview.0);
        }
        let last = preview.0.added_chain_block_hashes
            [batch_blocks.min(preview.0.added_chain_block_hashes.len()) - 1];
        let hint: Serializable<GetBlockResponse> = self
            .call(
                RpcApiOps::GetBlock,
                Serializable(GetBlockRequest::new(last, false)),
            )
            .await?;
        ensure!(
            hint.0.block.header.hash == last,
            "node returned another prefix header"
        );
        let sink: Serializable<GetSinkBlueScoreResponse> = self
            .call(
                RpcApiOps::GetSinkBlueScore,
                Serializable(GetSinkBlueScoreRequest {}),
            )
            .await?;
        let cutoff = prefix_confirmations(
            confirmations,
            sink.0.blue_score,
            hint.0.block.header.blue_score,
        );
        let response: Serializable<GetVirtualChainFromBlockResponse> = self
            .call(
                RpcApiOps::GetVirtualChainFromBlock,
                Serializable(GetVirtualChainFromBlockRequest::new(
                    anchor.block_hash.parse()?,
                    true,
                    Some(cutoff),
                )),
            )
            .await?;
        if !response.0.removed_chain_block_hashes.is_empty() {
            self.invalidate_serving().await?;
        }
        Ok(response.0)
    }

    async fn prepare_prefix(
        &mut self,
        anchor: &ChainAnchor,
        confirmations: u64,
        batch_blocks: usize,
        cache_bytes: usize,
    ) -> Result<Option<ShadowPlan>> {
        self.bytes = 0;
        self.budget.store(0, Ordering::Relaxed);
        for source in &mut self.body_sources {
            source.bytes = 0;
            source.spooling = self.spooling;
        }
        ensure!(anchor.network == self.network, "anchor network mismatch");
        let started = std::time::Instant::now();
        let anchor_block = self.block(&anchor.block_hash).await?;
        let anchor_ms = started.elapsed().as_millis() as u64;
        ensure!(
            anchor_block.header.blue_score == anchor.blue_score,
            "source checkpoint score mismatch"
        );
        let chain_started = std::time::Instant::now();
        let mut r = self.chain_page(anchor, confirmations, batch_blocks).await?;
        let chain_ms = chain_started.elapsed().as_millis() as u64;
        ensure!(
            (1..=16).contains(&batch_blocks),
            "batch blocks must be 1..16"
        );
        if r.removed_chain_block_hashes.is_empty() && r.added_chain_block_hashes.is_empty() {
            ensure!(
                r.accepted_transaction_ids.is_empty(),
                "acceptance without chain change"
            );
            return Ok(None);
        }
        ensure!(
            self.spooling || r.removed_chain_block_hashes.len() <= REMOVAL_BLOCKS,
            "shadow removal window block budget exceeded"
        );
        // Every addition needs an explicit acceptance group, including empty ones.
        ensure!(
            r.accepted_transaction_ids.len() == r.added_chain_block_hashes.len()
                && r.accepted_transaction_ids
                    .iter()
                    .zip(&r.added_chain_block_hashes)
                    .all(|(g, h)| g.accepting_block_hash == *h),
            "node acceptance groups missing or unordered"
        );
        // Consume a canonical prefix, then request the next page from its hash.
        // Never discard removals or infer progress from the unprocessed suffix.
        r.added_chain_block_hashes.truncate(batch_blocks);
        r.accepted_transaction_ids.truncate(batch_blocks);
        let event = VirtualChainChangedNotification {
            removed_chain_block_hashes: r.removed_chain_block_hashes.into(),
            added_chain_block_hashes: r.added_chain_block_hashes.into(),
            accepted_transaction_ids: r.accepted_transaction_ids.into(),
        };
        let prefix: Prefix = self.network.parse::<NetworkId>()?.into();
        let hydration_started = std::time::Instant::now();
        let mut hydration = Hydration::new_mode(cache_bytes, &event, &anchor_block, self.spooling)?;
        hydration.remember(anchor_block, &event, prefix)?;
        // Returning a socket to the idle pool as soon as its reply is decoded
        // avoids a four-request barrier. All replies still share the predecode
        // byte budget; only the final canonical proof determines apply order.
        let mut pool = std::mem::take(&mut self.body_sources);
        let sources = if pool.is_empty() {
            vec![&mut *self]
        } else {
            pool.iter_mut().collect()
        };
        let result = hydration.fetch(sources, &event, prefix).await;
        self.body_sources = pool;
        result?;
        let hydration_ms = hydration_started.elapsed().as_millis() as u64;
        let Hydration {
            cache,
            mut headers,
            scheduled,
            ..
        } = hydration;
        let proof = if self.spooling {
            cache.prepare_spooled_change(&self.network, anchor, &event)?
        } else {
            cache.prepare_contiguous_change(&self.network, anchor, &event)?
        }
        .context("node window lacks continuous selected-parent path or accepted bodies")?;
        let target = proof.next_anchor().clone();
        let mut steps = Vec::new();
        for hash in &proof.event().removed {
            steps.push(json!({"kind":"remove","evidence":{"hash":hash}}));
        }
        // Empty chain blocks must also become durable before checkpoint advance.
        for hash in event.added_chain_block_hashes.iter() {
            let header = headers.remove(hash).context("missing canonical header")?;
            steps.push(json!({"kind":"anchor","evidence":header}));
        }
        if let Some(window) = &proof.event().window {
            let mut input_count = 0usize;
            let mut body_bytes = 0usize;
            for tx in &window.transactions {
                input_count = input_count.saturating_add(tx.inputs.len());
                body_bytes = body_bytes.saturating_add(serde_json::to_vec(tx)?.len());
                enforce_work_target(self.work_target, event.added_chain_block_hashes.len(), input_count, body_bytes)?;
                steps.push(json!({"kind":"apply","evidence":tx}));
            }
        }
        let mut spooled = None;
        if self.spooling {
            let mut store = crate::preparation_spool::StepSpool::new()?;
            cache.resolve_spooled(&event.accepted_transaction_ids, |tx| {
                store.push(&json!({"kind":"apply","evidence":tx}))
            })?;
            spooled = Some(store);
        }
        let steps = Value::Array(steps);
        ensure!(
            serde_json::to_vec(&steps)?.len() <= PLAN_BYTES,
            "shadow prepared plan exceeds budget"
        );
        tracing::info!(
            anchor_ms,
            chain_ms,
            hydration_ms,
            total_ms = started.elapsed().as_millis() as u64,
            wire_bytes = self.bytes + self.body_sources.iter().map(|s| s.bytes).sum::<usize>(),
            cache_bytes = cache.charged_bytes(),
            bodies = scheduled.len(),
            blocks = event.added_chain_block_hashes.len(),
            "shadow source preparation phases"
        );
        Ok(Some(ShadowPlan {
            target,
            steps,
            spooled,
        }))
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn shadow_wire_reservation_survives_production_reply_queue() {
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url=format!("ws://{}",listener.local_addr().unwrap());
        let queued=Arc::new(tokio::sync::Notify::new());
        let release=Arc::new(tokio::sync::Semaphore::new(0));
        let signal=queued.clone();let gate=release.clone();
        let server=tokio::spawn(async move {
            let mut peers=tokio::task::JoinSet::new();
            loop {
                let (stream,_)=listener.accept().await.unwrap();
                let signal=signal.clone();let gate=gate.clone();
                peers.spawn(async move {
                    let mut socket=tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Binary(bytes)))=socket.next().await {
                        let mut wire=bytes.as_slice();
                        let h=BorshReqHeader::<RpcApiOps,u64>::deserialize(&mut wire).unwrap();
                        let reply=match h.op {
                            RpcApiOps::GetServerInfo=>response(h.id.unwrap(),h.op,Serializable(info("testnet-10"))),
                            RpcApiOps::GetBlock=>{
                                let req=Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap().0;
                                let n=(8..=10).find(|n|hash(*n)==req.hash).unwrap();
                                if n==10 {signal.notify_one();}
                                if n!=9 {gate.acquire().await.unwrap().forget();}
                                response(h.id.unwrap(),h.op,Serializable(GetBlockResponse{block:block(n)}))
                            },
                            _=>panic!("unexpected RPC")
                        };
                        if socket.send(Message::Binary(reply)).await.is_err(){break;}
                    }
                });
            }
        });
        let mut first=ShadowSource::connect(&url,"testnet-10").await.unwrap();
        let mut second=ShadowSource::connect(&url,"testnet-10").await.unwrap();
        first.spooling=true;second.spooling=true;second.budget=first.budget.clone();
        // Connection handshakes predate spool mode and retain their window charge.
        let budget=first.budget.clone();
        let baseline=budget.load(Ordering::Relaxed);
        let event=VirtualChainChangedNotification{removed_chain_block_hashes:vec![].into(),added_chain_block_hashes:vec![].into(),accepted_transaction_ids:vec![].into()};
        let mut hydration=Hydration::new_mode(JOIN_CACHE_BYTES,&event,&block(1),true).unwrap();
        hydration.queue=VecDeque::from([hash(8),hash(9),hash(10)]);
        let observe=async {
            queued.notified().await; // Request 10 proves reply 9 entered Hydration's ready queue.
            assert!(budget.load(Ordering::Relaxed)>baseline,"queued out-of-order reply lost its reservation");
            release.add_permits(2);
        };
        let result=tokio::time::timeout(Duration::from_secs(5),async {
            let (f,())=tokio::join!(hydration.fetch(vec![&mut first,&mut second],&event,Prefix::Testnet),observe);f
        }).await;
        server.abort();
        result.unwrap().unwrap();
        assert_eq!(budget.load(Ordering::Relaxed),baseline);
    }
    use super::*;
    use workflow_rpc::messages::borsh::BorshServerMessageHeader;

    include!("shadow_source_window_tests.rs");
    include!("shadow_source_frame_tests.rs");
    include!("shadow_source_page_tests.rs");
    include!("shadow_source_direct_tests.rs");
    include!("shadow_source_parallel_tests.rs");
    include!("shadow_source_spool_tests.rs");

    fn hash(n: u8) -> RpcHash {
        hex::encode([n; 32]).parse().unwrap()
    }
    fn current_fixture(n: u8) -> (CurrentOutput, RpcUtxosByAddressesEntry) {
        let address = RpcAddress::new(
            Prefix::Testnet,
            kaspa_addresses::Version::ScriptHash,
            &[n; 32],
        );
        let mut script = vec![0xaa, 0x20];
        script.extend([n; 32]);
        script.push(0x87);
        let output = CurrentOutput {
            txid: hash(n).to_string(),
            vout: 0,
            covenant_id: hash(9).to_string(),
            address: address.to_string(),
            amount: 1000,
            script_public_key: hex::encode(&script),
            block_daa_score: 0,
            redeem_script_hex: "01".into(),
            extension: None,
        };
        let entry = RpcUtxosByAddressesEntry {
            address: Some(address),
            outpoint: RpcTransactionOutpoint {
                transaction_id: hash(n),
                index: 0,
            },
            utxo_entry: RpcUtxoEntry::new(
                1000,
                kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, script),
                0,
                false,
                Some(hash(9)),
            ),
        };
        (output, entry)
    }
    fn block(n: u8) -> RpcBlock {
        let h = hash(n);
        let parent = hash(n.saturating_sub(1));
        RpcBlock {
            header: RpcHeader {
                hash: h,
                version: 1,
                parents_by_level: vec![vec![parent]],
                hash_merkle_root: h,
                accepted_id_merkle_root: h,
                utxo_commitment: h,
                timestamp: u64::from(n) * 1000,
                bits: 0,
                nonce: 0,
                daa_score: u64::from(n),
                blue_work: Default::default(),
                blue_score: u64::from(n),
                pruning_point: hash(0),
            },
            transactions: vec![],
            verbose_data: Some(RpcBlockVerboseData {
                hash: h,
                difficulty: 0.0,
                selected_parent_hash: parent,
                transaction_ids: vec![],
                is_header_only: false,
                blue_score: u64::from(n),
                children_hashes: vec![],
                merge_set_blues_hashes: vec![],
                merge_set_reds_hashes: vec![],
                is_chain_block: true,
            }),
        }
    }
    fn info(network: &str) -> GetServerInfoResponse {
        GetServerInfoResponse {
            rpc_api_version: 1,
            rpc_api_revision: 0,
            server_version: "synthetic".into(),
            network_id: network.parse().unwrap(),
            has_utxo_index: true,
            is_synced: true,
            virtual_daa_score: 4,
        }
    }
    fn response<R: BorshSerialize>(id: u64, op: RpcApiOps, body: R) -> Vec<u8> {
        let mut bytes = borsh::to_vec(&BorshServerMessageHeader::new(
            Some(id),
            ServerMessageKind::Success,
            Some(op),
        ))
        .unwrap();
        bytes.extend(
            borsh::to_vec(&std::result::Result::<R, workflow_rpc::error::ServerError>::Ok(body))
                .unwrap(),
        );
        bytes
    }
    #[tokio::test]
    async fn handshake_distinguishes_unsynced_source_from_wrong_network() {
        for (network, synced, expected) in [
            ("testnet-10", false, "source_unavailable"),
            ("mainnet", true, "network mismatch"),
            ("mainnet", false, "network mismatch"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let Message::Binary(bytes) = socket.next().await.unwrap().unwrap() else {
                    panic!("expected RPC request")
                };
                let mut wire = bytes.as_slice();
                let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                assert_eq!(header.op, RpcApiOps::GetServerInfo);
                let mut status = info(network);
                status.is_synced = synced;
                socket
                    .send(Message::Binary(response(
                        header.id.unwrap(),
                        header.op,
                        Serializable(status),
                    )))
                    .await
                    .unwrap();
            });
            let error = match ShadowSource::connect(&url, "testnet-10").await {
                Ok(_) => panic!("invalid source was accepted"),
                Err(error) => format!("{error:#}"),
            };
            assert!(error.contains(expected), "{error}");
            if network == "testnet-10" {
                assert!(!error.contains("mismatch"));
            }
            task.await.unwrap();
        }
    }

    #[test]
    fn shadow_hydration_admission_is_bounded_before_fetch() {
        let mut queue = VecDeque::new();
        let mut scheduled = BTreeSet::new();
        for n in 0..FETCH_BLOCKS {
            schedule_body(
                &mut queue,
                &mut scheduled,
                format!("{n:064x}").parse().unwrap(),
            )
            .unwrap();
        }
        // Duplicates consume no additional capacity, including after dequeue.
        queue.pop_front();
        schedule_body(&mut queue, &mut scheduled, hash(0)).unwrap();
        assert_eq!(queue.len(), FETCH_BLOCKS - 1);
        let extra: RpcHash = hex::encode([1u8; 31].into_iter().chain([2]).collect::<Vec<_>>())
            .parse()
            .unwrap();
        assert!(schedule_body(&mut queue, &mut scheduled, extra).is_err());
        assert_eq!(scheduled.len(), FETCH_BLOCKS);
        assert_eq!(queue.len(), FETCH_BLOCKS - 1);
    }

    #[test]
    fn current_output_admission_requires_bounded_unique_tn10_outpoints() {
        assert!(current_addresses(&[]).is_err());
        assert_eq!(current_addresses(&[current_fixture(8).0]).unwrap().len(), 1);
        assert!(current_addresses(&[current_fixture(8).0, current_fixture(8).0]).is_err());
        let mut wrong_network = current_fixture(8).0;
        wrong_network.address = RpcAddress::new(
            Prefix::Mainnet,
            kaspa_addresses::Version::ScriptHash,
            &[8; 32],
        )
        .to_string();
        assert!(current_addresses(&[wrong_network]).is_err());
        let outputs = (0..=crate::bounded_notification::MAX_CURRENT_UTXOS)
            .map(|_| current_fixture(8).0)
            .collect::<Vec<_>>();
        assert!(current_addresses(&outputs)
            .unwrap_err()
            .to_string()
            .contains("count outside limits"));
        let mut outputs = (0..=255).map(|n| current_fixture(n).0).collect::<Vec<_>>();
        let mut extra = current_fixture(8).0;
        extra.vout = 1;
        let mut payload = [8; 32];
        payload[0] = 9;
        extra.address = RpcAddress::new(
            Prefix::Testnet,
            kaspa_addresses::Version::ScriptHash,
            &payload,
        )
        .to_string();
        outputs.push(extra);
        assert!(current_addresses(&outputs)
            .unwrap_err()
            .to_string()
            .contains("address limit"));
    }

    #[test]
    fn current_outputs_require_exact_live_bindings_and_pre_seed_age() {
        let (output, entry) = current_fixture(8);
        match_current_outputs(&[output], &[entry], 1).unwrap();
        for field in 0..8 {
            let (output, mut entry) = current_fixture(8);
            match field {
                0 => entry.outpoint.index += 1,
                1 => entry.utxo_entry.amount += 1,
                2 => entry.utxo_entry.script_public_key.version = 1,
                3 => {
                    entry.utxo_entry.script_public_key =
                        kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, vec![1])
                }
                4 => entry.utxo_entry.covenant_id = Some(hash(7)),
                5 => entry.utxo_entry.covenant_id = None,
                6 => entry.utxo_entry.block_daa_score += 1,
                _ => entry.address = None,
            }
            assert!(
                match_current_outputs(&[output], &[entry], 1).is_err(),
                "field {field}"
            );
        }
        let (output, entry) = current_fixture(8);
        assert!(match_current_outputs(&[output], &[entry], 0).is_err());
        assert!(match_current_outputs(&[current_fixture(8).0], &[], 1).is_err());
        assert!(match_current_outputs(
            &[current_fixture(8).0],
            &[current_fixture(8).1, current_fixture(8).1],
            1
        )
        .is_err());
    }

    #[test]
    fn shadow_response_preflight_accepts_pinned_serializers_and_rejects_truncation() {
        let chain = GetVirtualChainFromBlockResponse::new(
            vec![hash(1)],
            vec![hash(2)],
            vec![RpcAcceptedTransactionIds {
                accepting_block_hash: hash(2),
                accepted_transaction_ids: vec![hash(3)],
            }],
        );
        for (op, payload) in [
            (
                RpcApiOps::GetServerInfo,
                borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
                    info("testnet-10"),
                )))
                .unwrap(),
            ),
            (
                RpcApiOps::GetBlock,
                borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
                    GetBlockResponse { block: block(1) },
                )))
                .unwrap(),
            ),
            (
                RpcApiOps::GetVirtualChainFromBlock,
                borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
                    chain,
                )))
                .unwrap(),
            ),
            (
                RpcApiOps::GetUtxosByAddresses,
                borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
                    GetUtxosByAddressesResponse::new(vec![current_fixture(8).1]),
                )))
                .unwrap(),
            ),
        ] {
            crate::bounded_notification::validate_shadow_response(op, &payload).unwrap();
            for end in 0..payload.len() {
                assert!(
                    crate::bounded_notification::validate_shadow_response(op, &payload[..end])
                        .is_err()
                );
            }
            let mut trailing = payload;
            trailing.push(0);
            assert!(crate::bounded_notification::validate_shadow_response(op, &trailing).is_err());
        }
    }
    async fn node(network: &str) -> (String, tokio::task::JoinHandle<()>) {
        node_with_removal(network, false).await
    }
    async fn node_with_removal(
        network: &str,
        removed: bool,
    ) -> (String, tokio::task::JoinHandle<()>) {
        node_with_options(network, removed, false).await
    }
    async fn node_with_options(
        network: &str,
        removed: bool,
        forbid_chain_walk: bool,
    ) -> (String, tokio::task::JoinHandle<()>) {
        node_with_connections(network, removed, forbid_chain_walk, 1).await
    }
    async fn node_with_connections(
        network: &str,
        removed: bool,
        forbid_chain_walk: bool,
        connections: usize,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let network = network.to_owned();
        let task = tokio::spawn(async move {
            let mut workers = Vec::new();
            for _ in 0..connections {
                let (stream, _) = listener.accept().await.unwrap();
                let network = network.clone();
                workers.push(tokio::spawn(async move {
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                        let mut wire = bytes.as_slice();
                        let header =
                            BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                        let id = header.id.unwrap();
                        let op = header.op;
                        let bytes = match op {
                            RpcApiOps::GetServerInfo => {
                                response(id, op, Serializable(info(&network)))
                            }
                            RpcApiOps::GetSinkBlueScore => {
                                response(id, op, Serializable(GetSinkBlueScoreResponse::new(100)))
                            }
                            RpcApiOps::GetVirtualChainFromBlock => {
                                assert!(
                                    !forbid_chain_walk,
                                    "current import must not walk from the seed floor"
                                );
                                let request =
                            Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire)
                                .unwrap();
                                assert_eq!(request.0.start_hash, hash(1));
                                response(
                                    id,
                                    op,
                                    Serializable(GetVirtualChainFromBlockResponse::new(
                                        if removed { vec![hash(1)] } else { vec![] },
                                        vec![hash(2), hash(3), hash(4)],
                                        (2..=4)
                                            .filter(|_| request.0.include_accepted_transaction_ids)
                                            .map(|n| RpcAcceptedTransactionIds {
                                                accepting_block_hash: hash(n),
                                                accepted_transaction_ids: vec![],
                                            })
                                            .collect(),
                                    )),
                                )
                            }
                            RpcApiOps::GetBlock => {
                                let request =
                                    Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap();
                                let n = (0..=4).find(|n| hash(*n) == request.0.hash).unwrap();
                                if connections > 1 {
                                    tokio::time::sleep(Duration::from_millis((5 - n as u64) * 5))
                                        .await;
                                }
                                let mut block = block(n);
                                if removed && n == 1 {
                                    block.verbose_data.as_mut().unwrap().is_chain_block = false;
                                }
                                response(id, op, Serializable(GetBlockResponse { block }))
                            }
                            RpcApiOps::GetUtxosByAddresses => {
                                let request =
                                    Serializable::<GetUtxosByAddressesRequest>::try_from_slice(
                                        wire,
                                    )
                                    .unwrap();
                                assert_eq!(
                                    request.0.addresses,
                                    vec![current_fixture(8).1.address.unwrap()]
                                );
                                response(
                                    id,
                                    op,
                                    Serializable(GetUtxosByAddressesResponse::new(vec![
                                        current_fixture(8).1,
                                    ])),
                                )
                            }
                            _ => panic!("unexpected source operation"),
                        };
                        socket.send(Message::Binary(bytes)).await.unwrap();
                    }
                }));
            }
            for worker in workers {
                worker.await.unwrap();
            }
        });
        (url, task)
    }
    #[sqlx::test(migrations = false)]
    async fn shadow_removal_fences_serving_even_when_later_hydration_fails(pool: sqlx::PgPool) {
        removal_fences_before_failure(pool, 1).await;
    }

    #[sqlx::test(migrations = false)]
    async fn shadow_oversized_removal_fences_serving_before_budget_rejection(pool: sqlx::PgPool) {
        removal_fences_before_failure(pool, REMOVAL_BLOCKS + 1).await;
    }

    async fn removal_fences_before_failure(pool: sqlx::PgPool, removals: usize) {
        sqlx::raw_sql("CREATE SCHEMA shadow_v2; CREATE TABLE shadow_v2.serving(ready boolean,invalidation_pending boolean,reorg_epoch bigint); INSERT INTO shadow_v2.serving VALUES(true,false,0)")
            .execute(&pool).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                let mut wire = bytes.as_slice();
                let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                let id = header.id.unwrap();
                let op = header.op;
                let reply = match op {
                    RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                    RpcApiOps::GetBlock => {
                        let request =
                            Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap();
                        if request.0.hash == hash(2) {
                            break;
                        }
                        response(id, op, Serializable(GetBlockResponse { block: block(1) }))
                    }
                    RpcApiOps::GetVirtualChainFromBlock => response(
                        id,
                        op,
                        Serializable(GetVirtualChainFromBlockResponse::new(
                            (1..=removals)
                                .map(|n| format!("{n:064x}").parse::<RpcHash>().unwrap())
                                .collect(),
                            vec![hash(2)],
                            vec![],
                        )),
                    ),
                    _ => panic!("unexpected RPC"),
                };
                socket.send(Message::Binary(reply)).await.unwrap();
            }
        });
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        source.fence_serving_on_removal(pool.clone());
        assert!(source
            .prepare(
                &ChainAnchor {
                    network: "testnet-10".into(),
                    block_hash: hash(1).to_string(),
                    blue_score: 1
                },
                0,
                1
            )
            .await
            .is_err());
        let row: (bool, bool, i64) =
            sqlx::query_as("SELECT ready,invalidation_pending,reorg_epoch FROM shadow_v2.serving")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(row, (false, true, 1));
        drop(source);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn shadow_parallel_hydration_preserves_node_order_and_reuses_sockets() {
        let (url, server) = node_with_connections("testnet-10", false, false, 5).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        source.enable_parallel_fetch(&url).await.unwrap();
        let anchor = ChainAnchor {
            network: "testnet-10".into(),
            block_hash: hash(1).to_string(),
            blue_score: 1,
        };
        for _ in 0..2 {
            let plan = source.prepare(&anchor, 0, 3).await.unwrap().unwrap();
            let hashes: Vec<_> = plan
                .steps
                .as_array()
                .unwrap()
                .iter()
                .filter(|s| s["kind"] == "anchor")
                .map(|s| s["evidence"]["hash"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(
                hashes,
                vec![
                    hash(2).to_string(),
                    hash(3).to_string(),
                    hash(4).to_string()
                ]
            );
        }
        drop(source);
        server.await.unwrap();
    }
    #[tokio::test]
    async fn shadow_source_consumes_only_a_continuous_bounded_prefix() {
        let (url, server) = node("testnet-10").await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let plan = source
            .prepare(
                &ChainAnchor {
                    network: "testnet-10".into(),
                    block_hash: hash(1).to_string(),
                    blue_score: 1,
                },
                0,
                2,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.target.block_hash, hash(3).to_string());
        assert_eq!(plan.steps.as_array().unwrap().len(), 2);
        assert!(plan
            .steps
            .as_array()
            .unwrap()
            .iter()
            .all(|step| step["kind"] == "anchor"));
        drop(source);
        server.await.unwrap();
    }
    #[tokio::test]
    async fn shadow_source_rejects_wrong_seed_checkpoint_score() {
        let (url, server) = node("testnet-10").await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let error = source
            .prepare(
                &ChainAnchor {
                    network: "testnet-10".into(),
                    block_hash: hash(1).to_string(),
                    blue_score: 999,
                },
                0,
                2,
            )
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("checkpoint score mismatch"));
        drop(source);
        server.await.unwrap();
    }
    #[tokio::test]
    async fn shadow_history_source_accepts_paged_inputs_and_preserves_output_bound() {
        let (url, server) = node("testnet-10").await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let mut body = tn12_indexer_core::RestTransaction::default();
        body.outputs = vec![tn12_indexer_core::RestTxOutput {
            script_public_key: format!("20{}ac", "71".repeat(32)),
            ..Default::default()
        }];
        for count in [80, 256] {
            body.inputs = (0..count).map(|_| Default::default()).collect();
            source.verify_history_outputs(&body).await.unwrap();
        }
        body.inputs.push(Default::default());
        assert!(source.verify_history_outputs(&body).await.unwrap_err()
            .to_string().contains("history oversized"));
        body.inputs.clear();
        body.outputs = vec![body.outputs[0].clone(); 33];
        assert!(source.verify_history_outputs(&body).await.unwrap_err()
            .to_string().contains("history oversized"));
        drop(source);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn shadow_source_rejects_another_network() {
        let (url, server) = node("testnet-11").await;
        assert!(ShadowSource::connect(&url, "testnet-10").await.is_err());
        server.await.unwrap();
    }
    #[tokio::test]
    async fn fresh_dev_anchor_requires_source_chain_membership() {
        for removed in [false, true] {
            let (endpoint, task) = node_with_removal("testnet-10", removed).await;
            let mut source = ShadowSource::connect(&endpoint, "testnet-10")
                .await
                .unwrap();
            let result = source.fresh_dev_anchor(&hash(1).to_string()).await;
            if removed {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("not on the selected chain"));
            } else {
                let (anchor, time) = result.unwrap();
                assert_eq!(anchor.block_hash, hash(1).to_string());
                assert_eq!(anchor.blue_score, 1);
                assert_eq!(time, 1000);
            }
            task.abort();
        }
    }

    #[tokio::test]
    async fn current_import_verifies_source_floor_and_live_utxos() {
        for (removed, score) in [(false, 1), (true, 1), (false, 999)] {
            let (endpoint, task) = node_with_options("testnet-10", removed, true).await;
            let mut source = ShadowSource::connect(&endpoint, "testnet-10")
                .await
                .unwrap();
            let anchor = ChainAnchor {
                network: "testnet-10".into(),
                block_hash: hash(1).to_string(),
                blue_score: score,
            };
            let result = source
                .verify_current_outputs(&anchor, &[current_fixture(8).0])
                .await;
            if removed || score != 1 {
                assert!(result.is_err());
            } else {
                assert_eq!(
                    result.unwrap(),
                    json!({"hash":hash(1).to_string(),"score":1,"time":1000,"daa":1,"parents":[hash(0).to_string()]})
                );
            }
            drop(source);
            task.await.unwrap();
        }
    }

    #[test]
    fn current_floor_requires_matching_canonical_verbose_evidence() {
        let anchor = ChainAnchor {
            network: "testnet-10".into(),
            block_hash: hash(1).to_string(),
            blue_score: 1,
        };
        validate_current_floor(&block(1), &anchor).unwrap();
        for field in 0..6 {
            let mut candidate = block(1);
            match field {
                0 => candidate.verbose_data = None,
                1 => candidate.verbose_data.as_mut().unwrap().is_chain_block = false,
                2 => candidate.verbose_data.as_mut().unwrap().hash = hash(2),
                3 => candidate.verbose_data.as_mut().unwrap().blue_score = 2,
                4 => candidate.header.hash = hash(2),
                _ => candidate.header.blue_score = 2,
            }
            assert!(
                validate_current_floor(&candidate, &anchor).is_err(),
                "field {field}"
            );
        }
    }
    #[tokio::test]
    async fn retained_history_with_pruned_header_still_verifies_current_outputs() {
        let (url, task) = node_with_options("testnet-10", false, true).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let (output, _) = current_fixture(8);
        let mut body = tn12_indexer_core::RestTransaction {
            transaction_id: output.txid,
            is_accepted: true,
            // The mock has no header 42 and panics if it is requested.
            accepting_block_hash: Some(hash(42).to_string()),
            accepting_block_blue_score: Some(1),
            outputs: vec![tn12_indexer_core::RestTxOutput {
                index: 0,
                amount: output.amount,
                script_public_key: output.script_public_key,
                covenant_id: Some(output.covenant_id),
                ..Default::default()
            }],
            ..Default::default()
        };
        source.verify_history_outputs(&body).await.unwrap();
        body.outputs[0].amount += 1;
        assert!(
            source.verify_history_outputs(&body).await.is_err(),
            "current output verification remains mandatory"
        );
        drop(source);
        task.await.unwrap();
    }
}

#[cfg(test)]
mod work_target_tests {
    use super::*;

    #[test]
    fn dense_multi_block_windows_shrink_but_single_blocks_make_progress() {
        assert!(enforce_work_target(WindowWorkTarget::default(), 16, 1024, 512 * 1024).is_ok());
        for (inputs, bytes) in [(1025, 1), (1, 512 * 1024 + 1)] {
            let error = enforce_work_target(WindowWorkTarget::default(), 2, inputs, bytes).unwrap_err();
            assert!(preparation_overflow(&error));
            assert!(enforce_work_target(WindowWorkTarget::default(), 1, inputs, bytes).is_ok());
        }
        assert!(enforce_work_target(WindowWorkTarget::default(), 1, usize::MAX, usize::MAX).is_ok());
    }
}
