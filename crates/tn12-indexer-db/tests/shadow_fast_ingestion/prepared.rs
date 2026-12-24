use super::super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use tn12_indexer_core::{blake2b_256, KnownTemplate};
use tn12_indexer_decoder::{registry::DecoderRegistry, TemplateDecoder};

struct Decoder {
    failure: bool,
    unsupported: bool,
    gate: Option<(
        Arc<tokio::sync::Notify>,
        Mutex<std::sync::mpsc::Receiver<()>>,
    )>,
    calls: Option<Arc<AtomicUsize>>,
}
impl TemplateDecoder for Decoder {
    fn template(&self) -> KnownTemplate {
        KnownTemplate::TimeLockVault
    }
    fn script_hash(&self) -> [u8; 32] {
        blake2b_256(&[0x51])
    }
    fn matches_reveal_script(&self, reveal: &[u8]) -> bool {
        reveal == [0x51]
    }
    fn unsupported_reveal_reason(&self, reveal: &[u8]) -> Option<&'static str> {
        (self.unsupported && reveal == [0x51]).then_some("test_future_version")
    }
    fn decode_constructor(&self, _: &[u8]) -> anyhow::Result<Value> {
        if let Some(calls) = &self.calls {
            calls.fetch_add(1, Ordering::SeqCst);
        }
        if let Some((started, release)) = &self.gate {
            started.notify_one();
            release
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(10))?;
        }
        anyhow::ensure!(!self.failure, "speculative constructor failure");
        Ok(json!({"version": 2}))
    }
    fn decode_state(&self, bytes: &[u8]) -> anyhow::Result<Value> {
        self.decode_constructor(bytes)
    }
    fn decode_action(&self, _: &[u8]) -> Option<String> {
        Some("spend".into())
    }
}
fn writer(pool: &PgPool, decoder: Decoder) -> PgPersister {
    let mut registry = DecoderRegistry::new();
    registry.register(Arc::new(decoder));
    PgPersister::with_decoders(pool.clone(), registry)
}
fn body(id: u8, parent: Option<u8>) -> RestTransaction {
    let mut tx = identity_body(id, parent);
    let script = format!("aa20{}87", hex::encode(blake2b_256(&[0x51])));
    tx.outputs[0].script_public_key = script.clone();
    for input in &mut tx.inputs {
        input.signature_script = "0151".into();
        input.previous_outpoint_script = Some(script.clone());
        input.previous_outpoint_amount = Some(1);
    }
    tx
}

#[sqlx::test(migrations = "./migrations")]
async fn preparation_holds_no_writer_locks_and_rejects_takeover(pool: PgPool) {
    let (epoch, plan) = identity_plan(&pool, &[body(2, Some(1))]).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let (release, receiver) = std::sync::mpsc::channel();
    let writer = writer(
        &pool,
        Decoder {
            failure: false,
            unsupported: false,
            gate: Some((started.clone(), Mutex::new(receiver))),
            calls: None,
        },
    );
    let task =
        tokio::spawn(async move { writer.apply_shadow_ingestion_window(epoch, plan, 0).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT epoch FROM shadow_v2.control FOR UPDATE NOWAIT")
        .execute(&mut *lock)
        .await
        .unwrap();
    let available: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(0x544e31324b434332_i64)
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    assert!(available, "preparation must not own the writer lock");
    sqlx::query(
        "UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '10 minutes'",
    )
    .execute(&mut *lock)
    .await
    .unwrap();
    let next: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('takeover')")
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    assert!(next > epoch);
    lock.commit().await.unwrap();
    release.send(()).unwrap();
    assert!(task.await.unwrap().is_err());
    let progress: (i64, i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (0, 0));
}

#[sqlx::test(migrations = "./migrations")]
async fn missing_parent_bypasses_speculative_parser_error(pool: PgPool) {
    let tx = body(2, Some(1));
    let (epoch, plan) = identity_plan(&pool, &[tx.clone(), body(3, None)]).await;
    let writer = writer(
        &pool,
        Decoder {
            failure: true,
            unsupported: false,
            gate: None,
            calls: None,
        },
    );
    for cursor in 0..2 {
        assert_eq!(
            writer
                .apply_shadow_ingestion_window(epoch, plan, cursor)
                .await
                .unwrap(),
            (1, 0)
        );
    }
    let raw: Value = sqlx::query_scalar(
        "SELECT raw_transaction FROM indexer_deferred_decodes WHERE status='pending'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(raw, serde_json::to_value(tx).unwrap());
    let progress: (i64, i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress, (2, 2));
}

#[sqlx::test(migrations = "./migrations")]
async fn opaque_routing_bypasses_speculative_parser_error(pool: PgPool) {
    let writer = writer(
        &pool,
        Decoder {
            failure: true,
            unsupported: true,
            gate: None,
            calls: None,
        },
    );
    writer.persist_tx(&body(1, None)).await.unwrap();
    // The failed parent is durably deferred before preparing its child.
    writer.persist_tx(&body(2, Some(1))).await.unwrap();
    let tx = body(3, Some(2));
    let (epoch, plan) = identity_plan(&pool, &[tx.clone()]).await;
    writer
        .apply_shadow_ingestion_window(epoch, plan, 0)
        .await
        .unwrap();
    let (raw, reason): (Value, String) = sqlx::query_as(
        "SELECT raw_transaction,reason FROM indexer_deferred_decodes WHERE status='pending' AND txid=$1",
    ).bind(hex::decode(&tx.transaction_id).unwrap()).fetch_one(&pool).await.unwrap();
    assert_eq!(raw, serde_json::to_value(tx).unwrap());
    assert_eq!(reason, "pending_decoder_dependency");
}

#[sqlx::test(migrations = "./migrations")]
async fn prepared_classification_matches_scalar_effects_and_undo(pool: PgPool) {
    let writer = writer(
        &pool,
        Decoder {
            failure: false,
            unsupported: false,
            gate: None,
            calls: None,
        },
    );
    let bodies = [body(1, None), body(2, Some(1))];
    for tx in &bodies {
        writer.persist_tx(tx).await.unwrap();
    }
    let expected = state(&pool).await;
    for tx in bodies.iter().rev() {
        writer
            .revert_block(&hex::decode(tx.accepting_block_hash.as_ref().unwrap()).unwrap())
            .await
            .unwrap();
    }
    let (epoch, plan) = identity_plan(&pool, &bodies).await;
    for cursor in 0..2 {
        writer
            .apply_shadow_ingestion_window(epoch, plan, cursor)
            .await
            .unwrap();
    }
    assert_eq!(state(&pool).await, expected);
    let (undo, receipts): (i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM shadow_v2.undo WHERE plan_id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events WHERE plan_id=$1)")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert!(undo > 0);
    assert_eq!(receipts, 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn matching_revision_reuses_pure_protocol_preparation_after_restart(pool: PgPool) {
    let calls = Arc::new(AtomicUsize::new(0));
    let writer = writer(
        &pool,
        Decoder {
            failure: false,
            unsupported: false,
            gate: None,
            calls: Some(calls.clone()),
        },
    );
    writer.persist_tx(&body(1, None)).await.unwrap();
    calls.store(0, Ordering::SeqCst);
    let (epoch, plan) = identity_plan(&pool, &[body(2, Some(1))]).await;

    assert_eq!(
        writer
            .apply_shadow_ingestion_window(epoch, plan, 0)
            .await
            .unwrap(),
        (1, 0)
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "current revision reuses the pure result"
    );
    assert!(
        !PgPersister::new(pool.clone())
            .apply_shadow_step(epoch, plan, 0)
            .await
            .unwrap(),
        "restart observes the durable cursor rather than reapplying"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn revision_drift_discards_preparation_and_falls_back_without_losing_progress(pool: PgPool) {
    let started = Arc::new(tokio::sync::Notify::new());
    let (release, receiver) = std::sync::mpsc::channel();
    let calls = Arc::new(AtomicUsize::new(0));
    let writer = writer(
        &pool,
        Decoder {
            failure: false,
            unsupported: false,
            gate: Some((started.clone(), Mutex::new(receiver))),
            calls: Some(calls.clone()),
        },
    );
    writer.persist_tx(&body(1, None)).await.unwrap();
    calls.store(0, Ordering::SeqCst);
    let (epoch, plan) = identity_plan(&pool, &[body(2, Some(1))]).await;
    let task =
        tokio::spawn(async move { writer.apply_shadow_ingestion_window(epoch, plan, 0).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
        .await
        .unwrap();

    let before: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut drift = pool.begin().await.unwrap();
    sqlx::query("SELECT shadow_v2.fence($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&mut *drift)
        .await
        .unwrap();
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,88,0,ARRAY[]::bytea[],1088,true,1088)")
        .bind(vec![0x88u8; 32])
        .execute(&mut *drift)
        .await
        .unwrap();
    drift.commit().await.unwrap();
    let after: i64 = sqlx::query_scalar("SELECT revision FROM shadow_v2.control")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        after > before,
        "guarded dependency change advances the revision"
    );

    // The first token releases speculative parsing; the second releases the
    // reference decode that must run after revalidation rejects it.
    release.send(()).unwrap();
    release.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap(), (1, 0));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "stale pure work is not reused"
    );
    let progress: (i64, i64) = sqlx::query_as("SELECT (SELECT cursor FROM shadow_v2.plans WHERE id=$1),(SELECT count(*) FROM shadow_v2.acceptance_events WHERE plan_id=$1)")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(progress, (1, 1));
    assert!(
        !PgPersister::new(pool.clone())
            .apply_shadow_step(epoch, plan, 0)
            .await
            .unwrap(),
        "restart retains the single committed receipt"
    );
}
