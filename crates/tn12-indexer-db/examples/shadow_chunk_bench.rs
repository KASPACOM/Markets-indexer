//! Disposable-database replay with a persistent pool. Never point at a live DB.
use anyhow::{Context, Result};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use std::time::Instant;
use tn12_indexer_db::{
    persist::{PgPersister, ShadowChunkPolicy},
    shadow,
};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    anyhow::ensure!(
        args.len() == 3 && ["scalar", "chunks"].contains(&args[2].as_str()),
        "usage: shadow_chunk_bench CAPTURE scalar|chunks"
    );
    let url = std::env::var("SHADOW_DATABASE_URL")?;
    // initialize itself rejects any existing public or shadow schema tables.
    shadow::initialize(&url, "testnet-10", "00000000-0000-0000-0000-000000000007").await?;
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    for migration in [
        include_str!("../shadow-migrations/013_indexed_fence.sql"),
        include_str!("../shadow-migrations/014_indexed_control_writes.sql"),
        include_str!("../shadow-migrations/023_coalesced_fence_heartbeat.sql"),
        include_str!("../shadow-migrations/026_keyed_canonical_control.sql"),
    ] {
        sqlx::raw_sql(migration).execute(&pool).await?;
    }
    let windows: Vec<Value> = serde_json::from_slice(&std::fs::read(&args[1])?)?;
    let first = windows.first().context("empty capture")?;
    let base = hex::decode(first["base_hash"].as_str().context("base")?)?;
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,checkpoint_score=$2,history_start_score=$2,source_validated=true").bind(&base).bind(first["target_score"].as_i64().unwrap()-1).execute(&pool).await?;
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest=$1")
        .bind(json!({"decoder_revision":include_str!("../../../decoder-compatibility.txt").trim()}))
        .execute(&pool)
        .await?;
    let mut seed = pool.begin().await?;
    sqlx::query("SET LOCAL session_replication_role=replica")
        .execute(&mut *seed)
        .await?;
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,$2,$2,'{}',0,true,0)").bind(&base).bind(first["target_score"].as_i64().unwrap()-1).execute(&mut *seed).await?;
    seed.commit().await?;
    let writer =
        PgPersister::for_wrpc(pool.clone(), "testnet-10".into())?.with_bounded_writer_lock_wait();
    let policy = ShadowChunkPolicy::from_env()?;
    let mut measurements = vec![];
    for window in windows {
        let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('disposable-benchmark')")
            .fetch_one(&pool)
            .await?;
        let plan: i64 = sqlx::query_scalar(
            "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
        )
        .bind(epoch)
        .bind(hex::decode(window["base_hash"].as_str().unwrap())?)
        .bind(hex::decode(window["target_hash"].as_str().unwrap())?)
        .bind(window["target_score"].as_i64().unwrap())
        .bind(&window["steps"])
        .fetch_one(&pool)
        .await?;
        let count = window["steps"].as_array().unwrap().len() as i64;
        let mut cursor = 0;
        let start = Instant::now();
        let mut chunks = vec![];
        while cursor < count {
            let tick = Instant::now();
            let advanced = if args[2] == "chunks" {
                writer
                    .apply_shadow_chunk(epoch, plan, cursor, policy)
                    .await?
                    .steps()
            } else {
                let plain = writer.apply_shadow_plain_batch(epoch, plan, cursor).await?;
                if plain > 0 {
                    plain
                } else {
                    writer.apply_shadow_step(epoch, plan, cursor).await?;
                    1
                }
            };
            anyhow::ensure!(advanced > 0, "replay did not advance");
            cursor += advanced;
            chunks.push(json!({"steps":advanced,"ms":tick.elapsed().as_secs_f64()*1000.0}));
        }
        measurements
            .push(json!({"steps":count,"seconds":start.elapsed().as_secs_f64(),"chunks":chunks}));
        for consumer in ["ingestor", "projection"] {
            sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
                .bind(epoch)
                .bind(plan)
                .bind(consumer)
                .execute(&pool)
                .await?;
        }
        sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control WHERE singleton))").bind(epoch).bind(plan).execute(&pool).await?;
        sqlx::query("SELECT shadow_v2.release($1,$2)")
            .bind(epoch)
            .bind(plan)
            .execute(&pool)
            .await?;
    }
    let mut state = serde_json::Map::new();
    for table in [
        "blocks",
        "covenants",
        "covenant_utxos",
        "covenant_actions",
        "covenant_summaries",
        "covenant_template_summaries",
        "indexer_deferred_decodes",
        "kcc20_holders",
        "kcc20_owner_orders",
    ] {
        let q=format!("SELECT (to_jsonb(t)-'id'-'indexed_at_ms'-'created_at'-'updated_at'-'updated_at_ms'-'last_attempt_at'-'next_attempt_at'-'first_seen_at_ms')::text FROM {table} t ORDER BY 1");
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(q)).fetch_all(&pool).await?;
        state.insert(table.into(), json!(rows));
    }
    let events:Vec<String>=sqlx::query_scalar("SELECT (to_jsonb(t)-'id'-'created_at')::text FROM shadow_v2.acceptance_events t ORDER BY plan_id,cursor").fetch_all(&pool).await?;
    state.insert("acceptances".into(), json!(events));
    println!(
        "{}",
        json!({"mode":args[2],"windows":measurements,"state":state})
    );
    pool.close().await;
    Ok(())
}
