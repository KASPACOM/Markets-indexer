//! Read-only qualification against the same retained canonical window.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use std::{path::PathBuf, time::Instant};
use tn12_indexer_crawl::{durable_inbox::ChainAnchor, shadow_source::ShadowSource};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    endpoint: String,
    #[arg(long)]
    anchor_hash: String,
    #[arg(long)]
    anchor_score: u64,
    #[arg(long, default_value_t = 4)]
    blocks: usize,
    #[arg(long, default_value_t = 10)]
    samples: usize,
    #[arg(long)]
    evidence: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    ensure!((1..=100).contains(&args.samples), "samples must be 1..100");
    let anchor = ChainAnchor {
        network: "testnet-10".into(),
        block_hash: args.anchor_hash,
        blue_score: args.anchor_score,
    };
    let mut source = ShadowSource::connect(&args.endpoint, &anchor.network).await?;
    source.enable_parallel_fetch(&args.endpoint).await?;
    let mut first = None;
    for sample in 0..args.samples {
        let started = Instant::now();
        let plan = source
            .prepare(&anchor, 10, args.blocks)
            .await?
            .context("window has no progress")?;
        let elapsed_us = started.elapsed().as_micros();
        let evidence = serde_json::json!({"target":plan.target,"steps":plan.steps});
        if let Some(first) = &first {
            ensure!(
                *first == evidence,
                "source evidence changed during benchmark"
            );
        } else {
            // Refuse to overwrite another run's evidence or an existing file.
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&args.evidence)?;
            serde_json::to_writer(file, &evidence)?;
            first = Some(evidence);
        }
        println!(
            "{}",
            serde_json::json!({"sample":sample,"elapsed_us":elapsed_us,
            "scores":plan.target.blue_score.saturating_sub(anchor.blue_score)})
        );
    }
    Ok(())
}
