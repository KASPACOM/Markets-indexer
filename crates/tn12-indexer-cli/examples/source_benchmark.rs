//! Read-only qualification against the same retained canonical window.
use anyhow::{ensure, Context, Result};
use clap::Parser;
use std::{
    fs::File,
    io::{Read, Write},
    path::PathBuf,
    time::Instant,
};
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
    for sample in 0..args.samples {
        let started = Instant::now();
        let plan = source
            .prepare(&anchor, 10, args.blocks)
            .await?
            .context("window has no progress")?;
        let elapsed_us = started.elapsed().as_micros();
        let mut output = if sample == 0 {
            EvidenceOutput {
                file: std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&args.evidence)?,
                compare: false,
            }
        } else {
            EvidenceOutput {
                file: File::open(&args.evidence)?,
                compare: true,
            }
        };
        output.write_all(b"{\"target\":")?;
        serde_json::to_writer(&mut output, &plan.target)?;
        output.write_all(b",\"steps\":[")?;
        let mut separator = false;
        plan.visit_steps(|step| {
            if separator {
                output.write_all(b",")?;
            }
            separator = true;
            serde_json::to_writer(&mut output, step)?;
            Ok(())
        })?;
        output.write_all(b"]}")?;
        if output.compare {
            ensure!(
                output.file.read(&mut [0u8; 1])? == 0,
                "source evidence changed during benchmark"
            );
        }
        println!(
            "{}",
            serde_json::json!({"sample":sample,"elapsed_us":elapsed_us,
            "scores":plan.target.blue_score.saturating_sub(anchor.blue_score),"steps":plan.step_count(),"spooled":plan.spooled.is_some()})
        );
    }
    Ok(())
}

// Compare the entire staged plan without retaining a second in-memory copy.
struct EvidenceOutput {
    file: File,
    compare: bool,
}
impl Write for EvidenceOutput {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if !self.compare {
            return self.file.write(data);
        }
        let mut buffer = [0u8; 8192];
        for chunk in data.chunks(8192) {
            self.file.read_exact(&mut buffer[..chunk.len()])?;
            if buffer[..chunk.len()] != *chunk {
                return Err(std::io::Error::other(
                    "source evidence changed during benchmark",
                ));
            }
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
