//! Read-only source collection, separate from canonical mutations.
use super::*;
use tn12_indexer_core::{authenticated_parent_body, RestTransaction};
use tn12_indexer_crawl::RestClient;

#[derive(Debug, PartialEq, Eq)]
pub enum Collection {
    Complete,
    More,
    Missing(String),
}

pub async fn collect(pool: &PgPool, rest: &RestClient, source: &str, owner: &str,
    job: &(i64,i64,i64,String)) -> Result<Collection> {
    let raw: Value=sqlx::query_scalar("SELECT raw_transaction FROM indexer_deferred_decodes WHERE sequence=$1 AND status='pending'")
        .bind(job.2).fetch_one(pool).await?;
    let body: RestTransaction=serde_json::from_value(raw)?;
    ensure!(body.inputs.len()<=256,"history oversized: parent frontier exceeds 256 inputs");
    let offset:i32=sqlx::query_scalar("SELECT parent_scan_offset FROM shadow_v2.history_jobs WHERE id=$1").bind(job.0).fetch_one(pool).await?;
    let mut fetched=0;
    let mut seen=std::collections::BTreeSet::new();
    for (index,input) in body.inputs.iter().enumerate().skip(offset as usize) {
        if fetched==2 {return Ok(Collection::More);}
        let next=if index+1==body.inputs.len(){0}else{(index+1) as i32};
        let owned:bool=sqlx::query_scalar("SELECT shadow_v2.history_parent_cursor($1,$2,$3,$4)").bind(job.0).bind(job.1).bind(owner).bind(next).fetch_one(pool).await?;
        if !owned {return Ok(Collection::Complete);}

        if !body.needs_input_identity(input) && !input.requires_covenant_identity() {continue;}
        let id=&input.previous_outpoint_hash;
        let known: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shadow_v2.history_parent_bodies WHERE txid=$1) OR EXISTS(SELECT 1 FROM covenant_utxos WHERE txid=$1 AND vout=$2) OR EXISTS(SELECT 1 FROM shadow_v2.acceptance_events a JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor JOIN blocks b ON b.hash=a.block_hash AND b.is_chain_block WHERE a.txid=$1 AND a.kind='accepted' AND s.kind='apply')")
            .bind(hex::decode(id)?).bind(input.previous_outpoint_index.parse::<i32>()?).fetch_one(pool).await?;
        if !should_collect_parent(known,id,&mut seen) {continue;}
        // Two jobs run concurrently. Each retains at most two bounded responses
        // per pass; already stored bodies survive lease loss and process restarts.
        fetched+=1;
        let result: Result<Value> = async {
            let mut parent=rest.get_transaction_with_explicit_acceptance(id).await?;
            ensure!(parent.transaction_id.eq_ignore_ascii_case(id),"history integrity: parent identity mismatch");
            parent.normalize_missing_output_indexes();
            let parent=authenticated_parent_body(&parent).context("history source_unavailable: parent commitment cannot be authenticated")?;
            let raw=serde_json::to_value(parent)?;
            ensure!(serde_json::to_vec(&raw)?.len()<=1024*1024,"history parent body exceeds evidence capacity");
            Ok(raw)
        }.await;
        let raw=match result {
            Ok(raw)=>raw,
            // Explicit source absence is distinct from a page/scheduling yield.
            // Preserve the next-input cursor so recent jobs can keep collecting.
            Err(error) if RestClient::is_missing_transaction(&error)=>return Ok(Collection::Missing(id.clone())),
            Err(error)=> {
                // Retry the failed input, not its successor, under the same lease.
                let owned:bool=sqlx::query_scalar("SELECT shadow_v2.history_parent_cursor($1,$2,$3,$4)")
                    .bind(job.0).bind(job.1).bind(owner).bind(index as i32).fetch_one(pool).await?;
                if !owned {return Ok(Collection::Complete);}
                return Err(error.context("history source_unavailable: parent fetch failed"));
            }
        };
        let saved:bool=sqlx::query_scalar("SELECT shadow_v2.history_store_parent($1,$2,$3,$4,$5,$6)")
            .bind(job.0).bind(job.1).bind(owner).bind(hex::decode(id)?).bind(raw).bind(source)
            .fetch_one(pool).await?;
        if !saved {return Ok(Collection::Complete);}
    }
    Ok(Collection::Complete)
}

fn should_collect_parent(known:bool,id:&str,seen:&mut std::collections::BTreeSet<String>)->bool {
    // Knowing one output does not establish a missing sibling. Only deduplicate
    // whole-parent fetch attempts after checking the referenced outpoint.
    !known && seen.insert(id.to_owned())
}

#[cfg(test)]
#[path = "history_parents_tests.rs"]
mod tests;
