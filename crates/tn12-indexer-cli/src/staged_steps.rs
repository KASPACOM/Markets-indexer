//! Admit all staged evidence atomically, with immutable plan metadata fixed first.
use anyhow::{ensure, Context, Result};
use sqlx::{Postgres, Transaction};
use tn12_indexer_crawl::shadow_source::ShadowPlan;

/// Compare inside PostgreSQL so a mismatched stored row cannot expand the
/// client-side page from small archive evidence into many large database rows.
pub async fn matches_page(
    tx: &mut Transaction<'_, Postgres>, plan: i64, ordinal: i64,
    page: &serde_json::Value,
) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM jsonb_array_elements($3::jsonb) WITH ORDINALITY p(value,n) FULL JOIN (SELECT ordinal,kind,evidence FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal >= $2 AND ordinal < $2 + jsonb_array_length($3::jsonb)) s ON s.ordinal=$2+p.n-1 WHERE s.kind IS DISTINCT FROM p.value->>'kind' OR s.evidence IS DISTINCT FROM p.value->'evidence')")
        .bind(plan).bind(ordinal).bind(page).fetch_one(&mut **tx).await?)
}

pub async fn renew_lease(tx: &mut Transaction<'_, Postgres>, epoch:i64, plan:i64) -> Result<()> {
    let updated=sqlx::query("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp() WHERE epoch=$1 AND active_plan=$2 AND owner_id IS NOT NULL")
        .bind(epoch).bind(plan).execute(&mut **tx).await?.rows_affected();
    ensure!(updated==1,"admission ownership changed");
    Ok(())
}

pub async fn begin(
    tx: &mut Transaction<'_, Postgres>,
    epoch: i64,
    base: &[u8],
    source: &ShadowPlan,
    source_epoch: Option<i64>,
    split: bool,
) -> Result<i64> {
    let target = hex::decode(&source.target.block_hash)?;
    let score = i64::try_from(source.target.blue_score)?;
    let Some(spool) = &source.spooled else {
        return if split {
            Ok(
                sqlx::query_scalar("SELECT shadow_v2.begin_canonical($1,$2,$3,$4,$5,$6)")
                    .bind(epoch)
                    .bind(base)
                    .bind(target)
                    .bind(score)
                    .bind(&source.steps)
                    .bind(source_epoch)
                    .fetch_one(&mut **tx)
                    .await?,
            )
        } else {
            Ok(sqlx::query_scalar(
                "SELECT shadow_v2.begin_plan($1,$2,$3,$4,ARRAY['ingestor','projection'],$5)",
            )
            .bind(epoch)
            .bind(base)
            .bind(target)
            .bind(score)
            .bind(&source.steps)
            .fetch_one(&mut **tx)
            .await?)
        };
    };
    // Measure PostgreSQL's encoding, including whitespace, before fixing the
    // immutable plan identity. Pages are private and read-only during admission.
    let mut bytes: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
        .bind(&source.steps)
        .fetch_one(&mut **tx)
        .await?;
    for page in spool.pages() {
        let n: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
            .bind(page?)
            .fetch_one(&mut **tx)
            .await?;
        bytes = bytes
            .checked_add(n)
            .context("paged evidence size overflow")?;
    }
    let count = i64::try_from(source.step_count())?;
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_paged($1,$2,$3,$4,$5,$6,$7,$8,$9)")
        .bind(epoch)
        .bind(base)
        .bind(target)
        .bind(score)
        .bind(&source.steps)
        .bind(count)
        .bind(bytes)
        .bind(source_epoch)
        .bind(split)
        .fetch_one(&mut **tx)
        .await?;
    let mut ordinal = i64::try_from(source.steps.as_array().context("missing prefix")?.len())?;
    for page in spool.pages() {
        let page = page?;
        let rows = page.as_array().context("missing staged rows")?;
        ensure!(
            rows.iter().all(|s| s["kind"] == "apply"
                || (!split
                    && matches!(
                        s["kind"].as_str(),
                        Some("remove" | "anchor" | "funding_repair")
                    ))),
            "invalid staged step kind"
        );
        sqlx::query("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) SELECT $1,$2+ord-1,item->>'kind',item->'evidence' FROM jsonb_array_elements($3::jsonb) WITH ORDINALITY AS s(item,ord)")
            .bind(plan).bind(ordinal).bind(&page).execute(&mut **tx).await?;
        ordinal += i64::try_from(rows.len())?;
    }
    ensure!(ordinal == count, "incomplete staged admission");
    let inserted: i64 = sqlx::query_scalar("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1")
        .bind(plan)
        .fetch_one(&mut **tx)
        .await?;
    ensure!(inserted == count, "incomplete durable staged admission");
    renew_lease(tx,epoch,plan).await?;
    Ok(plan)
}
