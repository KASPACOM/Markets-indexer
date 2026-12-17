//! Append staged evidence inside the still-uncommitted plan admission transaction.
use anyhow::{ensure, Result};
use sqlx::{Postgres, Transaction};
use tn12_indexer_crawl::shadow_source::ShadowPlan;

pub async fn append(
    tx: &mut Transaction<'_, Postgres>,
    epoch: i64,
    plan: i64,
    source: &ShadowPlan,
) -> Result<()> {
    let Some(spool) = &source.spooled else {
        return Ok(());
    };
    sqlx::query("SELECT shadow_v2.fence($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(&mut **tx)
        .await?;
    let mut ordinal: i64 = sqlx::query_scalar(
        "SELECT step_count FROM shadow_v2.plans WHERE id=$1 AND cursor=0 AND status='applying'",
    )
    .bind(plan)
    .fetch_one(&mut **tx)
    .await?;
    let initial = ordinal;
    for page in spool.pages() {
        let page = page?;
        let count = page.as_array().unwrap().len() as i64;
        ensure!(
            page.as_array()
                .unwrap()
                .iter()
                .all(|s| s["kind"] == "apply"),
            "staged page must contain only apply steps"
        );
        sqlx::query("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) SELECT $1,$2+ord-1,item->>'kind',item->'evidence' FROM jsonb_array_elements($3::jsonb) WITH ORDINALITY AS s(item,ord)")
            .bind(plan).bind(ordinal).bind(&page).execute(&mut **tx).await?;
        let bytes: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
            .bind(&page)
            .fetch_one(&mut **tx)
            .await?;
        sqlx::query("UPDATE shadow_v2.plans SET step_count=step_count+$2,evidence_bytes=evidence_bytes+$3 WHERE id=$1")
            .bind(plan).bind(count).bind(bytes).execute(&mut **tx).await?;
        sqlx::query("UPDATE shadow_v2.control SET retained_bytes=retained_bytes+$1,heartbeat_at=clock_timestamp() WHERE singleton").bind(bytes).execute(&mut **tx).await?;
        ordinal += count;
    }
    ensure!(
        ordinal - initial == i64::try_from(spool.len())?,
        "incomplete staged admission"
    );
    Ok(())
}
