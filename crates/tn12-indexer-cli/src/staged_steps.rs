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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tn12_indexer_crawl::{durable_inbox::ChainAnchor, preparation_spool::StepSpool};
    #[sqlx::test(migrations = false)]
    async fn staged_admission_is_all_or_nothing_and_cursor_can_resume(pool: sqlx::PgPool) {
        sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql("UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=10").execute(&pool).await.unwrap();
        let mut spool = StepSpool::new().unwrap();
        for i in 0..300 {
            spool
                .push(&json!({"kind":"apply","evidence":{"ordinal":i}}))
                .unwrap();
        }
        let source = ShadowPlan {
            target: ChainAnchor {
                network: "testnet-10".into(),
                block_hash: "11".repeat(32),
                blue_score: 20,
            },
            steps: json!([]),
            spooled: Some(spool),
        };
        for commit in [false, true] {
            let mut tx = pool.begin().await.unwrap();
            let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test')")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let id:i64=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,decode(repeat('00',32),'hex'),decode(repeat('11',32),'hex'),20,ARRAY['ingestor','projection'],'[]')").bind(epoch).fetch_one(&mut *tx).await.unwrap();
            append(&mut tx, epoch, id, &source).await.unwrap();
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1"
                )
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .unwrap(),
                300
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.steps")
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
            if commit {
                tx.commit().await.unwrap();
                let (count, cursor): (i64, i64) =
                    sqlx::query_as("SELECT step_count,cursor FROM shadow_v2.plans WHERE id=$1")
                        .bind(id)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!((count, cursor), (300, 0));
                sqlx::query("SELECT shadow_v2.finish_step($1,$2,0)")
                    .bind(epoch)
                    .bind(id)
                    .execute(&pool)
                    .await
                    .unwrap();
                let (score,cursor):(i64,i64)=sqlx::query_as("SELECT checkpoint_score,cursor FROM shadow_v2.control CROSS JOIN shadow_v2.plans WHERE id=$1").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!((score, cursor), (10, 1));
            } else {
                tx.rollback().await.unwrap();
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.plans")
                        .fetch_one(&pool)
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(
                    sqlx::query_scalar::<_, Option<i64>>(
                        "SELECT active_plan FROM shadow_v2.control"
                    )
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                    None
                );
            }
        }
    }
}
