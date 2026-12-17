//! Admit all staged evidence atomically, with immutable plan metadata fixed first.
use anyhow::{ensure, Context, Result};
use sqlx::{Postgres, Transaction};
use tn12_indexer_crawl::shadow_source::ShadowPlan;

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
    Ok(plan)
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
        sqlx::raw_sql(include_str!(
            "../../tn12-indexer-db/shadow-migrations/017_paged_preparation.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=10").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(&pool).await.unwrap();
        let mut spool = StepSpool::new().unwrap();
        for i in 0..300 {
            spool
                .push(
                    &json!({"kind":"apply","evidence":{"ordinal":i,"payload":"a".repeat(250_000)}}),
                )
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
            let id = begin(&mut tx, epoch, &[0; 32], &source, None, false)
                .await
                .unwrap();
            let charge: i64 =
                sqlx::query_scalar("SELECT evidence_bytes FROM shadow_v2.plans WHERE id=$1")
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            assert!(charge > 64 * 1024 * 1024);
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
