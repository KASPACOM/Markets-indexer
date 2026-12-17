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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tn12_indexer_crawl::{durable_inbox::ChainAnchor, preparation_spool::StepSpool};
    #[sqlx::test(migrations = false)]
    async fn archive_page_comparison_rejects_large_mismatched_rows_in_database(pool: sqlx::PgPool) {
        sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
        let plan:i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES(decode(repeat('00',32),'hex'),decode(repeat('11',32),'hex'),1,ARRAY['ingestor'],2,2000000) RETURNING id").fetch_one(&pool).await.unwrap();
        sqlx::query("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) VALUES($1,0,'apply',jsonb_build_object('payload',repeat('x',1000000))),($1,1,'anchor','{}')").bind(plan).execute(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        assert!(!matches_page(&mut tx,plan,0,&json!([{"kind":"apply","evidence":{}},{"kind":"anchor","evidence":{}}])).await.unwrap());
        assert!(matches_page(&mut tx,plan,1,&json!([{"kind":"anchor","evidence":{}}])).await.unwrap());
        assert!(!matches_page(&mut tx,plan,1,&json!([{"kind":"anchor","evidence":{}},{"kind":"anchor","evidence":{}}])).await.unwrap());
        assert!(!matches_page(&mut tx,plan,1,&json!([{"kind":"apply","evidence":{}}])).await.unwrap());
    }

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
        // Model a long page write without making the suite sleep for a lease.
        sqlx::raw_sql("CREATE FUNCTION expire_admission_lease() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'; RETURN NEW; END $$; CREATE TRIGGER expire_admission_lease AFTER INSERT ON shadow_v2.steps FOR EACH STATEMENT EXECUTE FUNCTION expire_admission_lease();").execute(&pool).await.unwrap();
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
            steps: json!([{ "kind":"anchor", "evidence":{"hash":"11".repeat(32),"score":20,"time":2000,"daa":20,"parents":[]} }]),
            spooled: Some(spool),
        };
        sqlx::raw_sql("CREATE FUNCTION reject_later_page() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.ordinal>=128 THEN RAISE EXCEPTION 'injected later page failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_later_page BEFORE INSERT ON shadow_v2.steps FOR EACH ROW EXECUTE FUNCTION reject_later_page();").execute(&pool).await.unwrap();
        let mut failed=pool.begin().await.unwrap();
        let e:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('failed-page')").fetch_one(&mut *failed).await.unwrap();
        let error=begin(&mut failed,e,&[0;32],&source,None,false).await.unwrap_err();
        assert!(format!("{error:#}").contains("injected later page failure"));
        failed.rollback().await.unwrap();
        let clean:(i64,i64,Option<i64>,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM shadow_v2.plans),(SELECT count(*) FROM shadow_v2.steps),active_plan,retained_bytes FROM shadow_v2.control").fetch_one(&pool).await.unwrap();
        assert_eq!(clean,(0,0,None,0));
        sqlx::query("DROP TRIGGER reject_later_page ON shadow_v2.steps").execute(&pool).await.unwrap();
        for commit in [false, true] {
            let mut tx = pool.begin().await.unwrap();
            let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('test')")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let id = begin(&mut tx, epoch, &[0; 32], &source, None, false)
                .await
                .unwrap();
            let fresh:bool=sqlx::query_scalar("SELECT heartbeat_at>clock_timestamp()-interval '5 seconds' FROM shadow_v2.control").fetch_one(&mut *tx).await.unwrap();
            assert!(fresh,"admission must commit a fresh lease after its last page");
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
                301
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
                assert_eq!((count, cursor), (301, 0));
                let anchor:serde_json::Value=sqlx::query_scalar("SELECT jsonb_build_object('kind',kind,'evidence',evidence) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal=0").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(anchor,source.steps[0]);
                let matched:i64=sqlx::query_scalar("SELECT count(*) FROM shadow_v2.steps WHERE plan_id=$1 AND ordinal BETWEEN 1 AND 300 AND kind='apply' AND evidence=jsonb_build_object('ordinal',ordinal-1,'payload',repeat('a',250000))").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(matched,300);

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
    #[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
    async fn staged_real_writer_resumes_after_takeover_without_duplicate_effects(pool: sqlx::PgPool) {
        sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION).execute(&pool).await.unwrap();
        sqlx::raw_sql("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001'); UPDATE shadow_v2.control SET checkpoint_hash=decode(repeat('00',32),'hex'),checkpoint_score=10,history_start_hash=decode(repeat('00',32),'hex'),source_validated=true; SELECT shadow_v2.install_guards();").execute(&pool).await.unwrap();
        let mut spool=StepSpool::new().unwrap();
        for n in 1..=2 {
            spool.push(&json!({"kind":"apply","evidence":{
                "transaction_id":format!("{n:064x}"),"subnetwork_id":"00".repeat(20),"version":0,
                "payload":"","is_accepted":true,"block_time":2000,
                "accepting_block_hash":"11".repeat(32),"accepting_block_blue_score":20,"accepting_block_time":2000,
                "inputs":[{"previous_outpoint_hash":format!("{:064x}",n+10000),"previous_outpoint_index":"0","sig_op_count":"1","signature_script":format!("41{}","22".repeat(65))}],
                "outputs":[{"index":0,"amount":100,"script_public_key":format!("20{}ac","33".repeat(32))}]
            }})).unwrap();
        }
        let source=ShadowPlan{target:ChainAnchor{network:"testnet-10".into(),block_hash:"11".repeat(32),blue_score:20},steps:json!([{"kind":"anchor","evidence":{"hash":"11".repeat(32),"score":20,"time":2000,"daa":20,"parents":[]}}]),spooled:Some(spool)};
        let epoch:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('first')").fetch_one(&pool).await.unwrap();
        let mut tx=pool.begin().await.unwrap();
        let plan=begin(&mut tx,epoch,&[0;32],&source,None,false).await.unwrap();tx.commit().await.unwrap();
        let writer=tn12_indexer_db::PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
        writer.apply_shadow_step(epoch,plan,0).await.unwrap();
        writer.apply_shadow_step(epoch,plan,1).await.unwrap();
        sqlx::query("UPDATE shadow_v2.control SET heartbeat_at=clock_timestamp()-interval '1 hour'").execute(&pool).await.unwrap();
        let replacement:i64=sqlx::query_scalar("SELECT shadow_v2.acquire('replacement')").fetch_one(&pool).await.unwrap();
        assert!(replacement>epoch);
        assert!(format!("{:#}",writer.apply_shadow_step(epoch,plan,2).await.unwrap_err()).contains("stale owner"));
        assert!(!writer.apply_shadow_step(replacement,plan,1).await.unwrap());
        writer.apply_shadow_step(replacement,plan,2).await.unwrap();
        let actual:(i64,i64,i64,i64)=sqlx::query_as("SELECT cursor,(SELECT count(*) FROM shadow_v2.acceptance_events WHERE plan_id=$1),(SELECT count(*) FROM shadow_v2.journal WHERE plan_id=$1 AND phase='step'),(SELECT checkpoint_score FROM shadow_v2.control) FROM shadow_v2.plans WHERE id=$1").bind(plan).fetch_one(&pool).await.unwrap();
        assert_eq!(actual,(3,2,3,10));
    }

}
