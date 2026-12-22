//! Exercise the exact production SQL, including generic prepared plans.
use serde_json::Value;
use sqlx::{PgConnection, PgPool};

const RAW: &str = include_str!("../src/persist/queries/pending_raw_dependency.sql");
const GENERAL: &str = include_str!("../src/persist/queries/pending_dependency.sql");
const FAMILY: &str = include_str!("../src/queries/pending_family.sql");
fn id(n: u8) -> Vec<u8> {
    vec![n; 32]
}
fn ids(ns: &[u8]) -> Vec<Vec<u8>> {
    ns.iter().map(|n| id(*n)).collect()
}

async fn raw(c: &mut PgConnection, own: u8, parents: &[u8], families: &[u8]) -> bool {
    sqlx::query_scalar(RAW)
        .bind(id(own))
        .bind(ids(parents))
        .bind(ids(families))
        .fetch_one(c)
        .await
        .unwrap()
}
async fn general(
    c: &mut PgConnection,
    own: u8,
    parents: &[u8],
    families: &[u8],
    before: Option<i64>,
) -> bool {
    sqlx::query_scalar(GENERAL)
        .bind(vec![id(own)])
        .bind(ids(parents))
        .bind(ids(families))
        .bind(before)
        .bind(vec![0_i32; parents.len()])
        .fetch_one(c)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn dependency_probes_preserve_status_reason_parent_family_and_sequence(pool: PgPool) {
    let mut c = pool.acquire().await.unwrap();
    sqlx::query("SET plan_cache_mode=force_generic_plan")
        .execute(&mut *c)
        .await
        .unwrap();
    assert!(!general(&mut c, 99, &[], &[], None).await);
    for (n, status, reason) in [
        (11, "pending", "identity_dependency:test"),
        (12, "pending", "unsupported:test"),
        (13, "resolved", "identity_dependency:test"),
        (14, "reverted", "identity_dependency:test"),
    ] {
        sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$2,1,$3,'{}',$4,$5)")
            .bind(id(n)).bind(id(90)).bind(vec![id(n+20)]).bind(reason).bind(status).execute(&mut *c).await.unwrap();
    }
    let seq: i64 =
        sqlx::query_scalar("SELECT sequence FROM indexer_deferred_decodes WHERE txid=$1")
            .bind(id(11))
            .fetch_one(&mut *c)
            .await
            .unwrap();
    for (own, parents, families, expected) in [
        (11, vec![], vec![], true),
        (99, vec![11], vec![], true),
        (99, vec![], vec![31], true),
        (99, vec![98], vec![97], false),
        (12, vec![], vec![], false),
        (13, vec![], vec![], false),
        (14, vec![], vec![], false),
        (99, vec![], vec![33, 34], false),
    ] {
        assert_eq!(raw(&mut c, own, &parents, &families).await, expected);
    }
    for (own, parents, families, before, expected) in [
        (11, vec![], vec![], None, true),
        (99, vec![11], vec![], None, true),
        (99, vec![], vec![31], None, true),
        (99, vec![98], vec![97], None, false),
        (12, vec![], vec![], None, true),
        (13, vec![], vec![], None, false),
        (14, vec![], vec![], None, false),
        (11, vec![], vec![], Some(seq), false),
        (11, vec![], vec![], Some(seq + 1), true),
        (99, vec![], vec![31], Some(seq), false),
    ] {
        assert_eq!(
            general(&mut c, own, &parents, &families, before).await,
            expected
        );
    }
    // Read-side completeness blocks every pending reason, while unrelated,
    // resolved and reverted families remain readable.
    for (family, blocked) in [(31, true), (32, true), (33, false), (34, false), (99, false)] {
        assert_eq!(
            tn12_indexer_db::deferred_decode::ensure_family_complete(&mut c, &id(family))
                .await.is_err(),
            blocked
        );
    }
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,1,1,ARRAY[]::bytea[],1,true,1)").bind(id(90)).execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms) VALUES($1,'test',0,$1,$2,0,$3,1)").bind(id(31)).bind(id(55)).bind(id(90)).execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,created_block,status) VALUES($1,0,$2,'test',1,$3,$3,'active')").bind(id(55)).bind(id(31)).bind(id(90)).execute(&mut *c).await.unwrap();
    assert!(
        general(&mut c, 99, &[55], &[], None).await,
        "input family must block even without an explicit family argument"
    );
    assert!(!general(&mut c, 99, &[55], &[], Some(seq)).await);
    sqlx::query("UPDATE indexer_deferred_decodes SET status='resolved' WHERE status='pending'")
        .execute(&mut *c)
        .await
        .unwrap();
    assert!(!general(&mut c, 11, &[55], &[31], None).await);
    assert!(!raw(&mut c, 11, &[11], &[31]).await);
    tn12_indexer_db::deferred_decode::ensure_family_complete(&mut c, &id(31)).await.unwrap();
}

fn assert_indexed_pending_access(value: &Value) {
    let rendered = value.to_string();
    assert!(
        rendered.contains("indexer_deferred_pending_families"),
        "family lookup must use its index: {value}"
    );
    assert!(
        rendered.contains("indexer_deferred_decodes_pkey"),
        "transaction lookup must use its index: {value}"
    );

    fn walk(v: &Value, accesses: &mut usize) {
        match v {
            Value::Object(o) => {
                if o.get("Relation Name").and_then(Value::as_str)
                    == Some("indexer_deferred_decodes")
                {
                    *accesses += 1;
                    assert_ne!(
                        o.get("Node Type").and_then(Value::as_str),
                        Some("Seq Scan"),
                        "unrelated dependency probe scans the entire backlog: {v}"
                    );
                }
                for child in o.values() {
                    walk(child, accesses);
                }
            }
            Value::Array(a) => {
                for child in a {
                    walk(child, accesses);
                }
            }
            _ => {}
        }
    }
    let mut accesses = 0;
    walk(value, &mut accesses);
    assert!(accesses > 0, "missing dependency lookup in plan");
}

#[sqlx::test(migrations = "./migrations")]
async fn generic_dependency_probes_use_indexes_with_eight_thousand_pending_rows(pool: PgPool) {
    let mut c = pool.acquire().await.unwrap();
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) SELECT decode(md5(n::text)||md5(n::text),'hex'),decode(repeat('aa',32),'hex'),n,ARRAY[decode(md5(('family'||n)::text)||md5(('family'||n)::text),'hex')],'{}','identity_dependency:test','pending' FROM generate_series(1,8000) n").execute(&mut *c).await.unwrap();
    sqlx::query("VACUUM (ANALYZE) indexer_deferred_decodes")
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("SET plan_cache_mode=force_generic_plan")
        .execute(&mut *c)
        .await
        .unwrap();
    assert!(!raw(&mut c, 0, &[1], &[2]).await);
    assert!(!general(&mut c, 0, &[1], &[2], None).await);
    // PREPARE/EXECUTE ensures EXPLAIN observes the generic plan used in service.
    sqlx::query(concat!(
        "PREPARE raw_probe(bytea,bytea[],bytea[]) AS ",
        include_str!("../src/persist/queries/pending_raw_dependency.sql")
    ))
    .execute(&mut *c)
    .await
    .unwrap();
    sqlx::query(concat!(
        "PREPARE general_probe(bytea[],bytea[],bytea[],bigint,int[]) AS ",
        include_str!("../src/persist/queries/pending_dependency.sql")
    ))
    .execute(&mut *c)
    .await
    .unwrap();
    for query in ["EXPLAIN (ANALYZE,FORMAT JSON) EXECUTE raw_probe(decode(repeat('00',32),'hex'),ARRAY[decode(repeat('01',32),'hex')],ARRAY[decode(repeat('02',32),'hex')])", "EXPLAIN (ANALYZE,FORMAT JSON) EXECUTE general_probe(ARRAY[decode(repeat('00',32),'hex')],ARRAY[decode(repeat('01',32),'hex')],ARRAY[decode(repeat('02',32),'hex')],NULL,ARRAY[0])"] {
        let plan:Value=sqlx::query_scalar(query).fetch_one(&mut *c).await.unwrap();
        assert_indexed_pending_access(&plan);
    }
    assert!(!sqlx::query_scalar::<_, bool>(FAMILY).bind(id(2)).fetch_one(&mut *c).await.unwrap());
    sqlx::query(concat!("PREPARE family_probe(bytea) AS ", include_str!("../src/queries/pending_family.sql")))
        .execute(&mut *c).await.unwrap();
    let plan: Value = sqlx::query_scalar("EXPLAIN (ANALYZE,FORMAT JSON) EXECUTE family_probe(decode(repeat('02',32),'hex'))")
        .fetch_one(&mut *c).await.unwrap();
    let rendered = plan.to_string();
    assert!(rendered.contains("indexer_deferred_pending_families"), "{plan}");
    assert!(!rendered.contains("Seq Scan"), "family readiness scanned unrelated backlog: {plan}");
}
