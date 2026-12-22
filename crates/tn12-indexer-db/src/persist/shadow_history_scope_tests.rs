use super::*;
use tn12_indexer_core::RestTxInput;

pub(super) async fn fixture(pool: &PgPool) -> RestTransaction {
    let reveal = vec![0x51];
    let script = format!("aa20{}87", hex::encode(blake2b_256(&reveal)));
    sqlx::query("INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms) VALUES($1,1,1,'{}',1,true,1)")
        .bind(vec![1u8;32]).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms) VALUES($1,'fixture',0,$2,$3,0,$3,1)")
        .bind(vec![3u8;32]).bind(blake2b_256(&reveal).to_vec()).bind(vec![1u8;32]).execute(pool).await.unwrap();
    for vout in 0..3 {
        sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,created_block,status) VALUES($1,$2,$3,'fixture',10,$4,$1,'active')")
            .bind(vec![1u8;32]).bind(vout).bind(vec![3u8;32]).bind(hex::decode(&script).unwrap()).execute(pool).await.unwrap();
    }
    RestTransaction {
        transaction_id: hex::encode([2u8; 32]),
        version: 1,
        is_accepted: true,
        accepting_block_hash: Some(hex::encode([2u8; 32])),
        accepting_block_blue_score: Some(2),
        accepting_block_time: Some(2),
        inputs: (0..3)
            .map(|v| RestTxInput {
                previous_outpoint_hash: hex::encode([1u8; 32]),
                previous_outpoint_index: v.to_string(),
                signature_script: "0151".into(),
                previous_outpoint_amount: Some(10),
                previous_outpoint_script: Some(script.clone()),
                ..Default::default()
            })
            .collect(),
        outputs: vec![RestTxOutput {
            index: 0,
            amount: 30,
            script_public_key: script,
            covenant_id: Some(hex::encode([3u8; 32])),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn indexed_three_input_transfer_ignores_only_family_overlap(pool: PgPool) {
    let body = fixture(&pool).await;
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,status,reason,raw_transaction,covenant_ids) VALUES($1,$2,1,'pending','identity_dependency:missing','{}',ARRAY[$3])")
        .bind(vec![9u8;32]).bind(vec![1u8;32]).bind(vec![3u8;32]).execute(&pool).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let scope = shadow_history_scope::qualify(&mut conn, &body)
        .await
        .unwrap()
        .unwrap();
    assert!(deferred_decode::pending_dependency(
        &mut conn,
        std::slice::from_ref(&body),
        &[vec![3u8; 32]],
        Some(i64::MAX)
    )
    .await
    .unwrap());
    assert!(!scope
        .pending_dependency(&mut conn, &body, i64::MAX)
        .await
        .unwrap());
    sqlx::query("UPDATE indexer_deferred_decodes SET txid=$1")
        .bind(vec![1u8; 32])
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(
        scope
            .pending_dependency(&mut conn, &body, i64::MAX)
            .await
            .unwrap(),
        "exact parent stays blocking"
    );
    sqlx::query("UPDATE indexer_deferred_decodes SET txid=$1")
        .bind(vec![2u8; 32])
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(
        scope
            .pending_dependency(&mut conn, &body, i64::MAX)
            .await
            .unwrap(),
        "same tx stays blocking"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'"
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM covenant_utxos")
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        3
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn scoped_history_rejects_incomplete_or_conflicting_input_proofs(pool: PgPool) {
    let original = fixture(&pool).await;
    for case in 0..8 {
        let mut body = original.clone();
        match case {
            0 => body.inputs[0].previous_outpoint_index = "9".into(),
            1 => body.inputs[1] = body.inputs[0].clone(),
            2 => body.inputs[0].signature_script = "0152".into(),
            3 => body.inputs[0].previous_outpoint_amount = Some(99),
            4 => body.inputs[0].previous_outpoint_script = Some("00".into()),
            5 => body.outputs[0].covenant_id = Some(hex::encode([4u8; 32])),
            6 => body.outputs[0].covenant_id = None,
            _ => body.version = 0,
        }
        assert!(
            shadow_history_scope::qualify(&mut pool.acquire().await.unwrap(), &body)
                .await
                .unwrap()
                .is_none(),
            "unsafe case {case}"
        );
    }
    for sql in [
        "UPDATE blocks SET is_chain_block=false",
        "UPDATE covenant_utxos SET status='spent' WHERE vout=0",
        "UPDATE covenant_utxos SET status='spent',spent_by_txid=decode(repeat('09',32),'hex'),spent_block=created_block WHERE vout=0",
        "UPDATE covenant_utxos SET amount_sompi=-1 WHERE vout=0",
        "DELETE FROM covenant_utxos WHERE vout=0",
    ] {
        let mut tx=pool.begin().await.unwrap();sqlx::query(sql).execute(&mut *tx).await.unwrap();
        assert!(shadow_history_scope::qualify(&mut tx,&original).await.unwrap().is_none(),"unsafe state {sql}");tx.rollback().await.unwrap();
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn history_scope_cannot_be_reused_for_another_body(pool: PgPool) {
    let mut body = fixture(&pool).await;
    let mut conn = pool.acquire().await.unwrap();
    let scope = shadow_history_scope::qualify(&mut conn, &body)
        .await
        .unwrap()
        .unwrap();
    body.inputs[0].previous_outpoint_index = "10".into();
    assert!(scope
        .pending_dependency(&mut conn, &body, 99)
        .await
        .is_err());
}

async fn prepare_scoped_fixture(pool: &PgPool) -> (PgPersister, i64) {
    prepare_scoped_fixture_with_change(pool, false).await
}
async fn prepare_scoped_fixture_with_change(pool: &PgPool, change: bool) -> (PgPersister, i64) {
    let mut body = fixture(pool).await;
    if change { add_plain_change(&mut body); }
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,status,reason,raw_transaction,covenant_ids) VALUES($1,$2,1,'pending','identity_dependency:missing','{}',ARRAY[$3])")
        .bind(vec![9u8;32]).bind(vec![1u8;32]).bind(vec![3u8;32]).execute(pool).await.unwrap();
    sqlx::raw_sql(crate::shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,history_start_hash=$1,source_validated=true").bind(vec![0u8;32]).execute(pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('scope-fixture')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan:i64=sqlx::query_scalar("SELECT shadow_v2.begin_plan($1,checkpoint_hash,$2,20,ARRAY['ingestor','projection'],$3) FROM shadow_v2.control")
        .bind(epoch).bind(vec![20u8;32]).bind(serde_json::json!([{"kind":"apply","evidence":body}])).fetch_one(pool).await.unwrap();
    let writer = PgPersister::new(pool.clone());
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status FROM indexer_deferred_decodes WHERE txid=$1"
        )
        .bind(vec![2u8; 32])
        .fetch_one(pool)
        .await
        .unwrap(),
        "pending",
        "live routing must still defer this family"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM covenant_utxos WHERE txid=$1")
            .bind(vec![2u8; 32])
            .fetch_one(pool)
            .await
            .unwrap(),
        0,
        "live path must not use history scope"
    );

    for c in ["ingestor", "projection"] {
        sqlx::query("SELECT shadow_v2.consumer_done($1,$2,$3)")
            .bind(epoch)
            .bind(plan)
            .bind(c)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT shadow_v2.publish($1,$2,(SELECT revision FROM shadow_v2.control))")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.release($1,$2)")
        .bind(epoch)
        .bind(plan)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')").execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET seed_manifest='{\"decoder_revision\":\"fixture\"}'")
        .execute(pool)
        .await
        .unwrap();
    for sql in [
        include_str!("../../shadow-migrations/003_worker_split.sql"),
        include_str!("../../shadow-migrations/008_split_direct.sql"),
        include_str!("../../shadow-migrations/012_independent_history.sql"),
        include_str!("../../shadow-migrations/021_history_scoped_probe.sql"),
    ] {
        sqlx::raw_sql(sql).execute(pool).await.unwrap();
    }
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=2000,direct_sync_verified=true,direct_verified_epoch=0,direct_verified_at=clock_timestamp(),source_checked_at=clock_timestamp()").execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.history_control SET mode='apply',decoder_revision=$1")
        .bind(crate::shadow::repair_decoder_revision())
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.history_discover($1,16)")
        .bind(crate::shadow::repair_decoder_revision())
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.history_jobs SET next_attempt_at=clock_timestamp()+interval '1 day' WHERE txid<>$1").bind(vec![2u8;32]).execute(pool).await.unwrap();
    let (job, lease, seq): (i64, i64, i64) = sqlx::query_as(
        "SELECT id,lease_epoch,obligation_sequence FROM shadow_v2.history_claim('scope-fixture',2)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        writer
            .preview_shadow_identity_repair(&body.transaction_id)
            .await
            .unwrap()
            .is_none(),
        "ordinary repair keeps family ordering"
    );
    let (evidence, affected, epoch) = writer
        .prepare_history_job(seq, crate::shadow::repair_decoder_revision())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evidence["evidence"]["historyInputScope"], 1);
    sqlx::query("SELECT shadow_v2.history_prepared($1,$2,'scope-fixture',$3,$4,$5)")
        .bind(job)
        .bind(lease)
        .bind(evidence)
        .bind(affected)
        .bind(epoch)
        .execute(pool)
        .await
        .unwrap();
    (writer, job)
}

#[sqlx::test(migrations = "./migrations")]
async fn scoped_transfer_commits_once_while_missing_sibling_stays_unverified(pool: PgPool) {
    scoped_commit_case(pool, false).await;
}
#[sqlx::test(migrations = "./migrations")]
async fn scoped_transfer_with_plain_change_preserves_missing_obligations(pool: PgPool) {
    scoped_commit_case(pool, true).await;
}
async fn scoped_commit_case(pool: PgPool, change: bool) {
    let (writer, job) = prepare_scoped_fixture_with_change(&pool, change).await;
    let mut tx = pool.begin().await.unwrap();
    let (epoch, plan) = writer
        .apply_history_job_in(&mut tx, job, "scope-apply")
        .await
        .unwrap()
        .unwrap();
    writer
        .finish_history_job_in(&mut tx, job, epoch, plan)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.history_receipts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status FROM indexer_deferred_decodes WHERE txid=$1"
        )
        .bind(vec![9u8; 32])
        .fetch_one(&pool)
        .await
        .unwrap(),
        "pending"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM covenant_utxos WHERE txid=$1")
            .bind(vec![9u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM covenant_utxos WHERE txid=$1 AND status='spent'"
        )
        .bind(vec![1u8; 32])
        .fetch_one(&pool)
        .await
        .unwrap(),
        3
    );
    let mut tx = pool.begin().await.unwrap();
    assert!(writer
        .apply_history_job_in(&mut tx, job, "scope-apply")
        .await
        .unwrap()
        .is_none());
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn scoped_preparation_is_rechecked_before_any_canonical_write(pool: PgPool) {
    let (writer, job) = prepare_scoped_fixture(&pool).await;
    sqlx::query("UPDATE shadow_v2.history_jobs SET affected=jsonb_set(affected,'{outpoints,0,row,amount_sompi}','999') WHERE id=$1").bind(job).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let error = writer
        .apply_history_job_in(&mut tx, job, "scope-changed")
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("affected state"));
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM shadow_v2.history_receipts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM covenant_utxos WHERE status='active'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        3
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn one_invalid_input_family_disqualifies_the_whole_scoped_transfer(pool: PgPool) {
    let body = fixture(&pool).await;
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms) SELECT $1,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms FROM covenants LIMIT 1").bind(vec![4u8;32]).execute(&pool).await.unwrap();
    sqlx::query("UPDATE covenant_utxos SET covenant_id=$1 WHERE vout=2")
        .bind(vec![4u8; 32])
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        shadow_history_scope::qualify(&mut pool.acquire().await.unwrap(), &body)
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("UPDATE covenant_utxos SET status='spent' WHERE vout=2")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        shadow_history_scope::qualify(&mut pool.acquire().await.unwrap(), &body)
            .await
            .unwrap()
            .is_none()
    );
}

fn add_plain_change(body: &mut RestTransaction) {
    body.outputs[0].amount -= 1;
    body.outputs.push(RestTxOutput {
        index: 1,
        amount: 1,
        script_public_key: format!("20{}ac", "71".repeat(32)),
        ..Default::default()
    });
}

#[sqlx::test(migrations = "./migrations")]
async fn scoped_change_accepts_only_unbound_standard_p2pk(pool: PgPool) {
    let mut body = fixture(&pool).await;
    add_plain_change(&mut body);
    let mut conn = pool.acquire().await.unwrap();
    assert!(shadow_history_scope::qualify(&mut conn, &body).await.unwrap().is_some());
    for case in 0..4 {
        let mut bad = body.clone();
        match case {
            0 => bad.outputs[1].covenant_id = Some(hex::encode([3u8;32])),
            1 => bad.outputs[1].script_public_key = "51".into(),
            2 => bad.outputs[1].script_public_key = format!("aa20{}87", "71".repeat(32)),
            _ => bad.outputs[1].index = 0,
        }
        assert!(shadow_history_scope::qualify(&mut conn, &bad).await.unwrap().is_none(), "unsafe change {case}");
    }
}
