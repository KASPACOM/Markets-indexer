//! Synthetic current-state imports exercise the real fence and persistence path.
//! The fixtures prove script/state handling, not live-chain or complete coverage.
use kaspa_addresses::{Address, Prefix, Version};
use serde_json::{json, Value};
use sqlx::PgPool;
use tn12_indexer_core::{
    blake2b_256, RestCovenantBinding, RestTransaction, RestTxInput, RestTxOutput,
};
use tn12_indexer_db::{persist::current_import::CurrentOutput, repo, shadow, PgPersister};
use tn12_indexer_decoder::kcc20_standard;

fn anchor() -> Value {
    json!({"hash":"a1".repeat(32),"score":10,"time":10_000,"daa":1000,"parents":["a0".repeat(32)]})
}

fn output_for_script(script: Vec<u8>, family: u8, txid: u8) -> CurrentOutput {
    let hash = blake2b_256(&script);
    CurrentOutput {
        txid: hex::encode([txid; 32]),
        vout: 0,
        covenant_id: hex::encode([family; 32]),
        address: Address::new(Prefix::Testnet, Version::ScriptHash, &hash).to_string(),
        amount: 100_000_000,
        script_public_key: format!("aa20{}87", hex::encode(hash)),
        block_daa_score: 999,
        redeem_script_hex: hex::encode(script),
        extension: None,
    }
}

fn root() -> CurrentOutput {
    let artifact: Value = serde_json::from_str(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-fee-ticket/KCC20FeeTicket.placeholder.json"
    ))
    .unwrap();
    let mut script: Vec<u8> = serde_json::from_value(artifact["bytecode"].clone()).unwrap();
    // Pinned FeeTicket state positions: owner, scheme, mode, utility, denomination.
    script[2..34].copy_from_slice(&[0x11; 32]);
    script[35] = 0;
    script[37..45].copy_from_slice(&1i64.to_le_bytes());
    script[46..78].copy_from_slice(&[0x22; 32]);
    script[79..87].copy_from_slice(&2000i64.to_le_bytes());
    output_for_script(script, 0x31, 0x41)
}

fn holder() -> CurrentOutput {
    let artifact: Value = serde_json::from_str(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-holder-v1/KCC20OrderbookFeeHolderV1.placeholder.json"
    )).unwrap();
    let script: Vec<u8> = serde_json::from_value(artifact["bytecode"].clone()).unwrap();
    // The bundled holder has owner 07..07, amount 2, mode 0, ownerScheme 0.
    output_for_script(script, 0x32, 0x42)
}

async fn initialize(pool: &PgPool) {
    sqlx::raw_sql(shadow::MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10','00000000-0000-0000-0000-000000000001')")
        .execute(pool).await.unwrap();
    sqlx::query("INSERT INTO blocks(hash,blue_score,timestamp_ms,daa_score,parent_hashes,is_chain_block,indexed_at_ms) VALUES($1,10,10000,1000,$2,true,10000)")
        .bind(vec![0xa1u8;32]).bind(vec![vec![0xa0u8;32]]).execute(pool).await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_hash=$1,checkpoint_score=10,history_start_hash=$1,history_start_score=10,history_start_ms=10000,source_validated=true,seed_manifest=$2")
        .bind(vec![0xa1u8;32]).bind(json!({"format":"tn10-fresh-dev/1","history_complete":false,"data_scope":"fresh-dev-observed"})).execute(pool).await.unwrap();
}

async fn begin(
    pool: &PgPool,
    outputs: Vec<CurrentOutput>,
    floor: Value,
) -> (PgPersister, i64, i64) {
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('current-import-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$2,10,ARRAY['ingestor','projection'],$3)",
    )
    .bind(epoch)
    .bind(vec![0xa1u8; 32])
    .bind(json!([{"kind":"current","evidence":{"anchor":floor,"outputs":outputs}}]))
    .fetch_one(pool)
    .await
    .unwrap();
    (
        PgPersister::new(pool.clone()).with_bounded_writer_lock_wait(),
        epoch,
        plan,
    )
}

async fn snapshot(pool: &PgPool) -> Value {
    sqlx::query_scalar(r#"SELECT jsonb_build_object(
        'blocks',(SELECT jsonb_agg(to_jsonb(t) ORDER BY hash) FROM blocks t),
        'covenants',(SELECT jsonb_agg(to_jsonb(t) ORDER BY covenant_id) FROM covenants t),
        'utxos',(SELECT jsonb_agg(to_jsonb(t) ORDER BY txid,vout) FROM covenant_utxos t),
        'holders',(SELECT jsonb_agg(to_jsonb(t) ORDER BY covenant_id,owner_identifier) FROM kcc20_holders t),
        'actions',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM covenant_actions t),
        'pending',(SELECT jsonb_agg(to_jsonb(t) ORDER BY sequence) FROM indexer_deferred_decodes t),
        'control',(SELECT to_jsonb(t) FROM shadow_v2.control t),
        'plans',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM shadow_v2.plans t),
        'undo',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM shadow_v2.undo t),
        'journal',(SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM shadow_v2.journal t),
        'acceptances',(SELECT jsonb_agg(to_jsonb(t) ORDER BY plan_id,cursor) FROM shadow_v2.acceptance_events t))"#)
        .fetch_one(pool).await.unwrap()
}

async fn rejected_without_effects(
    pool: &PgPool,
    outputs: Vec<CurrentOutput>,
    floor: Value,
    expected: &str,
) {
    let (writer, epoch, plan) = begin(pool, outputs, floor).await;
    let before = snapshot(pool).await;
    let error = writer.apply_shadow_step(epoch, plan, 0).await.unwrap_err();
    assert!(
        format!("{error:#}").contains(expected),
        "unexpected rejection: {error:#}"
    );
    assert_eq!(
        snapshot(pool).await,
        before,
        "failed import changed state or durable progress"
    );
    let cursor: i64 = sqlx::query_scalar("SELECT cursor FROM shadow_v2.plans WHERE id=$1")
        .bind(plan)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(cursor, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_is_atomic_idempotent_and_does_not_invent_history(pool: PgPool) {
    initialize(&pool).await;
    let (writer, epoch, plan) = begin(&pool, vec![root(), holder()], anchor()).await;
    let before = snapshot(&pool).await;
    assert!(writer.apply_shadow_step(epoch + 1, plan, 0).await.is_err());
    assert_eq!(snapshot(&pool).await, before);
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let progress: (i64, i64) = sqlx::query_as("SELECT p.cursor,c.revision FROM shadow_v2.plans p CROSS JOIN shadow_v2.control c WHERE p.id=$1")
        .bind(plan).fetch_one(&pool).await.unwrap();
    assert_eq!(progress.0, 1);
    assert!(
        progress.1 > 1,
        "row guards and the cursor must advance revision"
    );
    let journal_revision: i64 = sqlx::query_scalar(
        "SELECT revision FROM shadow_v2.journal WHERE plan_id=$1 AND cursor=1 AND phase='step'",
    )
    .bind(plan)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(journal_revision, progress.1);
    let undo: Vec<String> = sqlx::query_scalar("SELECT DISTINCT table_name FROM shadow_v2.undo WHERE plan_id=$1 AND cursor=0 ORDER BY table_name")
        .bind(plan).fetch_all(&pool).await.unwrap();
    for table in ["covenants", "covenant_utxos", "kcc20_holders"] {
        assert!(
            undo.iter().any(|name| name == table),
            "missing preimage for {table}"
        );
    }
    let after = snapshot(&pool).await;
    assert!(!writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert_eq!(snapshot(&pool).await, after);
    assert_eq!(after["control"]["seed_manifest"]["history_complete"], false);
    assert_eq!(
        after["control"]["seed_manifest"]["data_scope"],
        "fresh-dev-observed"
    );
    assert_eq!(after["control"]["ready"], false);
    assert!(after["acceptances"].is_null());
    assert!(after["actions"].is_null());
    let historical: i64 =
        sqlx::query_scalar("SELECT count(*) FROM historical_acceptance_map_entries")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(historical, 0);
    for output in [root(), holder()] {
        let summary = repo::covenant_by_script_hash(&pool, &output.covenant_id)
            .await
            .unwrap()
            .unwrap();
        let public = serde_json::to_value(summary).unwrap();
        assert!(public["genesisTxidHex"].is_null());
        assert!(public["createdAtMs"].is_null());
        assert_eq!(public["claimSource"], "verified-current-utxo");
        assert_eq!(
            public["constructor"]["currentStateBootstrap"]["historyComplete"],
            false
        );
        assert_eq!(
            public["constructor"]["currentStateBootstrap"]["genesisKnown"],
            false
        );
        assert_eq!(public["activeUtxos"], 1);
    }
    let balances = repo::kcc20_holders(&pool, &holder().covenant_id, 10, 0)
        .await
        .unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].owner_identifier, "07".repeat(32));
    assert_eq!(balances[0].amount, "2");
    assert_eq!(balances[0].utxo_count, 1);
    assert!(!balances[0].is_minter);
    assert!(repo::kcc20_holders(&pool, &root().covenant_id, 10, 0)
        .await
        .unwrap()
        .is_empty());
    let utxos =
        repo::covenant_active_utxos(&pool, &root().covenant_id, 10, 0, None, None, None, false)
            .await
            .unwrap();
    assert_eq!(utxos.len(), 1);
    assert_eq!(utxos[0].state.as_ref().unwrap()["modeName"], "root");
    assert_eq!(utxos[0].state.as_ref().unwrap()["denomination"], "2000");
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_wrong_script_opening(pool: PgPool) {
    initialize(&pool).await;
    let mut output = root();
    output.redeem_script_hex.push_str("00");
    rejected_without_effects(&pool, vec![output], anchor(), "opening mismatch").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_unknown_script_with_valid_opening(pool: PgPool) {
    initialize(&pool).await;
    rejected_without_effects(
        &pool,
        vec![output_for_script(vec![0x51], 0x31, 0x41)],
        anchor(),
        "unknown current contract",
    )
    .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_output_at_or_after_seed_floor(pool: PgPool) {
    initialize(&pool).await;
    let mut output = root();
    output.block_daa_score = 1000;
    rejected_without_effects(&pool, vec![output], anchor(), "does not predate seed floor").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_a_different_seed_floor(pool: PgPool) {
    initialize(&pool).await;
    let mut floor = anchor();
    floor["score"] = json!(11);
    rejected_without_effects(&pool, vec![root()], floor, "exact fresh DEV seed floor").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_non_fresh_scope(pool: PgPool) {
    initialize(&pool).await;
    sqlx::query(r#"UPDATE shadow_v2.control SET seed_manifest='{"format":"verified-full-snapshot"}'::jsonb"#)
        .execute(&pool).await.unwrap();
    rejected_without_effects(&pool, vec![root()], anchor(), "exact fresh DEV seed floor").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_existing_family(pool: PgPool) {
    initialize(&pool).await;
    let output = root();
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,genesis_txid,genesis_vout,genesis_block,created_at_ms) VALUES($1,$2,0,$3,$4,0,$5,10000)")
        .bind(hex::decode(&output.covenant_id).unwrap()).bind(&output.address)
        .bind(vec![0x81u8;32]).bind(vec![0x82u8;32]).bind(vec![0xa1u8;32]).execute(&pool).await.unwrap();
    rejected_without_effects(&pool, vec![output], anchor(), "known or pending families").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_pending_family(pool: PgPool) {
    initialize(&pool).await;
    let output = root();
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$2,10,$3,'{}','missing parent','pending')")
        .bind(vec![0x91u8;32]).bind(vec![0xa1u8;32]).bind(vec![hex::decode(&output.covenant_id).unwrap()]).execute(&pool).await.unwrap();
    rejected_without_effects(&pool, vec![output], anchor(), "known or pending families").await;
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rolls_back_effects_undo_and_cursor_on_late_write_error(pool: PgPool) {
    initialize(&pool).await;
    // Fail after the family row and its undo have been written in this transaction.
    sqlx::raw_sql("CREATE FUNCTION reject_current_fixture() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected current UTXO failure'; END $$; CREATE TRIGGER reject_current_fixture BEFORE INSERT ON covenant_utxos FOR EACH ROW EXECUTE FUNCTION reject_current_fixture();")
        .execute(&pool).await.unwrap();
    rejected_without_effects(
        &pool,
        vec![root()],
        anchor(),
        "injected current UTXO failure",
    )
    .await;
}

fn native_holder() -> (CurrentOutput, Value) {
    let mut extension = json!({
        "kind":1,"creator":"11".repeat(32),"ticker":"TEST","name":"Synthetic Token",
        "displayScale":"1","maxSupply":"100","mintLaneCount":1,"mintPolicy":0,
        "mintPriceSompi":"0","treasury":"22".repeat(32),"protocolFeeRecipient":"33".repeat(32),
        "protocolFeeBps":"200","remainingSupply":"0","publicMintActive":false
    });
    let mut args = extension
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| json!({"name":name,"value":value}))
        .collect::<Vec<_>>();
    args.push(json!({"name":"premintSupply","value":"100"}));
    let states =
        kcc20_standard::deploy_output_states_from_claimed_args(&json!({"args":args})).unwrap();
    assert_eq!(states.len(), 1);
    let state = states[0].state.clone();
    extension["holderExtensionCommitment"] = state["extensionCommitment"].clone();
    let mut output = output_for_script(
        kcc20_standard::script_for_state_value(&state).unwrap(),
        0x35,
        0x45,
    );
    output.extension = Some(extension);
    (output, state)
}

fn push_data(script: &mut Vec<u8>, bytes: &[u8]) {
    match bytes.len() {
        0..=75 => script.push(bytes.len() as u8),
        76..=255 => script.extend([0x4c, bytes.len() as u8]),
        256..=65535 => {
            script.push(0x4d);
            script.extend((bytes.len() as u16).to_le_bytes());
        }
        _ => panic!("synthetic push exceeds bound"),
    }
    script.extend(bytes);
}

#[sqlx::test(migrations = "./migrations")]
async fn imported_native_holder_can_transfer_and_reorg_without_fabricated_genesis(pool: PgPool) {
    initialize(&pool).await;
    let (imported, state) = native_holder();
    let reveal = hex::decode(&imported.redeem_script_hex).unwrap();
    let mut next = state.clone();
    next["owner"] = json!("44".repeat(32));
    let successor = output_for_script(
        kcc20_standard::script_for_state_value(&next).unwrap(),
        0x35,
        0x46,
    );
    // Same reviewed native transfer-array layout as the ordinary persistence tests.
    let mut signature = Vec::new();
    push_data(&mut signature, &100i64.to_le_bytes());
    push_data(&mut signature, &[0x44; 32]);
    push_data(&mut signature, &[0]);
    push_data(&mut signature, &[0]);
    push_data(&mut signature, &[0; 32]);
    push_data(
        &mut signature,
        &hex::decode(state["extensionCommitment"].as_str().unwrap()).unwrap(),
    );
    push_data(&mut signature, &kcc20_standard::TRANSFER_TAG);
    push_data(&mut signature, &reveal);
    let transfer = RestTransaction {
        transaction_id: successor.txid.clone(),
        version: 1,
        is_accepted: true,
        block_hash: vec!["b1".repeat(32)],
        block_time: 11_000,
        accepting_block_hash: Some("b1".repeat(32)),
        accepting_block_blue_score: Some(11),
        accepting_block_time: Some(11_000),
        inputs: vec![RestTxInput {
            previous_outpoint_hash: imported.txid.clone(),
            previous_outpoint_index: "0".into(),
            previous_outpoint_address: Some(imported.address.clone()),
            previous_outpoint_amount: Some(imported.amount),
            previous_outpoint_script: Some(imported.script_public_key.clone()),
            signature_script: hex::encode(signature),
            ..Default::default()
        }],
        outputs: vec![RestTxOutput {
            index: 0,
            amount: imported.amount,
            script_public_key: successor.script_public_key.clone(),
            script_public_key_address: Some(successor.address.clone()),
            covenant_id: Some(imported.covenant_id.clone()),
            covenant: Some(RestCovenantBinding {
                covenant_id: Some(imported.covenant_id.clone()),
                authorizing_input: Some(0),
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('current-transfer-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps = json!([
        {"kind":"current","evidence":{"anchor":anchor(),"outputs":[imported.clone()]}},
        {"kind":"anchor","evidence":{"hash":"b1".repeat(32),"score":11,"time":11000,"daa":1001,"parents":["a1".repeat(32)]}},
        {"kind":"apply","evidence":transfer},
        {"kind":"remove","evidence":{"hash":"b1".repeat(32)}}
    ]);
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$2,10,ARRAY['ingestor','projection'],$3)",
    )
    .bind(epoch)
    .bind(vec![0xa1u8; 32])
    .bind(steps)
    .fetch_one(&pool)
    .await
    .unwrap();
    let writer = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let original =
        repo::covenant_active_utxos(&pool, &imported.covenant_id, 10, 0, None, None, None, false)
            .await
            .unwrap();
    assert_eq!(original.len(), 1);
    assert!(writer.apply_shadow_step(epoch, plan, 1).await.unwrap());
    assert!(writer.apply_shadow_step(epoch, plan, 2).await.unwrap());
    let transferred = repo::kcc20_holders(&pool, &imported.covenant_id, 10, 0)
        .await
        .unwrap();
    assert_eq!(transferred.len(), 1);
    assert_eq!(transferred[0].owner_identifier, "44".repeat(32));
    assert_eq!(transferred[0].amount, "100");
    let active =
        repo::covenant_active_utxos(&pool, &imported.covenant_id, 10, 0, None, None, None, false)
            .await
            .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].txid_hex, successor.txid);
    let deploys: i64 =
        sqlx::query_scalar("SELECT count(*) FROM covenant_actions WHERE action='deploy'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(deploys, 0);
    let spends: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM covenant_actions WHERE action='spend' AND entrypoint='transfer'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(spends, 1);
    assert!(writer.apply_shadow_step(epoch, plan, 3).await.unwrap());
    let restored =
        repo::covenant_active_utxos(&pool, &imported.covenant_id, 10, 0, None, None, None, false)
            .await
            .unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].txid_hex, imported.txid);
    assert_eq!(restored[0].amount_sompi, original[0].amount_sompi);
    assert_eq!(restored[0].state, original[0].state);
    let balances = repo::kcc20_holders(&pool, &imported.covenant_id, 10, 0)
        .await
        .unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].owner_identifier, "11".repeat(32));
    assert_eq!(balances[0].amount, "100");
    let public = serde_json::to_value(
        repo::covenant_by_script_hash(&pool, &imported.covenant_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(public["claimSource"], "verified-current-utxo");
    assert_eq!(public["template"], "KCC20");
    assert_eq!(
        public["constructor"]["currentStateBootstrap"]["historyComplete"],
        false
    );
    assert_eq!(public["constructor"]["ticker"], "TEST");
    assert!(public["genesisTxidHex"].is_null());
    assert!(public["createdAtMs"].is_null());
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT kind FROM shadow_v2.acceptance_events WHERE plan_id=$1 ORDER BY cursor",
    )
    .bind(plan)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(events, vec!["accepted".to_string(), "removed".to_string()]);
    let actions: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_actions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actions, 0);
}
