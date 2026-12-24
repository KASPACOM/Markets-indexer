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

#[sqlx::test(migrations = "./migrations")]
async fn imported_fee_holder_can_create_ask_with_exact_revealed_state(pool: PgPool) {
    initialize(&pool).await;
    let imported = holder();
    let reveal = hex::decode(&imported.redeem_script_hex).unwrap();
    let registry = tn12_indexer_decoder::default_registry();
    let expected_input = registry
        .find_for_reveal(&reveal)
        .unwrap()
        .decode_constructor(&reveal)
        .unwrap();
    let artifact: Value = serde_json::from_str(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-ask-v1/KCC20OrderbookFeeAskV1.placeholder.json"
    )).unwrap();
    let mut ask_script: Vec<u8> = serde_json::from_value(artifact["bytecode"].clone()).unwrap();
    let state_start = artifact["state_layout"]["start"].as_u64().unwrap() as usize;
    let state_end = state_start + artifact["state_layout"]["len"].as_u64().unwrap() as usize;
    assert_eq!((state_start, state_end), (1, 568));
    // Holder and ask share this reviewed state schema and fee-policy template set.
    ask_script[state_start..state_end].copy_from_slice(&reveal[state_start..state_end]);
    ask_script[79..87].copy_from_slice(&2i64.to_le_bytes());
    ask_script[88..96].copy_from_slice(&3i64.to_le_bytes());
    let expected_ask = registry
        .find_for_reveal(&ask_script)
        .unwrap()
        .decode_constructor(&ask_script)
        .unwrap();
    let successor = output_for_script(ask_script.clone(), 0x32, 0x47);
    let mut signature = Vec::new();
    push_data(&mut signature, &[0x55; 65]);
    push_data(&mut signature, &2i64.to_le_bytes());
    push_data(&mut signature, &3i64.to_le_bytes());
    push_data(
        &mut signature,
        &hex::decode(expected_input["payout_script_hash"].as_str().unwrap()).unwrap(),
    );
    push_data(&mut signature, &0i64.to_le_bytes());
    signature.push(0x4f); // no holder change: the full balance becomes the ask
    push_data(&mut signature, &ask_script[..state_start]);
    push_data(&mut signature, &ask_script[state_end..]);
    push_data(&mut signature, &[0x18, 0x5d, 0xd4, 0x89]); // pinned createAsk dispatch tag
    push_data(&mut signature, &reveal);
    let transfer = RestTransaction {
        transaction_id: successor.txid.clone(),
        version: 1,
        is_accepted: true,
        block_hash: vec!["b2".repeat(32)],
        block_time: 12_000,
        accepting_block_hash: Some("b2".repeat(32)),
        accepting_block_blue_score: Some(12),
        accepting_block_time: Some(12_000),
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
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('current-fee-ask-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let steps = json!([
        {"kind":"current","evidence":{"anchor":anchor(),"outputs":[imported.clone()]}},
        {"kind":"anchor","evidence":{"hash":"b2".repeat(32),"score":12,"time":12000,"daa":1002,"parents":["a1".repeat(32)]}},
        {"kind":"apply","evidence":transfer}
    ]);
    let plan: i64 = sqlx::query_scalar(
        "SELECT shadow_v2.begin_plan($1,$2,$3,12,ARRAY['ingestor','projection'],$4)",
    )
    .bind(epoch)
    .bind(vec![0xa1u8; 32])
    .bind(vec![0xb2u8; 32])
    .bind(steps)
    .fetch_one(&pool)
    .await
    .unwrap();
    let writer = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    assert!(writer.apply_shadow_step(epoch, plan, 1).await.unwrap());
    // Before the fix, this real spend fails with "versioned fee input state
    // disagrees with authenticated reveal" because import injected a JSON field.
    assert!(writer.apply_shadow_step(epoch, plan, 2).await.unwrap());
    let spent_state: Value = sqlx::query_scalar(
        "SELECT state FROM covenant_utxos WHERE txid=$1 AND vout=0 AND status='spent'",
    )
    .bind(hex::decode(&imported.txid).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(spent_state, expected_input);
    let active =
        repo::covenant_active_utxos(&pool, &imported.covenant_id, 10, 0, None, None, None, false)
            .await
            .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].txid_hex, successor.txid);
    assert_eq!(active[0].state.as_ref(), Some(&expected_ask));
    assert!(repo::kcc20_holders(&pool, &imported.covenant_id, 10, 0)
        .await
        .unwrap()
        .is_empty());
    let actions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM covenant_actions WHERE action='spend' AND entrypoint='createAsk'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(actions, 1);
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_rejects_wrapper_market_binding_mismatch(pool: PgPool) {
    initialize(&pool).await;
    let artifact: Value = serde_json::from_str(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-wrapper-fee-v2/KCC20WrapperFeeV2.placeholder.json"
    )).unwrap();
    let script: Vec<u8> = serde_json::from_value(artifact["bytecode"].clone()).unwrap();
    let registry = tn12_indexer_decoder::default_registry();
    let decoded = registry
        .find_for_reveal(&script)
        .unwrap()
        .decode_constructor(&script)
        .unwrap();
    let output = output_for_script(script, 0x36, 0x48);
    assert_ne!(decoded["authenticatedMarketId"], output.covenant_id);
    rejected_without_effects(
        &pool,
        vec![output],
        anchor(),
        "current wrapper market binding mismatch",
    )
    .await;
}

#[test]
fn current_fee_role_states_keep_exact_decoder_shape() {
    for artifact in [
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-holder-v1/KCC20OrderbookFeeHolderV1.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-root-v1/KCC20OrderbookFeeRootV1.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-fee-escrow-v1/KCC20FeeEscrowV1.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-ask-v1/KCC20OrderbookFeeAskV1.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-bid-v1/KCC20OrderbookFeeBidV1.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-fee-recipient-v1/KCC20FeeRecipientV1.placeholder.json"),
    ] {
        let artifact: Value = serde_json::from_str(artifact).unwrap();
        let script: Vec<u8> = serde_json::from_value(artifact["bytecode"].clone()).unwrap();
        let registry=tn12_indexer_decoder::default_registry();
        let expected=registry.find_for_reveal(&script).unwrap().decode_constructor(&script).unwrap();
        assert!(expected.get("authenticatedMarketId").is_none());
        let output=output_for_script(script,0x39,0x49);
        let decoded=tn12_indexer_db::persist::current_import::decode_outputs(&[output]).unwrap();
        assert_eq!(decoded[0].state,expected);
    }
}

fn argent_holder() -> CurrentOutput {
    let artifact: Value = serde_json::from_str(include_str!(
        "../../../wallet-lab/vendor/token-profiles/ArgentKCC20.reference.json"
    ))
    .unwrap();
    let reveal: Vec<u8> = serde_json::from_value(artifact["script"].clone()).unwrap();
    let state = json!({
        "amount":"37", "owner":"61".repeat(32), "ownerScheme":0,
        "borrowScheme":0, "borrowGuard":"00".repeat(32),
        "extensionCommitment":"63".repeat(32)
    });
    output_for_script(
        kcc20_standard::script_for_state_value_with_reveal(&state, &reveal).unwrap(),
        0x61,
        0x71,
    )
}

#[test]
fn current_argent_output_uses_its_profile_without_native_enrichment() {
    let output = argent_holder();
    let reveal = hex::decode(&output.redeem_script_hex).unwrap();
    let expected =
        serde_json::to_value(kcc20_standard::decode_reveal_state(&reveal).unwrap()).unwrap();
    let decoded = tn12_indexer_db::persist::current_import::decode_outputs(&[output]).unwrap();
    assert_eq!(decoded[0].template, "KCC20");
    assert_eq!(decoded[0].state, expected);
    assert_eq!(decoded[0].state["amount"], "37");
    assert_eq!(decoded[0].constructor["state"], expected);
    assert_eq!(
        decoded[0].constructor["profileId"],
        "argent-reference-kcc20-v1"
    );
    assert_eq!(decoded[0].constructor["decimals"], 0);
    for field in [
        "name",
        "ticker",
        "mintPolicy",
        "isMintAuthority",
        "mintAuthorityExtension",
    ] {
        assert!(decoded[0].state.get(field).is_none());
        assert!(decoded[0].constructor.get(field).is_none());
    }
}

#[test]
fn current_argent_output_rejects_a_native_extension() {
    let mut output = argent_holder();
    output.extension = native_holder().0.extension;
    let error = tn12_indexer_db::persist::current_import::decode_outputs(&[output])
        .err()
        .unwrap();
    assert!(error
        .to_string()
        .contains("extension supplied for a non-native contract"));
}

#[test]
fn current_native_output_still_requires_an_authenticated_extension() {
    let mut output = native_holder().0;
    assert!(tn12_indexer_db::persist::current_import::decode_outputs(&[output.clone()]).is_ok());
    output.extension = None;
    let error = tn12_indexer_db::persist::current_import::decode_outputs(&[output])
        .err()
        .unwrap();
    assert!(error.to_string().contains("needs its extension opening"));
    let mut output = native_holder().0;
    output.extension.as_mut().unwrap()["name"] = json!("Forged name");
    assert!(tn12_indexer_db::persist::current_import::decode_outputs(&[output]).is_err());
}

fn current_fee_fixture(artifact: &str, family: u8, txid: u8) -> CurrentOutput {
    let artifact: Value = serde_json::from_str(artifact).unwrap();
    output_for_script(
        serde_json::from_value(artifact["bytecode"].clone()).unwrap(),
        family,
        txid,
    )
}

fn current_wrapper_fixture(artifact: &str, txid: u8) -> CurrentOutput {
    let mut output = current_fee_fixture(artifact, 0x62, txid);
    let reveal = hex::decode(&output.redeem_script_hex).unwrap();
    let registry = tn12_indexer_decoder::default_registry();
    let state = registry
        .find_for_reveal(&reveal)
        .unwrap()
        .decode_constructor(&reveal)
        .unwrap();
    output.covenant_id = state["authenticatedMarketId"].as_str().unwrap().to_owned();
    output
}

#[test]
fn current_wrapper_versions_require_their_exact_market_binding() {
    for artifact in [
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-wrapper-fee-v2/KCC20WrapperFeeV2.placeholder.json"),
        include_str!("../../tn12-indexer-decoder/fixtures/kcc20-wrapper-fee-argent-v2/KCC20WrapperFeeArgentV2.placeholder.json"),
    ] {
        let mut output = current_wrapper_fixture(artifact, 0x72);
        let decoded = tn12_indexer_db::persist::current_import::decode_outputs(&[output.clone()]).unwrap();
        assert_eq!(decoded[0].state["authenticatedMarketId"], output.covenant_id);
        let registry = tn12_indexer_decoder::default_registry();
        let reveal = hex::decode(&output.redeem_script_hex).unwrap();
        assert_eq!(decoded[0].state, registry.find_for_reveal(&reveal).unwrap().decode_constructor(&reveal).unwrap());
        output.covenant_id = "ff".repeat(32);
        let error = tn12_indexer_db::persist::current_import::decode_outputs(&[output]).err().unwrap();
        assert!(error.to_string().contains("current wrapper market binding mismatch"));
    }
}

#[test]
fn current_import_admits_snapshot_and_keeps_ordinary_output_limit() {
    let output = current_fee_fixture(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-snapshot-controller/KCC20SnapshotController.placeholder.json"
    ), 0x63, 0x73);
    let decoded = tn12_indexer_db::persist::current_import::decode_outputs(&[output]).unwrap();
    assert_eq!(decoded[0].template, "KCC20SnapshotController");
    assert!(decoded[0].state.get("state").is_none());
    let outputs = vec![argent_holder(); 257];
    let error = tn12_indexer_db::persist::current_import::decode_outputs(&outputs)
        .err()
        .unwrap();
    assert!(error.to_string().contains("1..256 outputs"));
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_prefers_a_fee_root_over_orders_and_holders(pool: PgPool) {
    initialize(&pool).await;
    let outputs = vec![
        current_fee_fixture(include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-ask-v1/KCC20OrderbookFeeAskV1.placeholder.json"), 0x64, 0x74),
        current_fee_fixture(include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-bid-v1/KCC20OrderbookFeeBidV1.placeholder.json"), 0x64, 0x75),
        current_fee_fixture(include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-holder-v1/KCC20OrderbookFeeHolderV1.placeholder.json"), 0x64, 0x76),
        current_fee_fixture(include_str!("../../tn12-indexer-decoder/fixtures/kcc20-orderbook-fee-root-v1/KCC20OrderbookFeeRootV1.placeholder.json"), 0x64, 0x77),
    ];
    let (writer, epoch, plan) = begin(&pool, outputs.clone(), anchor()).await;
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let template: String =
        sqlx::query_scalar("SELECT template_name FROM covenants WHERE covenant_id=$1")
            .bind(vec![0x64u8; 32])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(template, "KCC20OrderbookFeeRootV1");
    let decoded = tn12_indexer_db::persist::current_import::decode_outputs(&outputs).unwrap();
    for (output, decoded) in outputs.iter().zip(decoded) {
        let state: Value =
            sqlx::query_scalar("SELECT state FROM covenant_utxos WHERE txid=$1 AND vout=$2")
                .bind(hex::decode(&output.txid).unwrap())
                .bind(output.vout as i32)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state, decoded.state);
    }
    let view = snapshot(&pool).await;
    assert!(view["actions"].is_null());
    assert!(view["acceptances"].is_null());
    assert_eq!(
        view["control"]["seed_manifest"]["current_imports_incomplete"],
        true
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn current_argent_wrapper_remains_the_family_representative(pool: PgPool) {
    initialize(&pool).await;
    let wrapper = current_wrapper_fixture(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-wrapper-fee-argent-v2/KCC20WrapperFeeArgentV2.placeholder.json"
    ), 0x78);
    let mut recipient = current_fee_fixture(include_str!(
        "../../tn12-indexer-decoder/fixtures/kcc20-fee-recipient-v1/KCC20FeeRecipientV1.placeholder.json"
    ), 0x65, 0x79);
    recipient.covenant_id = wrapper.covenant_id.clone();
    let (writer, epoch, plan) = begin(&pool, vec![recipient, wrapper.clone()], anchor()).await;
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let summary = repo::covenant_by_script_hash(&pool, &wrapper.covenant_id)
        .await
        .unwrap()
        .unwrap();
    let public = serde_json::to_value(summary).unwrap();
    assert_eq!(public["template"], "KCC20WrapperFeeArgentV2");
    assert_eq!(public["activeUtxos"], 2);
    assert!(public["genesisTxidHex"].is_null());
    assert!(public["createdAtMs"].is_null());
    assert_eq!(
        public["constructor"]["currentStateBootstrap"]["genesisKnown"],
        false
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn current_argent_balance_has_no_native_or_genesis_claims(pool: PgPool) {
    initialize(&pool).await;
    let output = argent_holder();
    let (writer, epoch, plan) = begin(&pool, vec![output.clone()], anchor()).await;
    writer.apply_shadow_step(epoch, plan, 0).await.unwrap();
    let summary = repo::covenant_by_script_hash(&pool, &output.covenant_id)
        .await
        .unwrap()
        .unwrap();
    let public = serde_json::to_value(summary).unwrap();
    assert_eq!(
        public["constructor"]["profileId"],
        "argent-reference-kcc20-v1"
    );
    assert_eq!(public["constructor"]["decimals"], 0);
    assert!(public["constructor"].get("name").is_none());
    assert!(public["constructor"]
        .get("mintAuthorityExtension")
        .is_none());
    assert!(public["genesisTxidHex"].is_null());
    assert_eq!(
        public["constructor"]["currentStateBootstrap"]["historyComplete"],
        false
    );
    let balances = repo::kcc20_holders(&pool, &output.covenant_id, 10, 0)
        .await
        .unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].owner_identifier, "61".repeat(32));
    assert_eq!(balances[0].amount, "37");
    assert!(!balances[0].is_minter);
    let view = snapshot(&pool).await;
    assert!(view["actions"].is_null());
    assert!(view["acceptances"].is_null());
    assert_eq!(
        view["control"]["seed_manifest"]["current_imports_incomplete"],
        true
    );
}

#[test]
fn exact_snapshot_opening_keeps_flat_actor_state() {
    for raw in [include_str!("../../tn12-indexer-decoder/fixtures/kcc20-snapshot-controller/KCC20SnapshotController.placeholder.json"),include_str!("../../tn12-indexer-decoder/fixtures/kcc20-snapshot-bootstrap/KCC20SnapshotBootstrap.placeholder.json")] {
        let artifact:Value=serde_json::from_str(raw).unwrap();let script:Vec<u8>=serde_json::from_value(artifact["bytecode"].clone()).unwrap();
        let registry=tn12_indexer_decoder::default_registry();let expected=registry.find_for_reveal(&script).unwrap().decode_constructor(&script).unwrap();
        let output=output_for_script(script,0x51,0x61);let decoded=tn12_indexer_db::persist::current_import::decode_outputs(&[output]).unwrap();
        assert_eq!(decoded[0].state,expected["state"]);assert!(decoded[0].state.get("state").is_none());
    }
}

fn campaign_actor_reveal(abi: &Value, name: &str) -> Vec<u8> {
    let contract = &abi["contracts"][name];
    let mut reveal: Vec<u8> = contract["compiled"]["bytecode"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_u64().unwrap() as u8)
        .collect();
    let span = &contract["compiled"]["state_span"];
    let start = span["offset"].as_u64().unwrap() as usize;
    let len = span["len"].as_u64().unwrap() as usize;
    let mut offset = start;
    for field in contract["runtime_state"]["fields"].as_array().unwrap() {
        let field_len = usize::from(reveal[offset]);
        let actor = match field["name"].as_str().unwrap() {
            "gen__kcom_claim_shard_template" => Some("KCOMClaimShard"),
            "gen__kcom_settlement_template" => Some("KCOMSettlement"),
            "gen__kcom_factory_template" => Some("KCOMFactory"),
            "gen__kcom_vault_template" => Some("KCOMVault"),
            "gen__kcom_claim_commitment_template" => Some("KCOMClaimCommitment"),
            "gen__kcom_entitlement_template" => Some("KCOMEntitlement"),
            _ => None,
        };
        if let Some(actor) = actor {
            let hash: Vec<u8> = abi["contracts"][actor]["compiled"]["template_hash"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| value.as_u64().unwrap() as u8)
                .collect();
            assert_eq!(field_len, hash.len(), "{name} {actor} commitment width");
            reveal[offset + 1..offset + 1 + field_len].copy_from_slice(&hash);
        }
        offset += 1 + field_len;
    }
    assert_eq!(offset, start + len, "{name} state span");
    reveal
}

fn campaign_actor(name: &str, txid: u8) -> CurrentOutput {
    let abi: Value = serde_json::from_str(include_str!(
        "../../../wallet-lab/vendor/kcom-claim-capabilities/campaign-entitlements/program-abi.json"
    ))
    .unwrap();
    let script = campaign_actor_reveal(&abi, name);
    output_for_script(script, 0x52, txid)
}

#[sqlx::test(migrations = "./migrations")]
async fn current_import_keeps_shared_kcom_lineage_actor_states(pool: PgPool) {
    initialize(&pool).await;
    let outputs = vec![
        campaign_actor("KCOMClaimShard", 0x61),
        campaign_actor("KCOMClaimShard", 0x62),
        campaign_actor("KCOMClaimShard", 0x63),
        campaign_actor("KCOMClaimShard", 0x64),
        campaign_actor("KCOMSettlement", 0x65),
        campaign_actor("KCOMVault", 0x66),
    ];
    let decoded = tn12_indexer_db::persist::current_import::decode_outputs(&outputs).unwrap();
    assert_eq!(
        decoded
            .iter()
            .filter(|d| d.template == "KCOMClaimShard")
            .count(),
        4
    );
    let (writer, epoch, plan) = begin(&pool, outputs.clone(), anchor()).await;
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let (template, constructor): (String, Value) =
        sqlx::query_as("SELECT template_name,constructor_args FROM covenants")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(template, "KCOMVault");
    assert_eq!(
        constructor["currentStateBootstrap"]["dependencyClosureVerified"],
        false
    );
    for (output, expected) in outputs.iter().zip(decoded) {
        let state: Value =
            sqlx::query_scalar("SELECT state FROM covenant_utxos WHERE txid=$1 AND vout=$2")
                .bind(hex::decode(&output.txid).unwrap())
                .bind(output.vout as i32)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state, expected.state);
    }
    let actions: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_actions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actions, 0);
}

fn offline_evidence(outputs: Vec<CurrentOutput>, padding: usize) -> Value {
    use tn12_indexer_db::persist::current_import::{
        OfflineCurrentSeed, OfflineSeedEvidence, OFFLINE_SEED_FORMAT,
    };
    let manifest = OfflineCurrentSeed {
        format: OFFLINE_SEED_FORMAT.into(),
        network: "testnet-10".into(),
        instance_id: "00000000-0000-0000-0000-000000000001".into(),
        floor_hash: "a1".repeat(32),
        outputs,
    };
    let mut text = serde_json::to_string(&manifest).unwrap();
    text.push_str(&" ".repeat(padding));
    let digest = hex::encode(blake2b_256(text.as_bytes()));
    serde_json::to_value(OfflineSeedEvidence {
        format: OFFLINE_SEED_FORMAT.into(),
        manifest_text: text,
        file_digest: digest,
        anchor: anchor(),
        checkpoint: json!({"hash":"a1".repeat(32),"score":10}),
    })
    .unwrap()
}

async fn offline_begin(pool: &PgPool, evidence: Value) -> (PgPersister, i64, i64) {
    sqlx::raw_sql(shadow::OFFLINE_CURRENT_SEED_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('offline-seed-test')")
        .fetch_one(pool)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
        .bind(epoch)
        .bind(evidence)
        .fetch_one(pool)
        .await
        .unwrap();
    (
        PgPersister::new(pool.clone()).with_bounded_writer_lock_wait(),
        epoch,
        plan,
    )
}

#[test]
fn offline_manifest_budget_is_explicit_and_ordinary_decode_stays_small() {
    use tn12_indexer_db::persist::current_import::*;
    let mut outputs = Vec::new();
    for vout in 0..623 {
        let mut output = argent_holder();
        output.vout = vout;
        outputs.push(output);
    }
    assert!(decode_outputs(&outputs).is_err());
    assert_eq!(decode_offline_seed_outputs(&outputs).unwrap().len(), 623);
    let evidence = offline_evidence(outputs, 0);
    let (manifest, _) = parse_offline_evidence(
        &evidence,
        "testnet-10",
        "00000000-0000-0000-0000-000000000001",
    )
    .unwrap();
    assert_eq!(manifest.outputs.len(), 623);
    let mut wrong = evidence.clone();
    wrong["fileDigest"] = json!("00".repeat(32));
    assert!(
        parse_offline_evidence(&wrong, "testnet-10", "00000000-0000-0000-0000-000000000001")
            .is_err()
    );
    assert!(
        parse_offline_evidence(&evidence, "mainnet", "00000000-0000-0000-0000-000000000001")
            .is_err()
    );
    assert_eq!(
        parse_offline_seed(&vec![b' '; OFFLINE_SEED_BYTES + 1], "testnet-10", "fixture")
            .err()
            .expect("oversized manifest must fail before parsing")
            .to_string(),
        "offline seed manifest exceeds 128 MiB"
    );
    assert_eq!(
        decode_offline_seed_outputs(&vec![argent_holder(); OFFLINE_SEED_OUTPUTS + 1])
            .err()
            .expect("output count must fail before duplicate validation")
            .to_string(),
        "offline seed requires 1..4096 outputs"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_seed_accepts_unvalidated_fresh_floor_without_running_follower(pool: PgPool) {
    use tn12_indexer_db::persist::current_import::{
        record_offline_seed_source_validation, validate_offline_seed_target,
    };
    initialize(&pool).await;
    // Match fresh-dev initialization: no domain block and no live admission yet.
    sqlx::raw_sql("DELETE FROM blocks; UPDATE shadow_v2.control SET source_validated=false,source_checked_at=NULL; ALTER TABLE shadow_v2.steps DROP CONSTRAINT steps_kind_check; ALTER TABLE shadow_v2.steps ADD CONSTRAINT steps_kind_check CHECK(kind IN ('apply','remove','anchor','funding_repair'));")
        .execute(&pool).await.unwrap();
    let before = snapshot(&pool).await;
    validate_offline_seed_target(&mut *pool.acquire().await.unwrap(), &"a1".repeat(32))
        .await
        .unwrap();
    assert_eq!(
        snapshot(&pool).await,
        before,
        "preview must not admit or mutate the source"
    );
    sqlx::raw_sql(shadow::OFFLINE_CURRENT_SEED_MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('offline-fresh-floor')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let evidence = offline_evidence(vec![argent_holder()], 0);
    let rejected = sqlx::query("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
        .bind(epoch)
        .bind(evidence.clone())
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(rejected
        .to_string()
        .contains("offline seed requires empty fresh DEV"));
    let mut tx = pool.begin().await.unwrap();
    record_offline_seed_source_validation(&mut tx, epoch, &"a1".repeat(32), 10, 10000)
        .await
        .unwrap();
    let plan: i64 = sqlx::query_scalar("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
        .bind(epoch)
        .bind(evidence)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let writer = PgPersister::new(pool.clone()).with_bounded_writer_lock_wait();
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let state: (bool, bool, i64) = sqlx::query_as("SELECT source_validated,checkpoint_hash=history_start_hash AND checkpoint_score=history_start_score,(SELECT count(*) FROM covenant_utxos) FROM shadow_v2.control")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(state, (true, true, 1));
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_source_admission_rejects_changed_owner_score_or_time(pool: PgPool) {
    use tn12_indexer_db::persist::current_import::record_offline_seed_source_validation;
    initialize(&pool).await;
    sqlx::query("UPDATE shadow_v2.control SET source_validated=false,source_checked_at=NULL")
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('offline-source-race')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let before = snapshot(&pool).await;
    for (candidate_epoch, score, time) in [
        (epoch + 1, 10, 10000),
        (epoch, 11, 10000),
        (epoch, 10, 10001),
    ] {
        let error = record_offline_seed_source_validation(
            &mut *pool.acquire().await.unwrap(),
            candidate_epoch,
            &"a1".repeat(32),
            score,
            time,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "offline seed ownership or floor changed during live verification"
        );
        assert_eq!(snapshot(&pool).await, before);
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_seed_commits_whole_623_output_family_atomically(pool: PgPool) {
    initialize(&pool).await;
    let mut outputs = Vec::new();
    for vout in 0..623 {
        let mut output = argent_holder();
        output.vout = vout;
        outputs.push(output);
    }
    let evidence = offline_evidence(outputs, 0);
    let retained = evidence.clone();
    let (writer, epoch, plan) = offline_begin(&pool, evidence).await;
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM covenant_utxos")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 623);
    assert!(!writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let stored: Value = sqlx::query_scalar("SELECT evidence FROM shadow_v2.steps WHERE plan_id=$1")
        .bind(plan)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, retained);
    assert!(
        sqlx::query("UPDATE shadow_v2.steps SET evidence='{}' WHERE plan_id=$1")
            .bind(plan)
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE shadow_v2.plans SET offline_current_seed=false WHERE id=$1")
            .bind(plan)
            .execute(&pool)
            .await
            .is_err()
    );
    let view = snapshot(&pool).await;
    assert!(view["actions"].is_null());
    assert!(view["acceptances"].is_null());
    assert_eq!(
        view["control"]["seed_manifest"]["current_imports_incomplete"],
        true
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_step_budget_does_not_change_ordinary_plan_or_step_limits(pool: PgPool) {
    initialize(&pool).await;
    let evidence = offline_evidence(vec![argent_holder()], 9 * 1024 * 1024);
    assert!(serde_json::to_vec(&evidence).unwrap().len() > 8 * 1024 * 1024);
    let (writer, epoch, plan) = offline_begin(&pool, evidence.clone()).await;
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    // Ordinary direct plan/step rows still meet their original CHECK constraints.
    let ordinary:i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,0) RETURNING id").bind(vec![0xa1u8;32]).fetch_one(&pool).await.unwrap();
    assert!(sqlx::query("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) VALUES($1,0,'anchor',jsonb_build_object('padding',repeat('x',8388609)))").bind(ordinary).execute(&pool).await.is_err());
    assert!(sqlx::query("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],1,67108865)").bind(vec![0xa1u8;32]).execute(&pool).await.is_err());
    assert!(sqlx::query(
        "INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) VALUES($1,0,'current',$2)"
    )
    .bind(ordinary)
    .bind(evidence)
    .execute(&pool)
    .await
    .is_err());
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_seed_late_failure_rolls_back_effects_undo_and_cursor(pool: PgPool) {
    initialize(&pool).await;
    let (writer, epoch, plan) =
        offline_begin(&pool, offline_evidence(vec![argent_holder()], 0)).await;
    sqlx::raw_sql("CREATE FUNCTION reject_offline_fixture() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture late seed write'; END $$; CREATE TRIGGER reject_offline_fixture BEFORE INSERT ON covenant_utxos FOR EACH ROW EXECUTE FUNCTION reject_offline_fixture();").execute(&pool).await.unwrap();
    let before = snapshot(&pool).await;
    let error = writer.apply_shadow_step(epoch, plan, 0).await.unwrap_err();
    assert!(
        error.to_string().contains("fixture late seed write"),
        "expected the injected late write failure, got {error}"
    );
    assert_eq!(snapshot(&pool).await, before);
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_seed_rejects_prior_acceptance_and_moved_floor(pool: PgPool) {
    initialize(&pool).await;
    sqlx::raw_sql(shadow::OFFLINE_CURRENT_SEED_MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('offline-rejection')")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE shadow_v2.control SET checkpoint_score=11")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        sqlx::query("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
            .bind(epoch)
            .bind(offline_evidence(vec![argent_holder()], 0))
            .execute(&mut *tx)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    let prior:i64=sqlx::query_scalar("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes) VALUES($1,$1,10,ARRAY['ingestor','projection'],0,0) RETURNING id").bind(vec![0xa1u8;32]).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO shadow_v2.acceptance_events(plan_id,cursor,kind,txid,block_hash) VALUES($1,0,'accepted',$2,$3)").bind(prior).bind(vec![0x11u8;32]).bind(vec![0xa1u8;32]).execute(&pool).await.unwrap();
    let before = snapshot(&pool).await;
    assert!(
        sqlx::query("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
            .bind(epoch)
            .bind(offline_evidence(vec![argent_holder()], 0))
            .execute(&pool)
            .await
            .is_err()
    );
    assert_eq!(snapshot(&pool).await, before);
}

#[sqlx::test(migrations = "./migrations")]
async fn offline_sql_admission_requires_exact_format_identity_floor_and_one_step(pool: PgPool) {
    initialize(&pool).await;
    sqlx::raw_sql(shadow::OFFLINE_CURRENT_SEED_MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    let epoch: i64 = sqlx::query_scalar("SELECT shadow_v2.acquire('offline-format-test')")
        .fetch_one(&pool)
        .await
        .unwrap();
    for (field, wrong) in [
        ("format", "tn10-current-import/1"),
        ("network", "mainnet"),
        ("instanceId", "00000000-0000-0000-0000-000000000002"),
        (
            "floorHash",
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
        ),
    ] {
        let mut evidence = offline_evidence(vec![argent_holder()], 0);
        let mut manifest: Value =
            serde_json::from_str(evidence["manifestText"].as_str().unwrap()).unwrap();
        manifest[field] = json!(wrong);
        let text = serde_json::to_string(&manifest).unwrap();
        evidence["fileDigest"] = json!(hex::encode(blake2b_256(text.as_bytes())));
        evidence["manifestText"] = json!(text);
        let before = snapshot(&pool).await;
        assert!(
            sqlx::query("SELECT shadow_v2.begin_offline_current_seed($1,$2)")
                .bind(epoch)
                .bind(evidence)
                .execute(&pool)
                .await
                .is_err(),
            "{field}"
        );
        assert_eq!(snapshot(&pool).await, before);
    }
    assert!(sqlx::query("INSERT INTO shadow_v2.plans(base_hash,target_hash,target_score,required_consumers,step_count,evidence_bytes,offline_current_seed) VALUES($1,$1,10,ARRAY['ingestor','projection'],2,0,true)").bind(vec![0xa1u8;32]).execute(&pool).await.is_err());
}

#[sqlx::test(migrations = "./migrations")]
async fn current_native_mint_represents_mixed_family_in_both_manifest_orders(pool: PgPool) {
    initialize(&pool).await;
    let mut extension = native_holder().0.extension.unwrap();
    extension["mintPolicy"] = json!(2);
    extension["remainingSupply"] = json!("90");
    extension
        .as_object_mut()
        .unwrap()
        .remove("holderExtensionCommitment");
    let mut args = extension
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| json!({"name":name,"value":value}))
        .collect::<Vec<_>>();
    args.push(json!({"name":"premintSupply","value":"10"}));
    let states =
        kcc20_standard::deploy_output_states_from_claimed_args(&json!({"args":args})).unwrap();
    let mint = states
        .iter()
        .find(|x| x.state["amount"] == "0")
        .unwrap()
        .state
        .clone();
    let holder = states
        .iter()
        .find(|x| x.state["amount"] == "10")
        .unwrap()
        .state
        .clone();
    extension["holderExtensionCommitment"] = holder["extensionCommitment"].clone();
    let mut outputs = Vec::new();
    for (family, order) in [(0x81u8, [&holder, &mint]), (0x82u8, [&mint, &holder])] {
        for (index, state) in order.into_iter().enumerate() {
            let mut output = output_for_script(
                kcc20_standard::script_for_state_value(state).unwrap(),
                family,
                family + index as u8 + 10,
            );
            output.vout = index as u32;
            output.extension = Some(extension.clone());
            outputs.push(output);
        }
    }
    let (writer, epoch, plan) = begin(&pool, outputs, anchor()).await;
    assert!(writer.apply_shadow_step(epoch, plan, 0).await.unwrap());
    let constructors: Vec<Value> =
        sqlx::query_scalar("SELECT constructor_args FROM covenants ORDER BY covenant_id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(constructors.len(), 2);
    for c in constructors {
        assert_eq!(c["state"]["isMintAuthority"], true);
        assert_eq!(
            c["state"]["mintAuthorityExtension"]["remainingSupply"],
            "90"
        );
        assert_eq!(c["currentStateBootstrap"]["historyComplete"], false);
    }
    let holders:i64=sqlx::query_scalar("SELECT count(*) FROM covenant_utxos WHERE state->>'amount'='10' AND state->>'isMintAuthority'='false'").fetch_one(&pool).await.unwrap();
    assert_eq!(holders, 2);
    // Exercise the shipped summary query through the same fenced pool contract
    // used by publication; imported authority fields are nested metadata here.
    let projection = sqlx::postgres::PgPoolOptions::new().max_connections(1)
        .after_connect(move |conn, _| Box::pin(async move {
            sqlx::query("SELECT set_config('shadow_v2.epoch',$1,false),set_config('shadow_v2.plan',$2,false)")
                .bind(epoch.to_string()).bind(plan.to_string()).execute(conn).await?;
            Ok(())
        }))
        .connect_with(pool.connect_options().as_ref().clone()).await.unwrap();
    repo::refresh_kcc20_token_summaries(&projection)
        .await
        .unwrap();
    projection.close().await;
    let supplies: Vec<String> = sqlx::query_scalar(
        "SELECT remaining_supply::text FROM kcc20_token_summaries ORDER BY token_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(supplies, vec!["90", "90"]);
}
