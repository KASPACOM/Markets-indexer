//! Public token-summary regressions for imported and ordinary mint authorities.
use serde_json::{json, Value};
use sqlx::PgPool;
use tn12_indexer_db::repo;

const TOKEN: u8 = 0x31;

async fn seed_token(pool: &PgPool) {
    sqlx::query("INSERT INTO blocks(hash,blue_score,timestamp_ms,daa_score,parent_hashes,is_chain_block,indexed_at_ms) VALUES($1,10,10000,1000,ARRAY[]::bytea[],true,10000)")
        .bind(vec![0xa1u8;32]).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO covenants(covenant_id,address,script_version,script_hash,template_name,genesis_txid,genesis_vout,genesis_block,created_at_ms) VALUES($1,'kaspatest:summary-fixture',0,$2,'KCC20',$3,0,$4,10000)")
        .bind(vec![TOKEN;32]).bind(vec![0x51u8;32]).bind(vec![0x41u8;32]).bind(vec![0xa1u8;32]).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO kcc20_holders(covenant_id,owner_identifier,identifier_type,amount_total,utxo_count,is_minter,last_change_ms) VALUES($1,$2,0,25,1,false,10000)")
        .bind(vec![TOKEN;32]).bind(vec![0x11u8;32]).execute(pool).await.unwrap();
}

async fn output(pool: &PgPool, tag: u8, state: Value, active: bool) {
    sqlx::query("INSERT INTO covenant_utxos(txid,vout,covenant_id,address,amount_sompi,script_pubkey,state,created_block,status,spent_block,spent_by_txid) VALUES($1,0,$2,'kaspatest:summary-fixture',100000000,$3,$4,$5,$6,$7,$8)")
        .bind(vec![tag;32]).bind(vec![TOKEN;32]).bind(vec![0x51u8]).bind(state)
        .bind(vec![0xa1u8;32]).bind(if active {"active"} else {"spent"})
        .bind((!active).then(||vec![0xa1u8;32])).bind((!active).then(||vec![0x99u8;32]))
        .execute(pool).await.unwrap();
}

async fn summary(pool: &PgPool) -> repo::Kcc20TokenSummaryRow {
    repo::refresh_kcc20_token_summaries(pool).await.unwrap();
    repo::kcc20_token_summary(pool, &hex::encode([TOKEN; 32]))
        .await
        .unwrap()
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn imported_mint_lanes_sum_supply_and_expose_public_mint_status(pool: PgPool) {
    seed_token(&pool).await;
    output(
        &pool,
        0x41,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"700","publicMintActive":false}}),
        true,
    )
    .await;
    output(
        &pool,
        0x42,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"300","publicMintActive":true}}),
        true,
    )
    .await;
    // Spent lanes and an ordinary holder carrying untrusted mutable metadata
    // must not change the remaining issuance or enable public minting.
    output(
        &pool,
        0x43,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"9000","publicMintActive":true}}),
        false,
    )
    .await;
    output(
        &pool,
        0x44,
        json!({"amount":"25","isMintAuthority":false,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"999999","publicMintActive":true}}),
        true,
    )
    .await;
    let value = summary(&pool).await;
    assert_eq!(value.remaining_supply, "1000");
    assert_eq!(value.active_mint_policy_value, Some(2));
    assert_eq!(value.public_mint_active, Some(true));
    assert_eq!(value.holder_supply, "25");
    assert_eq!(value.holder_count, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn legacy_mint_values_take_precedence_including_zero_and_false(pool: PgPool) {
    seed_token(&pool).await;
    output(
        &pool,
        0x41,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "remainingSupply":"0","publicMintActive":false,
        "mintAuthorityExtension":{"remainingSupply":"999999","publicMintActive":true}}),
        true,
    )
    .await;
    output(
        &pool,
        0x42,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "remainingSupply":"125","publicMintActive":false}),
        true,
    )
    .await;
    let value = summary(&pool).await;
    assert_eq!(value.remaining_supply, "125");
    assert_eq!(value.public_mint_active, Some(false));
    assert_eq!(value.active_mint_policy_value, Some(2));
}

#[sqlx::test(migrations = "./migrations")]
async fn holders_cannot_publish_mutable_mint_fields(pool: PgPool) {
    seed_token(&pool).await;
    output(
        &pool,
        0x41,
        json!({"amount":"25","isMintAuthority":false,"mintPolicy":2,
        "remainingSupply":"999999","publicMintActive":true,
        "mintAuthorityExtension":{"remainingSupply":"999999","publicMintActive":true}}),
        true,
    )
    .await;
    output(
        &pool,
        0x42,
        json!({"amount":"25","mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"999999","publicMintActive":true}}),
        true,
    )
    .await;
    let value = summary(&pool).await;
    assert_eq!(value.remaining_supply, "0");
    assert_eq!(value.active_mint_policy_value, None);
    assert_eq!(value.public_mint_active, None);
}

#[sqlx::test(migrations = "./migrations")]
async fn holder_metadata_cannot_enable_paused_imported_mint(pool: PgPool) {
    seed_token(&pool).await;
    output(
        &pool,
        0x41,
        json!({"amount":"0","isMintAuthority":true,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"400","publicMintActive":false}}),
        true,
    )
    .await;
    output(
        &pool,
        0x42,
        json!({"amount":"25","isMintAuthority":false,"mintPolicy":2,
        "mintAuthorityExtension":{"remainingSupply":"500","publicMintActive":true}}),
        true,
    )
    .await;
    let value = summary(&pool).await;
    assert_eq!(value.remaining_supply, "400");
    assert_eq!(value.public_mint_active, Some(false));
}
