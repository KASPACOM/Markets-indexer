use super::*;

fn parent() -> Value {
    serde_json::from_str(include_str!("../tests/fixtures/pruned_funding_parent.json")).unwrap()
}
fn manifest(parent: Value) -> Value {
    json!({"schema":"markets-prevout-archive/v1","network":"testnet-10","transactions":[parent]})
}
fn parse(value: Value) -> Result<ParentArchive> {
    ParentArchive::parse(&serde_json::to_vec(&value)?, "testnet-10")
}

#[test]
fn captured_pruned_parent_authenticates_only_referenced_plain_output() {
    let raw = parent();
    let archive = parse(manifest(raw.clone())).unwrap();
    let (output, proof) = archive
        .plain_output(raw["transaction_id"].as_str().unwrap(), 4)
        .unwrap();
    assert_eq!(output.amount, 1_685_564_100);
    assert_eq!(
        output.script_public_key,
        format!(
            "20{}ac",
            "5104739452fdc5d62ec7f740d939c19dc14f02730cea6c05315c08173a645020"
        )
    );
    assert_eq!(proof["kind"], "txid-authenticated-plain-prevout");
    assert_eq!(proof["parent"]["is_accepted"], false);
    assert!(proof["parent"]["accepting_block_hash"].is_null());
    assert!(output.script_public_key_address.is_none());
    assert!(
        archive
            .plain_output(raw["transaction_id"].as_str().unwrap(), 0)
            .is_err(),
        "covenant lineage is not a funding archive claim"
    );
    assert!(archive
        .plain_output(raw["transaction_id"].as_str().unwrap(), 500)
        .is_err());
    assert!(archive.plain_output(&"11".repeat(32), 4).is_err());
}

#[test]
fn output_commitment_rejects_all_economic_tampering() {
    for variant in 0..8 {
        let mut raw = parent();
        match variant {
            0 => raw["outputs"][4]["amount"] = json!(1),
            1 => raw["outputs"][4]["script_public_key"] = json!(format!("20{}ac", "aa".repeat(32))),
            2 => raw["outputs"][0]["covenant_id"] = json!("bb".repeat(32)),
            3 => raw["payload"] = json!("00"),
            4 => raw["outputs"].as_array_mut().unwrap().swap(0, 4),
            5 => raw["outputs"][4]["index"] = json!(0),
            6 => raw["transaction_id"] = json!("cc".repeat(32)),
            _ => raw["version"] = json!(0),
        }
        assert!(parse(manifest(raw)).is_err(), "tampering variant {variant}");
    }
}

#[test]
fn uncommitted_archive_metadata_never_authenticates_addresses_or_acceptance() {
    let mut raw = parent();
    raw["is_accepted"] = json!(true);
    raw["accepting_block_hash"] = json!("dd".repeat(32));
    raw["accepting_block_blue_score"] = json!(999);
    raw["inputs"][0]["signature_script"] = json!("not-a-witness");
    raw["outputs"][4]["script_public_key_address"] = json!("kaspa:attacker");
    raw["outputs"][4]["script_public_key_type"] = json!("fake");
    let archive = parse(manifest(raw.clone())).unwrap();
    let (output, proof) = archive
        .plain_output(raw["transaction_id"].as_str().unwrap(), 4)
        .unwrap();
    assert!(output.script_public_key_address.is_none());
    assert!(output.script_public_key_type.is_none());
    assert_eq!(proof["parent"]["inputs"][0]["signature_script"], "");
    assert_eq!(proof["parent"]["is_accepted"], false);
    assert!(proof["parent"]["accepting_block_blue_score"].is_null());
}

#[test]
fn archive_rejects_wrong_network_schema_count_and_bytes() {
    let raw = parent();
    let mut wrong_network = manifest(raw.clone());
    wrong_network["network"] = json!("mainnet");
    let mut wrong_schema = manifest(raw.clone());
    wrong_schema["schema"] = json!("unknown");
    let mut duplicate = manifest(raw.clone());
    duplicate["transactions"] = json!([raw.clone(), raw.clone()]);
    let mut excessive = manifest(raw.clone());
    excessive["transactions"] = json!(vec![raw; 33]);
    let mut empty = manifest(parent());
    empty["transactions"] = json!([]);
    for value in [wrong_network, wrong_schema, duplicate, excessive, empty] {
        assert!(parse(value).is_err());
    }
    assert!(ParentArchive::parse(&vec![b' '; MAX_ARCHIVE_BYTES + 1], "testnet-10").is_err());
    assert!(ParentArchive::parse(b"{", "testnet-10").is_err());
}

#[tokio::test]
async fn archive_file_bound_and_missing_file_are_enforced() {
    let path = std::env::temp_dir().join(format!(
        "prevout-archive-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    assert!(ParentArchive::load(&path, "testnet-10").await.is_err());
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(MAX_ARCHIVE_BYTES as u64 + 1).unwrap();
    assert!(ParentArchive::load(&path, "testnet-10").await.is_err());
    std::fs::write(&path, serde_json::to_vec(&manifest(parent())).unwrap()).unwrap();
    assert!(ParentArchive::load(&path, "testnet-10").await.is_ok());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn parent_count_is_bounded_before_deserializing_an_extra_transaction() {
    let mut value = manifest(parent());
    let mut parents = vec![parent(); MAX_PARENTS];
    // This is not a transaction. The count guard must reject it before trying
    // to deserialize a 33rd RestTransaction or allocating its nested fields.
    parents.push(json!("extra item"));
    value["transactions"] = json!(parents);
    let error = parse(value).err().unwrap();
    assert!(format!("{error:#}").contains("archive transaction count limit"));
}
