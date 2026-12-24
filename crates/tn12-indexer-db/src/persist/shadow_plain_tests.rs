use super::shadow_plain::*;
#[test]
fn candidate_rejects_nonstandard_or_ambiguous_evidence() {
    let source = serde_json::json!({"transaction_id":"01".repeat(32),"subnetwork_id":"00".repeat(20),"version":0,"is_accepted":true,"payload":"","accepting_block_hash":"02".repeat(32),"accepting_block_blue_score":10,"accepting_block_time":1000,"inputs":[{"previous_outpoint_hash":"03".repeat(32),"previous_outpoint_index":"0","sig_op_count":"1","signature_script":format!("41{}","11".repeat(65))}],"outputs":[{"index":0,"amount":1,"script_public_key":format!("20{}ac","22".repeat(32))}]});
    let registry = tn12_indexer_decoder::default_registry();
    assert!(candidate(
        &serde_json::from_value(source.clone()).unwrap(),
        &registry
    ));
    let cases = [
        ("/version", serde_json::json!(1)),
        ("/is_accepted", serde_json::json!(false)),
        ("/payload", serde_json::json!("aa")),
        ("/transaction_id", serde_json::json!("invalid")),
        ("/accepting_block_time", serde_json::json!(null)),
        ("/inputs/0/signature_script", serde_json::json!("00")),
        ("/inputs/0/previous_outpoint_index", serde_json::json!("-1")),
        (
            "/inputs/0/previous_outpoint_script",
            serde_json::json!(format!("aa20{}87", "11".repeat(32))),
        ),
        (
            "/outputs/0/script_public_key",
            serde_json::json!(format!("aa20{}87", "11".repeat(32))),
        ),
        ("/outputs/0/index", serde_json::json!(3)),
    ];
    for (path, value) in cases {
        let mut altered = source.clone();
        if path == "/inputs/0/previous_outpoint_script" {
            altered["inputs"][0]["previous_outpoint_script"] = value;
        } else {
            *altered.pointer_mut(path).unwrap() = value;
        }
        assert!(
            !candidate(&serde_json::from_value(altered).unwrap(), &registry),
            "accepted {path}"
        );
    }
    let mut multi = source.clone();
    let mut input = multi["inputs"][0].clone();
    input["sig_op_count"] = serde_json::json!("2");
    multi["inputs"].as_array_mut().unwrap().push(input);
    assert!(candidate(
        &serde_json::from_value(multi.clone()).unwrap(),
        &registry
    ));
    for count in ["0", "256", "not-a-count", ""] {
        let mut bad = multi.clone();
        bad["inputs"][1]["sig_op_count"] = serde_json::json!(count);
        assert!(!candidate(&serde_json::from_value(bad).unwrap(), &registry));
    }
    multi["inputs"][1]["previous_outpoint_script"] =
        serde_json::json!(format!("aa20{}87", "11".repeat(32)));
    assert!(!candidate(
        &serde_json::from_value(multi).unwrap(),
        &registry
    ));
    let mut bound = source;
    bound["outputs"][0]["covenant_id"] = serde_json::json!("04".repeat(32));
    assert!(!candidate(
        &serde_json::from_value(bound).unwrap(),
        &registry
    ));
}
