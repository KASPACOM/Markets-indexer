use serde_json::{json, Value};
use tn12_indexer_db::claim::{parse_payload_envelope, claimed_args_jsonb};
use tn12_indexer_decoder::kcc20_standard::deploy_output_states_from_claimed_args;

#[test]
fn original_claim_parser_preserves_wide_deployment_state_with_any_hint() {
    let original: Value = serde_json::from_str(include_str!("../../tn12-indexer-decoder/fixtures/kcc20/nacho-wide-deployment-payload.v1.json")).unwrap();
    let original_claim = parse_payload_envelope(&hex::encode(original.to_string())).unwrap();
    let original_args = claimed_args_jsonb(&original_claim);
    let original_outputs = deploy_output_states_from_claimed_args(&original_args).unwrap();
    for key in ["tn10", "tn12"] {
        for hint in [json!({"v":1,"protocols":["kaspacom:kcc20"]}), json!({"v":2}), json!(false), json!({"v":1,"protocols":["spoof:token"]})] {
            let mut marked = json!({"kaspacom":hint});
            marked[key] = original["tn10"].clone();
            let claim = parse_payload_envelope(&hex::encode(marked.to_string())).unwrap();
            let args = claimed_args_jsonb(&claim);
            assert_eq!(args, original_args);
            let outputs = deploy_output_states_from_claimed_args(&args).unwrap();
            assert_eq!(outputs.len(), original_outputs.len());
            for (actual, expected) in outputs.iter().zip(&original_outputs) {
                assert_eq!(actual.state, expected.state);
                assert_eq!(actual.role, expected.role);
            }
        }
    }
    assert!(parse_payload_envelope(&hex::encode(json!({"kaspacom":{"v":1,"protocols":["kaspacom:kcc20"]}}).to_string())).is_none());
}
