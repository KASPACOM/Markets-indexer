use std::sync::{Arc, Mutex};
use serde_json::{json, Value};
use tn12_indexer_core::KnownTemplate;
use tn12_indexer_decoder::{protocol_identifier::*, registry::DecoderRegistry, TemplateDecoder};

#[test]
fn shared_typescript_rust_wire_vectors() {
    let vectors: Vec<Value> = serde_json::from_str(include_str!("../fixtures/protocol-identifier-v1.json")).unwrap();
    for vector in vectors {
        let payload = vector["payload"].as_str().unwrap();
        let expected = vector["protocols"].as_array().map(|ids| ids.iter().map(|id| id.as_str().unwrap().to_string()).collect::<Vec<_>>());
        assert_eq!(read_protocol_identifier_bytes(payload.as_bytes()), expected, "{}", vector["name"]);
        assert_eq!(read_protocol_identifier(&hex::encode(payload)), expected, "{}", vector["name"]);
    }
    assert_eq!(read_protocol_identifier("zz"), None);
    assert_eq!(read_protocol_identifier("a"), None);
    assert_eq!(read_protocol_identifier_bytes(&[0xff]), None);
    assert_eq!(read_protocol_identifier_bytes(&vec![b' '; MAX_HINT_PAYLOAD_BYTES + 1]), None);
}

struct Decoder { name: &'static str, matches: bool, calls: Arc<Mutex<Vec<&'static str>>> }
impl TemplateDecoder for Decoder {
    fn template(&self) -> KnownTemplate { KnownTemplate::Kcc20 }
    fn name(&self) -> &'static str { self.name }
    fn script_hash(&self) -> [u8; 32] { [0; 32] }
    fn matches_reveal_script(&self, _: &[u8]) -> bool { self.calls.lock().unwrap().push(self.name); self.matches }
    fn decode_constructor(&self, _: &[u8]) -> anyhow::Result<Value> { Ok(json!({})) }
    fn decode_state(&self, _: &[u8]) -> anyhow::Result<Value> { Ok(json!({})) }
    fn decode_action(&self, _: &[u8]) -> Option<String> { None }
}

#[test]
fn hints_prioritize_without_changing_precedence_or_losing_fallback() {
    for first_matches in [false, true] {
        for preferred_matches in [false, true] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let mut registry = DecoderRegistry::new();
            for (name, matches) in [("EarlierCustom", first_matches), ("KCC20", preferred_matches), ("Fallback", true)] {
                registry.register(Arc::new(Decoder { name, matches, calls: calls.clone() }));
            }
            let canonical = registry.find_for_reveal(&[]).unwrap().name();
            calls.lock().unwrap().clear();
            let actual = registry.find_for_reveal_with_protocols(&[], &["kaspacom:kcc20".into()]).unwrap();
            assert_eq!(actual.name(), canonical);
            let calls = calls.lock().unwrap();
            assert_eq!(calls[0], "KCC20");
            assert_eq!(calls.iter().collect::<std::collections::HashSet<_>>().len(), calls.len());
        }
    }
}

#[test]
fn real_kcc20_reveal_has_identical_state_with_missing_correct_wrong_and_unknown_hints() {
    let artifact: Value = serde_json::from_str(include_str!("../fixtures/kcc20/KCC20.placeholder.json")).unwrap();
    let reveal: Vec<u8> = artifact["script"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap() as u8).collect();
    let registry = tn12_indexer_decoder::default_registry();
    let original = registry.find_for_reveal(&reveal).unwrap();
    let state = original.decode_constructor(&reveal).unwrap();
    for ids in [vec![], vec!["kaspacom:kcc20".into()], vec!["kaspacom:fee-ticket".into()], vec!["future:unknown".into()]] {
        let selected = registry.find_for_reveal_with_protocols(&reveal, &ids).unwrap();
        assert_eq!(selected.name(), original.name());
        assert_eq!(selected.decode_constructor(&reveal).unwrap(), state);
        assert!(registry.find_for_reveal_with_protocols(&[1, 2, 3], &ids).is_none());
    }
}
