//! Untrusted decoder hints carried beside existing TN10/TN12 JSON claims.
//! An absent/invalid hint never establishes that a transaction is unrelated.

use serde::Deserialize;

pub const MAX_HINT_PAYLOAD_BYTES: usize = 65_536;

#[derive(Deserialize)]
struct Envelope {
    #[serde(deserialize_with = "object_only")]
    kaspacom: Identifier,
}

#[derive(Deserialize)]
struct Identifier {
    v: f64,
    protocols: Vec<String>,
}

// Derived struct visitors also accept positional sequences. Require a map at
// each reserved object boundary while retaining duplicate-field rejection.
fn object_only<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where D: serde::Deserializer<'de>, T: Deserialize<'de> {
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a JSON object")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    deserializer.deserialize_map(Object(std::marker::PhantomData))
}

/// Decode payload hex without changing claim parsing or protocol validation.
pub fn read_protocol_identifier(payload_hex: &str) -> Option<Vec<String>> {
    if payload_hex.len() > MAX_HINT_PAYLOAD_BYTES * 2 {
        return None;
    }
    read_protocol_identifier_bytes(&hex::decode(payload_hex).ok()?)
}

pub fn read_protocol_identifier_bytes(payload: &[u8]) -> Option<Vec<String>> {
    if payload.len() > MAX_HINT_PAYLOAD_BYTES {
        return None;
    }
    // Derived structs reject duplicate reserved fields. Unknown sibling metadata
    // is ignored, including the existing tn10/tn12 deployment claims.
    let mut deserializer = serde_json::Deserializer::from_slice(payload);
    let envelope: Envelope = object_only(&mut deserializer).ok()?;
    deserializer.end().ok()?;
    let hint = envelope.kaspacom;
    if hint.v != 1.0 || hint.protocols.is_empty() || hint.protocols.len() > 16 {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    for id in &hint.protocols {
        if id.len() > 64 || !valid_identifier(id) || !seen.insert(id) {
            return None;
        }
    }
    Some(hint.protocols)
}

fn valid_identifier(id: &str) -> bool {
    let Some((namespace, family)) = id.split_once(':') else { return false };
    [namespace, family].iter().all(|part| {
        part.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && part.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
    })
}

/// Map names already owned by the registry to broad candidate families.
/// Custom/unknown templates keep ordinary registry precedence and fallback.
pub fn suggests_template(protocols: &[String], name: &str) -> bool {
    let family = if name == "KCC20FeeTicket" {
        "fee-ticket"
    } else if name.starts_with("KCC20Snapshot") {
        "kcc20-snapshot"
    } else if name == "KCOMVesting" {
        "kcom-vesting"
    } else if name.starts_with("KCOM") {
        "kcom-claim"
    } else if name.contains("Fee") && name.starts_with("KCC20") {
        "kcc20fee"
    } else if name == "KCC20Wrapper" {
        "kcc20wrapper"
    } else if name == "KCC20Orderbook" {
        "kcc20orderbook"
    } else if name.starts_with("KCC20") {
        "kcc20"
    } else {
        return false;
    };
    protocols.iter().any(|id| id.strip_prefix("kaspacom:") == Some(family))
}
