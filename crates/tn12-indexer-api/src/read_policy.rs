//! Display availability is opt-in; execution inputs always retain strict reads.
use axum::http::{HeaderMap, Method};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPolicy {
    Published,
    Strict,
    Display,
}
impl ReadPolicy {
    pub fn parse(method: &Method, path: &str, headers: &HeaderMap) -> Result<Self, &'static str> {
        let values = headers.get_all("x-indexer-read-policy");
        let mut values = values.iter();
        let value = values.next();
        if values.next().is_some() {
            return Err("invalid_read_policy");
        }
        match value.map(|v| v.to_str()) {
            None => Ok(Self::Published),
            Some(Ok("strict")) => {
                // These routes report independent transaction/health evidence,
                // not a pinned serving checkpoint. Do not promise its age bound.
                let parts: Vec<_> = path.trim_matches('/').split('/').collect();
                if matches!(
                    parts.as_slice(),
                    ["tx", _] | ["tx", _, "sync"] | ["livez"] | ["metrics"] | ["health", "history"]
                ) {
                    Err("strict_read_not_supported")
                } else {
                    Ok(Self::Strict)
                }
            }
            Some(Ok("display"))
                if matches!(*method, Method::GET | Method::HEAD) && display_route(path) =>
            {
                Ok(Self::Display)
            }
            Some(Ok("display")) => Err("display_read_not_supported"),
            _ => Err("invalid_read_policy"),
        }
    }
}
fn display_route(path: &str) -> bool {
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let id = |s: &str| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit());
    match parts.as_slice() {
        ["covenants"] | ["kcc20", "discovery" | "market-snapshots" | "markets" | "wrappers"] => {
            true
        }
        ["covenants", token] => id(token),
        ["kcc20", token, "summary" | "holders" | "stats" | "candles" | "activity" | "trades"] => {
            id(token)
        }
        ["kcc20", "wrappers", "by-canonical", token] => id(token),
        ["addresses", owner, "kcc20", "balances" | "portfolio" | "portfolio-assets" | "actions" | "trades"] => {
            !owner.is_empty()
        }
        _ => false,
    }
}

#[derive(Default)]
pub struct ReadMetrics {
    counts: [std::sync::atomic::AtomicU64; 9],
}
impl ReadMetrics {
    pub fn observe(&self, policy: ReadPolicy, response: &axum::response::Response) {
        let result = if !response.status().is_success() {
            2
        } else {
            match response
                .headers()
                .get("x-indexer-freshness")
                .and_then(|v| v.to_str().ok())
            {
                Some("fresh") => 0,
                Some("updating") => 1,
                _ => return,
            }
        };
        let index = match policy {
            ReadPolicy::Strict => 0,
            ReadPolicy::Display => 3,
            ReadPolicy::Published => 6,
        };
        self.counts[index + result].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn render(&self) -> String {
        let mut output = String::from("# TYPE shadow_api_freshness_responses_total counter\n");
        for (i, policy) in ["strict", "display", "published"].iter().enumerate() {
            for (j, result) in ["fresh", "updating", "rejected"].iter().enumerate() {
                output.push_str(&format!(
                    "shadow_api_freshness_responses_total{{policy=\"{}\",result=\"{}\"}} {}\n",
                    policy,
                    result,
                    self.counts[i * 3 + j].load(std::sync::atomic::Ordering::Relaxed)
                ));
            }
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn execution_and_unknown_routes_never_accept_display() {
        let mut headers = HeaderMap::new();
        headers.insert("x-indexer-read-policy", "display".parse().unwrap());
        let id = "ab".repeat(32);
        for path in [
            format!("/kcc20/{id}/quote"),
            format!("/kcc20/{id}/orderbook"),
            format!("/covenants/{id}/utxos"),
            "/utxos".into(),
            "/unknown".into(),
            format!("/tx/{id}/settlement-status"),
        ] {
            assert!(
                ReadPolicy::parse(&Method::GET, &path, &headers).is_err(),
                "{path}"
            );
        }
        assert!(ReadPolicy::parse(&Method::POST, "/covenants", &headers).is_err());
        assert_eq!(
            ReadPolicy::parse(&Method::GET, "/covenants", &headers),
            Ok(ReadPolicy::Display)
        );
        assert_eq!(
            ReadPolicy::parse(&Method::HEAD, &format!("/kcc20/{id}/candles"), &headers),
            Ok(ReadPolicy::Display)
        );
        headers.append("x-indexer-read-policy", "strict".parse().unwrap());
        assert!(ReadPolicy::parse(&Method::GET, "/covenants", &headers).is_err());
    }
    #[test]
    fn strict_policy_cannot_bypass_checkpoint_fence_through_metadata_routes() {
        let mut headers = HeaderMap::new();
        headers.insert("x-indexer-read-policy", "strict".parse().unwrap());
        for path in [
            "/tx/abc",
            "/tx/abc/sync",
            "/livez",
            "/metrics",
            "/health/history",
        ] {
            assert_eq!(
                ReadPolicy::parse(&Method::GET, path, &headers),
                Err("strict_read_not_supported")
            );
        }
        assert_eq!(
            ReadPolicy::parse(&Method::GET, "/covenants", &headers),
            Ok(ReadPolicy::Strict)
        );
    }
    #[test]
    fn absent_policy_uses_published_reads() {
        assert_eq!(
            ReadPolicy::parse(&Method::GET, "/covenants", &HeaderMap::new()),
            Ok(ReadPolicy::Published)
        );
    }
}
