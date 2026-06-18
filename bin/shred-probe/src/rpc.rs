//! Hand-rolled JSON-RPC client (over `ureq` + `serde_json`, no tokio, no
//! rpc-client crate) for the three calls the probe needs: `getSlot` to find
//! the live tip and `getSlotLeaders` to build a `SlotPubkeys` map bracketing
//! it. `getSlotLeaders` returns the exact `slot -> leader-identity` mapping
//! that `verify_shreds` consumes — no stake math, no snapshot — which is why
//! an RPC-bootstrapped schedule is a legitimate sigverify root (H2).

use std::collections::HashMap;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_shred::SlotPubkeys;
use serde::Deserialize;
use solana_clock::Slot;
use solana_nohash_hasher::BuildNoHashHasher;
use solana_pubkey::Pubkey;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// `getSlotLeaders` caps `limit` at 5000 per call; wider windows are chunked.
const MAX_LEADERS_PER_CALL: u64 = 5000;

pub struct Rpc {
    agent: ureq::Agent,
    endpoints: Vec<String>,
}

/// Cross-peer agreement summary for a leader-map build (H2 / discussion §5).
#[derive(Debug, Default, Clone, Copy)]
pub struct Agreement {
    pub endpoints_queried: usize,
    pub endpoints_ok: usize,
    pub slots: usize,
    pub slots_with_disagreement: usize,
}

impl Rpc {
    pub fn new(endpoints: Vec<String>, request_timeout: Duration) -> Self {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(5))
            .timeout(request_timeout)
            .build();
        let endpoints = endpoints.into_iter().map(normalize_url).collect();
        Self { agent, endpoints }
    }

    /// RPC endpoints discovered from gossip CRDS (same source `discover.rs`
    /// uses). Order is gossip's; callers cross-check up to `--rpc-quorum`.
    pub fn from_gossip(gossip_table: &GossipTable, request_timeout: Duration) -> Self {
        let endpoints: Vec<String> = gossip_table
            .all_peers()
            .iter()
            .filter_map(|(peer, _)| peer.rpc().map(|addr| format!("http://{addr}")))
            .collect();
        Self::new(endpoints, request_timeout)
    }

    pub fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    /// Current `processed` tip — sit as close to the live edge as possible.
    /// Tries endpoints in order; returns the first success.
    pub fn get_slot(&self) -> Result<Slot> {
        let body =
            r#"{"jsonrpc":"2.0","id":1,"method":"getSlot","params":[{"commitment":"processed"}]}"#;
        let mut last_err: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        for url in &self.endpoints {
            match self.post::<Slot>(url, body.to_string()) {
                Ok(slot) => return Ok(slot),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| "no RPC endpoints configured".into()))
    }

    /// `getSlotLeaders(start, limit)` against a single endpoint: `result[i]` is
    /// the identity of slot `start + i`.
    fn get_slot_leaders(&self, url: &str, start: Slot, limit: u64) -> Result<Vec<Pubkey>> {
        let body = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"getSlotLeaders","params":[{start},{limit}]}}"#
        );
        let raw: Vec<String> = self.post(url, body)?;
        parse_leaders(&raw)
    }

    /// Full `[start, start + len)` leader list from one endpoint, chunked to
    /// respect the 5000-per-call cap.
    fn get_slot_leaders_full(&self, url: &str, start: Slot, len: u64) -> Result<Vec<Pubkey>> {
        let mut out = Vec::with_capacity(len as usize);
        let mut slot = start;
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(MAX_LEADERS_PER_CALL);
            let mut leaders = self.get_slot_leaders(url, slot, chunk)?;
            out.append(&mut leaders);
            slot = slot.saturating_add(chunk);
            remaining -= chunk;
        }
        Ok(out)
    }

    /// Build a `SlotPubkeys` map for `[start, start + len)` by cross-checking
    /// up to `quorum` endpoints and taking the per-slot majority leader.
    /// Disagreements are counted (a finding in their own right) but never fatal
    /// for a probe — a single reachable peer is acceptable.
    pub fn build_slot_pubkeys(
        &self,
        start: Slot,
        len: u64,
        quorum: usize,
    ) -> Result<(SlotPubkeys, Agreement)> {
        let len_usize = len as usize;
        let queried = self.endpoints.len().min(quorum.max(1));

        let mut columns: Vec<Vec<Pubkey>> = Vec::new();
        for url in self.endpoints.iter().take(queried) {
            match self.get_slot_leaders_full(url, start, len) {
                Ok(leaders) if leaders.len() == len_usize => columns.push(leaders),
                Ok(leaders) => tracing::warn!(
                    %url,
                    got = leaders.len(),
                    want = len_usize,
                    "getSlotLeaders returned wrong length; skipping endpoint",
                ),
                Err(e) => tracing::warn!(%url, %e, "getSlotLeaders failed; skipping endpoint"),
            }
        }

        if columns.is_empty() {
            return Err("no RPC endpoint returned a usable leader schedule".into());
        }

        let mut map: SlotPubkeys =
            SlotPubkeys::with_capacity_and_hasher(len_usize, BuildNoHashHasher::default());
        let mut disagreements = 0usize;
        for i in 0..len_usize {
            let mut votes: HashMap<Pubkey, usize> = HashMap::new();
            for column in &columns {
                *votes.entry(column[i]).or_insert(0) += 1;
            }
            if votes.len() > 1 {
                disagreements += 1;
            }
            let leader = votes
                .into_iter()
                .max_by_key(|(_, count)| *count)
                .map(|(pubkey, _)| pubkey)
                .expect("at least one column");
            map.insert(start.saturating_add(i as u64), leader);
        }

        let agreement = Agreement {
            endpoints_queried: queried,
            endpoints_ok: columns.len(),
            slots: len_usize,
            slots_with_disagreement: disagreements,
        };
        Ok((map, agreement))
    }

    fn post<T: serde::de::DeserializeOwned>(&self, url: &str, body: String) -> Result<T> {
        let resp = self
            .agent
            .post(url)
            .set("Content-Type", "application/json")
            .send_string(&body)?;
        let text = resp.into_string()?;
        let parsed: RpcResponse<T> = serde_json::from_str(&text)?;
        if let Some(err) = parsed.error {
            return Err(format!("rpc error {}: {}", err.code, err.message).into());
        }
        parsed
            .result
            .ok_or_else(|| "rpc response missing result".into())
    }
}

#[derive(Deserialize)]
struct RpcResponse<T> {
    #[serde(default = "none")]
    result: Option<T>,
    #[serde(default)]
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

fn none<T>() -> Option<T> {
    None
}

fn parse_leaders(raw: &[String]) -> Result<Vec<Pubkey>> {
    raw.iter()
        .map(|s| {
            s.parse::<Pubkey>()
                .map_err(|e| format!("invalid leader identity {s:?}: {e}").into())
        })
        .collect()
}

fn normalize_url(s: String) -> String {
    if s.starts_with("http://") || s.starts_with("https://") {
        s
    } else {
        format!("http://{s}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_get_slot_result() {
        let resp: RpcResponse<Slot> =
            serde_json::from_str(r#"{"jsonrpc":"2.0","result":357111222,"id":1}"#).unwrap();
        assert!(resp.error.is_none());
        assert_eq!(resp.result, Some(357111222));
    }

    #[test]
    fn parses_get_slot_leaders_result() {
        let resp: RpcResponse<Vec<String>> = serde_json::from_str(
            r#"{"jsonrpc":"2.0","result":["11111111111111111111111111111111","Vote111111111111111111111111111111111111111"],"id":1}"#,
        )
        .unwrap();
        let leaders = parse_leaders(&resp.result.unwrap()).unwrap();
        assert_eq!(leaders.len(), 2);
        assert_eq!(leaders[0], Pubkey::default());
    }

    #[test]
    fn surfaces_rpc_error() {
        let resp: RpcResponse<Slot> = serde_json::from_str(
            r#"{"jsonrpc":"2.0","error":{"code":-32601,"message":"Method not found"},"id":1}"#,
        )
        .unwrap();
        assert!(resp.result.is_none());
        let err = resp.error.unwrap();
        assert_eq!(err.code, -32601);
        assert_eq!(err.message, "Method not found");
    }

    #[test]
    fn normalizes_bare_host_to_http() {
        assert_eq!(normalize_url("host:8899".into()), "http://host:8899");
        assert_eq!(
            normalize_url("http://host:8899".into()),
            "http://host:8899"
        );
    }
}
