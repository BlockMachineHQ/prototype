//! Hand-rolled JSON-RPC client (over `ureq` + `serde_json`, no tokio, no
//! rpc-client crate) for the three calls bootstrap needs: `getSlot` to find
//! the live tip and `getSlotLeaders` to build a `SlotPubkeys` map bracketing
//! it. `getSlotLeaders` returns the exact `slot -> leader-identity` mapping
//! that `verify_shreds` consumes — no stake math, no snapshot — which is why
//! an RPC-bootstrapped schedule is a legitimate sigverify root.
//!
//! Gossip advertises ~300 RPC addresses on mainnet but most are firewalled or
//! don't serve public RPC, so we parallel-probe them once (`retain_reachable`)
//! and keep only the responsive ones before doing any real work.

use std::collections::HashMap;
use std::time::Duration;

use bm_shred::SlotPubkeys;
use serde::Deserialize;
use solana_clock::Slot;
use solana_nohash_hasher::BuildNoHashHasher;
use solana_pubkey::Pubkey;

pub mod tip_tracker;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// `getSlotLeaders` caps `limit` at 5000 per call; wider windows are chunked.
const MAX_LEADERS_PER_CALL: u64 = 5000;

pub struct Rpc {
    agent: ureq::Agent,
    endpoints: Vec<String>,
}

/// Cross-peer agreement summary for a leader-map build.
#[derive(Debug, Default, Clone, Copy)]
pub struct Agreement {
    pub endpoints_queried: usize,
    pub endpoints_ok: usize,
    pub slots: usize,
    pub slots_with_disagreement: usize,
}

impl Rpc {
    pub fn new(endpoints: Vec<String>, request_timeout: Duration) -> Self {
        // Short connect timeout: a dead RPC port should fail fast during the
        // parallel reachability probe rather than parking a worker for seconds.
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(2))
            .timeout(request_timeout)
            .build();
        let endpoints = endpoints.into_iter().map(normalize_url).collect();
        Self { agent, endpoints }
    }

    pub fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    /// Parallel-probe every endpoint with `getSlot` and retain only those that
    /// answer (capped at `max_keep`). Most gossip-advertised RPC ports are
    /// unreachable, so this turns a ~300-entry list with a few live servers
    /// into a short all-live list — making the tip poll + leader refresh fast.
    pub fn retain_reachable(&mut self, max_keep: usize, workers: usize) {
        let endpoints = std::mem::take(&mut self.endpoints);
        let total = endpoints.len();
        let agent = &self.agent;

        let mut good: Vec<String> = std::thread::scope(|scope| {
            let (job_tx, job_rx) = crossbeam_channel::unbounded::<String>();
            let (res_tx, res_rx) = crossbeam_channel::unbounded::<String>();
            for url in endpoints {
                let _ = job_tx.send(url);
            }
            drop(job_tx);
            for _ in 0..workers.max(1) {
                let job_rx = job_rx.clone();
                let res_tx = res_tx.clone();
                scope.spawn(move || {
                    while let Ok(url) = job_rx.recv() {
                        if fetch_slot(agent, &url).is_ok() {
                            let _ = res_tx.send(url);
                        }
                    }
                });
            }
            drop(res_tx);
            res_rx.iter().collect()
        });

        good.truncate(max_keep);
        tracing::info!(
            reachable = good.len(),
            of = total,
            "pruned RPC endpoints to reachable set",
        );
        self.endpoints = good;
    }

    /// Current `processed` tip — sit as close to the live edge as possible.
    /// Tries endpoints in order; returns the first success.
    pub fn get_slot(&self) -> Result<Slot> {
        let mut last_err: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        for url in &self.endpoints {
            match fetch_slot(&self.agent, url) {
                Ok(slot) => return Ok(slot),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| "no RPC endpoints configured".into()))
    }

    /// `getVoteAccounts` → `(vote_pubkey → activated_stake, total_active_stake)`
    /// across both current and delinquent vote accounts. This is the live-cluster
    /// proxy for the snapshot manifest's frozen epoch vote stakes — stake only
    /// changes at epoch boundaries, so within an epoch it matches what fork choice
    /// would weight votes by. Used by the snapshot-free fork-probe to apply the
    /// real 52% duplicate-confirmation threshold; tries endpoints in order.
    pub fn get_vote_accounts(&self) -> Result<(HashMap<Pubkey, u64>, u64)> {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getVoteAccounts","params":[{"commitment":"finalized"}]}"#;
        let mut last_err: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        for url in &self.endpoints {
            match post::<VoteAccounts>(&self.agent, url, body.to_string()) {
                Ok(accounts) => {
                    let mut stakes: HashMap<Pubkey, u64> = HashMap::new();
                    let mut total = 0u64;
                    for acct in accounts.current.iter().chain(accounts.delinquent.iter()) {
                        match acct.vote_pubkey.parse::<Pubkey>() {
                            Ok(pk) => {
                                total = total.saturating_add(acct.activated_stake);
                                stakes.insert(pk, acct.activated_stake);
                            }
                            Err(e) => {
                                tracing::warn!(vote_pubkey = %acct.vote_pubkey, %e, "skip vote account")
                            }
                        }
                    }
                    return Ok((stakes, total));
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| "no RPC endpoints configured".into()))
    }

    /// Build a `SlotPubkeys` map for `[start, start + len)` by cross-checking up
    /// to `quorum` *reachable* endpoints (iterating past dead ones) and taking
    /// the per-slot majority leader. Disagreements are counted (a finding in
    /// their own right) but never fatal — one good peer is acceptable.
    pub fn build_slot_pubkeys(
        &self,
        start: Slot,
        len: u64,
        quorum: usize,
    ) -> Result<(SlotPubkeys, Agreement)> {
        let len_usize = len as usize;
        let want = quorum.max(1);

        let mut columns: Vec<Vec<Pubkey>> = Vec::new();
        let mut attempts = 0usize;
        for url in &self.endpoints {
            if columns.len() >= want {
                break;
            }
            attempts += 1;
            match fetch_leaders_full(&self.agent, url, start, len) {
                Ok(leaders) if leaders.len() == len_usize => columns.push(leaders),
                Ok(leaders) => tracing::warn!(
                    %url,
                    got = leaders.len(),
                    want = len_usize,
                    "getSlotLeaders returned wrong length; skipping endpoint",
                ),
                Err(e) => tracing::warn!(%url, %e, "getSlotLeaders failed; trying next endpoint"),
            }
        }

        if columns.is_empty() {
            return Err("no reachable RPC endpoint returned a usable leader schedule".into());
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
            endpoints_queried: attempts,
            endpoints_ok: columns.len(),
            slots: len_usize,
            slots_with_disagreement: disagreements,
        };
        Ok((map, agreement))
    }
}

fn fetch_slot(agent: &ureq::Agent, url: &str) -> Result<Slot> {
    let body =
        r#"{"jsonrpc":"2.0","id":1,"method":"getSlot","params":[{"commitment":"processed"}]}"#;
    post(agent, url, body.to_string())
}

/// `getSlotLeaders(start, limit)`: `result[i]` is the identity of `start + i`.
fn fetch_leaders(agent: &ureq::Agent, url: &str, start: Slot, limit: u64) -> Result<Vec<Pubkey>> {
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"getSlotLeaders","params":[{start},{limit}]}}"#
    );
    let raw: Vec<String> = post(agent, url, body)?;
    parse_leaders(&raw)
}

/// Full `[start, start + len)` leader list from one endpoint, chunked to
/// respect the 5000-per-call cap.
fn fetch_leaders_full(
    agent: &ureq::Agent,
    url: &str,
    start: Slot,
    len: u64,
) -> Result<Vec<Pubkey>> {
    let mut out = Vec::with_capacity(len as usize);
    let mut slot = start;
    let mut remaining = len;
    while remaining > 0 {
        let chunk = remaining.min(MAX_LEADERS_PER_CALL);
        let mut leaders = fetch_leaders(agent, url, slot, chunk)?;
        out.append(&mut leaders);
        slot = slot.saturating_add(chunk);
        remaining -= chunk;
    }
    Ok(out)
}

fn post<T: serde::de::DeserializeOwned>(agent: &ureq::Agent, url: &str, body: String) -> Result<T> {
    let resp = agent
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

#[derive(Deserialize)]
struct RpcResponse<T> {
    // A missing `result`/`error` key deserializes to `None` (serde treats absent
    // `Option` fields as `None`), so no explicit default is needed.
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

/// `getVoteAccounts` result: vote accounts split into actively-voting `current`
/// and `delinquent`. Both hold real activated stake for the epoch, so fork-choice
/// weighting must sum across both.
#[derive(Deserialize)]
struct VoteAccounts {
    current: Vec<VoteAccountInfo>,
    delinquent: Vec<VoteAccountInfo>,
}

#[derive(Deserialize)]
struct VoteAccountInfo {
    #[serde(rename = "votePubkey")]
    vote_pubkey: String,
    #[serde(rename = "activatedStake")]
    activated_stake: u64,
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
        assert_eq!(normalize_url("http://host:8899".into()), "http://host:8899");
    }
}
