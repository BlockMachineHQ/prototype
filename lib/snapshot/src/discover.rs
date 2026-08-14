use crate::{
    QualifiedSnapshot, QualifiedSource, ShortProbe, SnapshotPair, SnapshotPeer, SnapshotPolicy,
    fetch,
};
use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};

const DISCOVERY_PARALLELISM: usize = 16;
const DISCOVERY_BATCH: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InventoryMatch {
    pub peer: SnapshotPeer,
    pub full: FullSnapshotName,
    pub incremental: IncrementalSnapshotName,
}

#[derive(Clone, Debug, Default)]
pub struct InventorySnapshot {
    pub observed_peers: usize,
    pub matches: Vec<InventoryMatch>,
    pub pairs: Vec<SnapshotPair>,
}

struct PeerState {
    last_alias_attempt: Instant,
    last_observed: Instant,
    identity: Option<InventoryMatch>,
}

#[derive(Default)]
struct SeekStats {
    short_probed: usize,
    sustained_probed: usize,
    qualified: usize,
    fastest_kbps: u64,
    best_projected: Option<Duration>,
}

struct QualificationRound {
    result: Option<QualifiedSnapshot>,
    attempted: Vec<(SnapshotPeer, String)>,
    short_probed: usize,
    sustained_probed: usize,
    qualified: usize,
    fastest_kbps: u64,
    best_projected: Option<Duration>,
}

/// Refreshable snapshot metadata inventory. New peers are admitted immediately;
/// known aliases and exact-archive speed failures are retried only after their
/// independent policy cooldowns.
#[derive(Default)]
pub struct SnapshotInventory {
    peers: HashMap<SnapshotPeer, PeerState>,
    qualification_attempts: HashMap<(SnapshotPeer, String), Instant>,
}

impl SnapshotInventory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Refresh due aliases from an arbitrary caller-provided peer set and return
    /// a point-in-time inventory. A changed alias replaces the old identity, so
    /// full and incremental rollovers are observed during a long-running scan.
    pub fn scan(
        &mut self,
        peers: impl IntoIterator<Item = SnapshotPeer>,
        policy: &SnapshotPolicy,
    ) -> InventorySnapshot {
        self.scan_inner(peers, policy, None)
    }

    pub fn scan_interruptible(
        &mut self,
        peers: impl IntoIterator<Item = SnapshotPeer>,
        policy: &SnapshotPolicy,
        exit: &AtomicBool,
    ) -> InventorySnapshot {
        self.scan_inner(peers, policy, Some(exit))
    }

    fn scan_inner(
        &mut self,
        peers: impl IntoIterator<Item = SnapshotPeer>,
        policy: &SnapshotPolicy,
        exit: Option<&AtomicBool>,
    ) -> InventorySnapshot {
        let now = Instant::now();
        let mut due = Vec::new();
        for peer in peers {
            match self.peers.get_mut(&peer) {
                None => due.push(peer),
                Some(state) => {
                    state.last_observed = now;
                    if cooldown_elapsed(
                        state.last_alias_attempt,
                        now,
                        policy.alias_refresh_interval,
                    ) {
                        due.push(peer);
                    }
                }
            }
        }
        self.peers
            .retain(|_, state| !cooldown_elapsed(state.last_observed, now, policy.peer_retention));
        due.truncate(DISCOVERY_BATCH);
        let agent = policy.agent();
        let results = probe_sources(&agent, due.clone(), exit);
        let mut by_peer: HashMap<_, _> = results
            .into_iter()
            .map(|result| (result.peer.clone(), result))
            .collect();
        for peer in due {
            let old_identity = self
                .peers
                .get(&peer)
                .and_then(|state| state.identity.clone());
            // Preserve a known-good identity across a transient failed refresh.
            let identity = by_peer.remove(&peer).or_else(|| old_identity.clone());
            if let Some(old) = old_identity.as_ref()
                && identity.as_ref() != Some(old)
            {
                tracing::info!(source = %peer, old_full = old.full.slot, old_incremental = old.incremental.slot, new = ?identity.as_ref().map(|value| (value.full.slot, value.incremental.slot)), "snapshot aliases changed");
            }
            self.peers.insert(
                peer,
                PeerState {
                    last_alias_attempt: now,
                    last_observed: now,
                    identity,
                },
            );
        }
        self.qualification_attempts.retain(|(peer, filename), _| {
            self.peers
                .get(peer)
                .and_then(|state| state.identity.as_ref())
                .is_some_and(|identity| identity.full.filename() == *filename)
        });
        self.snapshot()
    }

    pub fn snapshot(&self) -> InventorySnapshot {
        let matches: Vec<_> = self
            .peers
            .values()
            .filter_map(|state| state.identity.clone())
            .collect();
        InventorySnapshot {
            observed_peers: self.peers.len(),
            pairs: pair_buckets(&matches),
            matches,
        }
    }

    /// Qualify full archives from the current inventory. Candidates are grouped
    /// into relative freshness bands; only the freshest band with probe results
    /// participates, then speed is primary. This bounds staleness preference
    /// without imposing any cluster-tip or absolute slot-gap eligibility gate.
    pub fn qualify_current(&mut self, policy: &SnapshotPolicy) -> Option<QualifiedSnapshot> {
        self.qualify_round(policy, None).result
    }

    pub fn qualify_current_interruptible(
        &mut self,
        policy: &SnapshotPolicy,
        exit: &AtomicBool,
    ) -> Option<QualifiedSnapshot> {
        self.qualify_round(policy, Some(exit)).result
    }

    fn qualify_round(
        &mut self,
        policy: &SnapshotPolicy,
        exit: Option<&AtomicBool>,
    ) -> QualificationRound {
        let inventory = self.snapshot();
        let now = Instant::now();
        let mut measured = Vec::<(SnapshotPair, ShortProbe)>::new();
        for pair in inventory.pairs {
            let filename = pair.full_filename();
            let due: Vec<_> = pair
                .peers
                .iter()
                .filter(|peer| {
                    self.qualification_attempts
                        .get(&((*peer).clone(), filename.clone()))
                        .is_none_or(|attempt| {
                            cooldown_elapsed(*attempt, now, policy.qualification_retry_interval)
                        })
                })
                .cloned()
                .collect();
            measured.extend(
                exit.map_or_else(
                    || fetch::short_probe_sources(&due, &filename, policy),
                    |exit| fetch::short_probe_sources_interruptible(&due, &filename, policy, exit),
                )
                .into_iter()
                .map(|probe| (pair.clone(), probe)),
            );
        }
        let round = qualify_measurements(measured, policy, exit);
        for attempted in &round.attempted {
            self.qualification_attempts
                .insert(attempted.clone(), Instant::now());
        }
        round
    }

    pub fn seek(
        &mut self,
        gossip_table: Option<&GossipTable>,
        configured: &[SnapshotPeer],
        policy: &SnapshotPolicy,
    ) -> anyhow::Result<QualifiedSnapshot> {
        validate_policy(policy)?;
        let deadline = Instant::now() + policy.seek_timeout;
        let mut stats = SeekStats::default();
        loop {
            let mut peers = configured.to_vec();
            if let Some(gossip) = gossip_table {
                peers.extend(gossip.all_peers().iter().filter_map(|(peer, _)| {
                    peer.rpc().map(|addr| SnapshotPeer::Gossip {
                        pubkey: *peer.pubkey(),
                        addr,
                    })
                }));
            }
            let inventory = self.scan(peers, policy);
            let round = self.qualify_round(policy, None);
            stats.short_probed += round.short_probed;
            stats.sustained_probed += round.sustained_probed;
            stats.qualified += round.qualified;
            stats.fastest_kbps = stats.fastest_kbps.max(round.fastest_kbps);
            stats.best_projected = match (stats.best_projected, round.best_projected) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if let Some(qualified) = round.result {
                return Ok(qualified);
            }

            let now = Instant::now();
            if now >= deadline {
                anyhow::bail!(
                    "snapshot seek expired after {:?}: observed_peers={} inventory_matches={} pairs={} short_probed={} sustained_probed={} qualified={} fastest_KBps={} best_projected={:?}; maximum projected download remains {:?}",
                    policy.seek_timeout,
                    inventory.observed_peers,
                    inventory.matches.len(),
                    inventory.pairs.len(),
                    stats.short_probed,
                    stats.sustained_probed,
                    stats.qualified,
                    stats.fastest_kbps,
                    stats.best_projected,
                    policy.max_download_duration,
                );
            }
            tracing::info!(
                observed = inventory.observed_peers,
                matches = inventory.matches.len(),
                pairs = inventory.pairs.len(),
                remaining_secs = deadline.saturating_duration_since(now).as_secs(),
                "seeking a qualified snapshot source"
            );
            thread::sleep(
                policy
                    .seek_poll_interval
                    .min(deadline.saturating_duration_since(now)),
            );
        }
    }
}

fn validate_policy(policy: &SnapshotPolicy) -> anyhow::Result<()> {
    anyhow::ensure!(
        !policy.seek_timeout.is_zero(),
        "snapshot seek timeout must be greater than zero"
    );
    anyhow::ensure!(
        !policy.max_download_duration.is_zero(),
        "maximum snapshot download duration must be greater than zero"
    );
    anyhow::ensure!(
        policy.freshness_band_slots > 0,
        "freshness band must be greater than zero"
    );
    anyhow::ensure!(
        policy.finalist_count > 0,
        "finalist count must be greater than zero"
    );
    Ok(())
}

fn cooldown_elapsed(last: Instant, now: Instant, cooldown: Duration) -> bool {
    now.saturating_duration_since(last) >= cooldown
}

fn qualify_measurements(
    mut measured: Vec<(SnapshotPair, ShortProbe)>,
    policy: &SnapshotPolicy,
    exit: Option<&AtomicBool>,
) -> QualificationRound {
    let short_probed = measured.len();
    let fastest_kbps = measured
        .iter()
        .map(|(_, probe)| probe.kbps)
        .max()
        .unwrap_or(0);
    let best_projected = measured
        .iter()
        .map(|(_, probe)| probe.projected_duration)
        .min();
    let Some(freshest) = measured.iter().map(|(pair, _)| pair.incremental_slot).max() else {
        return QualificationRound {
            result: None,
            attempted: Vec::new(),
            short_probed,
            sustained_probed: 0,
            qualified: 0,
            fastest_kbps,
            best_projected,
        };
    };
    let best_band = measured
        .iter()
        .map(|(pair, _)| {
            freshest.saturating_sub(pair.incremental_slot) / policy.freshness_band_slots
        })
        .min()
        .expect("measurements are non-empty");
    measured.retain(|(pair, _)| {
        freshest.saturating_sub(pair.incremental_slot) / policy.freshness_band_slots == best_band
    });
    measured.sort_by_key(|(_, probe)| std::cmp::Reverse(probe.kbps));

    let mut qualified = Vec::new();
    let finalists: Vec<_> = measured.into_iter().take(policy.finalist_count).collect();
    let sustained_probed = finalists.len();
    let attempted = finalists
        .iter()
        .map(|(_, probe)| (probe.peer.clone(), probe.filename.clone()))
        .collect();
    for (pair, probe) in finalists {
        let result = exit.map_or_else(
            || fetch::sustain_qualify(&probe, policy),
            |exit| fetch::sustain_qualify_interruptible(&probe, policy, exit),
        );
        match result {
            Ok(source) => qualified.push((pair, source)),
            Err(error) => {
                tracing::info!(source = %probe.peer, %error, "sustained snapshot finalist rejected")
            }
        }
    }
    let qualified_count = qualified.len();
    qualified.sort_by_key(|(_, source)| std::cmp::Reverse(source.kbps));
    let Some((pair, _)) = qualified.first().cloned() else {
        return QualificationRound {
            result: None,
            attempted,
            short_probed,
            sustained_probed,
            qualified: 0,
            fastest_kbps,
            best_projected,
        };
    };
    let full_sources = qualified
        .into_iter()
        .filter_map(|(candidate, source)| {
            (candidate.full_slot == pair.full_slot && candidate.full_hash == pair.full_hash)
                .then_some(source)
        })
        .collect();
    QualificationRound {
        result: Some(QualifiedSnapshot { pair, full_sources }),
        attempted,
        short_probed,
        sustained_probed,
        qualified: qualified_count,
        fastest_kbps,
        best_projected,
    }
}

fn probe_sources(
    agent: &ureq::Agent,
    candidates: Vec<SnapshotPeer>,
    exit: Option<&AtomicBool>,
) -> Vec<InventoryMatch> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<SnapshotPeer>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<InventoryMatch>();
    thread::scope(|scope| {
        for i in 0..DISCOVERY_PARALLELISM {
            let agent = &agent;
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            thread::Builder::new()
                .name(format!("bm-snap-alias-{i:02}"))
                .spawn_scoped(scope, move || {
                    while let Ok(peer) = job_rx.recv() {
                        if exit.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed))
                        {
                            break;
                        }
                        if let Some(result) = probe_peer(agent, peer) {
                            let _ = res_tx.send(result);
                        }
                    }
                })
                .expect("spawn snapshot alias probe");
        }
        drop(res_tx);
        for candidate in candidates {
            if exit.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed)) {
                break;
            }
            let _ = job_tx.send(candidate);
        }
        drop(job_tx);
        res_rx.iter().collect()
    })
}

/// Resolve and qualify the freshest compatible incremental from a supplied peer
/// set. Freshness selects identity; speed selects within the exact identity.
pub fn qualify_freshest_incremental(
    peers: &[SnapshotPeer],
    full_slot: Slot,
    policy: &SnapshotPolicy,
) -> anyhow::Result<QualifiedIncremental> {
    let agent = policy.agent();
    let buckets = resolve_latest_incremental(&agent, peers, full_slot);
    for (name, bucket_peers) in buckets {
        let filename = name.filename();
        let short = fetch::short_probe_sources(&bucket_peers, &filename, policy);
        let mut sources = Vec::new();
        for finalist in short.into_iter().take(policy.finalist_count) {
            if let Ok(source) = fetch::sustain_qualify(&finalist, policy) {
                sources.push(source);
            }
        }
        if !sources.is_empty() {
            sources.sort_by_key(|source| std::cmp::Reverse(source.kbps));
            return Ok(QualifiedIncremental { name, sources });
        }
    }
    anyhow::bail!("no qualified incremental extends full slot {full_slot}")
}

/// Qualify the originally discovered exact incremental identity without
/// consulting aliases. Used when aliases have rolled to a different full base
/// while the caller was downloading the discovered full archive.
pub fn qualify_exact_incremental(
    peers: &[SnapshotPeer],
    name: IncrementalSnapshotName,
    policy: &SnapshotPolicy,
) -> anyhow::Result<QualifiedIncremental> {
    let filename = name.filename();
    let short = fetch::short_probe_sources(peers, &filename, policy);
    let mut sources = Vec::new();
    for finalist in short.into_iter().take(policy.finalist_count) {
        if let Ok(source) = fetch::sustain_qualify(&finalist, policy) {
            sources.push(source);
        }
    }
    anyhow::ensure!(
        !sources.is_empty(),
        "no source serves qualified exact {filename}"
    );
    sources.sort_by_key(|source| std::cmp::Reverse(source.kbps));
    Ok(QualifiedIncremental { name, sources })
}

#[derive(Clone, Debug)]
pub struct QualifiedIncremental {
    pub name: IncrementalSnapshotName,
    pub sources: Vec<QualifiedSource>,
}

type IncrementalBucket = (IncrementalSnapshotName, Vec<SnapshotPeer>);

fn resolve_latest_incremental(
    agent: &ureq::Agent,
    peers: &[SnapshotPeer],
    full_slot: Slot,
) -> Vec<IncrementalBucket> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<SnapshotPeer>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<IncrementalBucket>();
    let results = thread::scope(|scope| {
        for i in 0..DISCOVERY_PARALLELISM {
            let agent = &agent;
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            thread::Builder::new()
                .name(format!("bm-snap-reincr-{i:02}"))
                .spawn_scoped(scope, move || {
                    while let Ok(peer) = job_rx.recv() {
                        let name =
                            resolve_snapshot_name(agent, &peer, SnapshotPeer::INCREMENTAL_ALIAS)
                                .as_deref()
                                .and_then(parse_incremental_snapshot_name);
                        if let Some(name) = name
                            && name.base_slot == full_slot
                        {
                            let _ = res_tx.send((name, vec![peer]));
                        }
                    }
                })
                .expect("spawn incremental alias probe");
        }
        drop(res_tx);
        for peer in peers {
            let _ = job_tx.send(peer.clone());
        }
        drop(job_tx);
        res_rx.iter().collect::<Vec<_>>()
    });
    let mut buckets: HashMap<(Slot, Hash), IncrementalBucket> = HashMap::new();
    for (name, peers) in results {
        buckets
            .entry((name.slot, name.hash))
            .or_insert_with(|| (name, Vec::new()))
            .1
            .extend(peers);
    }
    let mut out: Vec<_> = buckets.into_values().collect();
    out.sort_by_key(|bucket| std::cmp::Reverse(bucket.0.slot));
    out
}

fn pair_buckets(results: &[InventoryMatch]) -> Vec<SnapshotPair> {
    let mut buckets: HashMap<PairKey, Vec<SnapshotPeer>> = HashMap::new();
    for result in results {
        buckets
            .entry(PairKey {
                full_slot: result.full.slot,
                full_hash: result.full.hash,
                incremental_slot: result.incremental.slot,
                incremental_hash: result.incremental.hash,
            })
            .or_default()
            .push(result.peer.clone());
    }
    let mut pairs: Vec<_> = buckets
        .into_iter()
        .map(|(key, peers)| SnapshotPair {
            full_slot: key.full_slot,
            full_hash: key.full_hash,
            incremental_slot: key.incremental_slot,
            incremental_hash: key.incremental_hash,
            peers,
        })
        .collect();
    pairs.sort_by_key(|pair| std::cmp::Reverse(pair.incremental_slot));
    pairs
}

fn probe_peer(agent: &ureq::Agent, peer: SnapshotPeer) -> Option<InventoryMatch> {
    let full = resolve_snapshot_name(agent, &peer, SnapshotPeer::FULL_ALIAS)
        .as_deref()
        .and_then(parse_full_snapshot_name)?;
    let incremental = resolve_snapshot_name(agent, &peer, SnapshotPeer::INCREMENTAL_ALIAS)
        .as_deref()
        .and_then(parse_incremental_snapshot_name)?;
    (incremental.base_slot == full.slot).then_some(InventoryMatch {
        peer,
        full,
        incremental,
    })
}

fn resolve_snapshot_name(
    agent: &ureq::Agent,
    peer: &SnapshotPeer,
    endpoint: &str,
) -> Option<String> {
    let response = agent.head(&peer.url(endpoint)).call().ok()?;
    (response.status() == 200)
        .then(|| response.get_url().rsplit('/').next().map(str::to_owned))
        .flatten()
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PairKey {
    full_slot: Slot,
    full_hash: Hash,
    incremental_slot: Slot,
    incremental_hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FullSnapshotName {
    pub slot: Slot,
    pub hash: Hash,
}

impl FullSnapshotName {
    pub fn filename(self) -> String {
        format!("snapshot-{}-{}.tar.zst", self.slot, self.hash)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IncrementalSnapshotName {
    pub base_slot: Slot,
    pub slot: Slot,
    pub hash: Hash,
}

impl IncrementalSnapshotName {
    pub fn filename(self) -> String {
        format!(
            "incremental-snapshot-{}-{}-{}.tar.zst",
            self.base_slot, self.slot, self.hash
        )
    }
}

pub fn parse_full_snapshot_name(name: &str) -> Option<FullSnapshotName> {
    let name = name.strip_suffix(".tar.zst")?.strip_prefix("snapshot-")?;
    let (slot, hash) = name.split_once('-')?;
    Some(FullSnapshotName {
        slot: slot.parse().ok()?,
        hash: parse_hash(hash)?,
    })
}

pub fn parse_incremental_snapshot_name(name: &str) -> Option<IncrementalSnapshotName> {
    let name = name
        .strip_suffix(".tar.zst")?
        .strip_prefix("incremental-snapshot-")?;
    let (base_slot, rest) = name.split_once('-')?;
    let (slot, hash) = rest.split_once('-')?;
    Some(IncrementalSnapshotName {
        base_slot: base_slot.parse().ok()?,
        slot: slot.parse().ok()?,
        hash: parse_hash(hash)?,
    })
}

fn parse_hash(value: &str) -> Option<Hash> {
    Some(Hash::from(
        <[u8; 32]>::try_from(bs58::decode(value).into_vec().ok()?).ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measured(pair_slot: Slot, kbps: u64) -> (SnapshotPair, ShortProbe) {
        let hash = Hash::new_unique();
        let peer = SnapshotPeer::base_url(format!("https://p{pair_slot}.example")).unwrap();
        (
            SnapshotPair {
                full_slot: pair_slot - 1,
                full_hash: hash,
                incremental_slot: pair_slot,
                incremental_hash: hash,
                peers: vec![peer.clone()],
            },
            ShortProbe {
                peer,
                filename: "x".into(),
                content_length: 1,
                kbps,
                projected_duration: Duration::from_secs(1),
            },
        )
    }

    #[test]
    fn freshness_band_keeps_slightly_older_fast_candidate() {
        let policy = SnapshotPolicy {
            freshness_band_slots: 2_000,
            ..SnapshotPolicy::default()
        };
        let mut values = vec![measured(10_000, 100), measured(9_000, 1_000)];
        let freshest = values
            .iter()
            .map(|(pair, _)| pair.incremental_slot)
            .max()
            .unwrap();
        let best_band = values
            .iter()
            .map(|(pair, _)| {
                freshest.saturating_sub(pair.incremental_slot) / policy.freshness_band_slots
            })
            .min()
            .unwrap();
        values.retain(|(pair, _)| {
            freshest.saturating_sub(pair.incremental_slot) / policy.freshness_band_slots
                == best_band
        });
        values.sort_by_key(|(_, probe)| std::cmp::Reverse(probe.kbps));
        assert_eq!(values[0].0.incremental_slot, 9_000);
    }

    #[test]
    fn materially_older_candidate_falls_out_of_freshest_band() {
        let band: Slot = 2_000;
        let freshest: Slot = 10_000;
        assert_eq!(freshest.saturating_sub(7_999) / band, 1);
        assert_eq!(freshest.saturating_sub(8_001) / band, 0);
    }

    #[test]
    fn public_names_round_trip() {
        let full = FullSnapshotName {
            slot: 42,
            hash: Hash::new_unique(),
        };
        assert_eq!(parse_full_snapshot_name(&full.filename()), Some(full));
        let incremental = IncrementalSnapshotName {
            base_slot: 42,
            slot: 43,
            hash: Hash::new_unique(),
        };
        assert_eq!(
            parse_incremental_snapshot_name(&incremental.filename()),
            Some(incremental)
        );
    }

    #[test]
    fn cooldown_boundary_is_inclusive() {
        let last = Instant::now();
        assert!(!cooldown_elapsed(
            last,
            last + Duration::from_secs(59),
            Duration::from_secs(60)
        ));
        assert!(cooldown_elapsed(
            last,
            last + Duration::from_secs(60),
            Duration::from_secs(60)
        ));
    }

    #[test]
    fn replacing_identity_removes_rolled_pair() {
        let peer = SnapshotPeer::base_url("https://snap.example").unwrap();
        let old_hash = Hash::new_unique();
        let new_hash = Hash::new_unique();
        let old = InventoryMatch {
            peer: peer.clone(),
            full: FullSnapshotName {
                slot: 10,
                hash: old_hash,
            },
            incremental: IncrementalSnapshotName {
                base_slot: 10,
                slot: 11,
                hash: old_hash,
            },
        };
        let new = InventoryMatch {
            peer,
            full: FullSnapshotName {
                slot: 20,
                hash: new_hash,
            },
            incremental: IncrementalSnapshotName {
                base_slot: 20,
                slot: 21,
                hash: new_hash,
            },
        };
        assert_eq!(pair_buckets(&[old])[0].full_slot, 10);
        let pairs = pair_buckets(&[new]);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].full_slot, 20);
    }
}
