use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::gauge;
use solana_clock::Slot;
use solana_gossip::cluster_info::ClusterInfo;
use solana_gossip::crds::Cursor;
use solana_pubkey::Pubkey;
use solana_vote::vote_parser;

use crate::metrics::{TIP_RECENT_VOTERS, TIP_SLOT, TIP_SUPPORT_STAKE_FRACTION, TIP_SUPPORT_VOTERS};

/// Drain cadence for the CRDS vote table — agave's gossip-consumer tick
/// (`GOSSIP_SLEEP_MILLIS = 100`, `gossip/src/cluster_info.rs:99`, the cadence
/// `ClusterInfoVoteListener::recv_loop` polls `get_votes` at). Was 5 s, which
/// left the tip up to ~12 slots stale between samples.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const SLEEP_SLICE: Duration = Duration::from_millis(250);
const VOTER_TTL: Duration = Duration::from_secs(30);
const MIN_TIP_VOTERS: usize = 2;
const TIP_STAKE_FRACTION: f64 = 0.02;
const MAX_TIP_SLOTS_PER_SEC: f64 = 10.0;

#[derive(Clone, Copy)]
struct VoterTip {
    slot: Slot,
    seen: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct TipEstimate {
    slot: Slot,
    support_voters: usize,
    support_stake_fraction: f64,
}

pub fn spawn(
    cluster_info: Arc<ClusterInfo>,
    stakes: HashMap<Pubkey, u64>,
    total_stake: u64,
    tip_out: Arc<AtomicU64>,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmTipGossip".into())
        .spawn(move || run(cluster_info, stakes, total_stake, tip_out, exit))
        .expect("spawn gossip tip sampler")
}

fn run(
    cluster_info: Arc<ClusterInfo>,
    stakes: HashMap<Pubkey, u64>,
    total_stake: u64,
    tip_out: Arc<AtomicU64>,
    exit: Arc<AtomicBool>,
) {
    let mut cursor = Cursor::default();
    let mut voters: HashMap<Pubkey, VoterTip> = HashMap::with_capacity(stakes.len().max(1024));
    let mut last_tick = Instant::now();

    if total_stake == 0 || stakes.is_empty() {
        tracing::warn!(
            "gossip tip sampler has no frozen stake map; using unweighted two-voter tip estimate"
        );
    }
    tracing::info!(
        poll_ms = POLL_INTERVAL.as_millis() as u64,
        voter_ttl_secs = VOTER_TTL.as_secs(),
        min_voters = MIN_TIP_VOTERS,
        stake_fraction = TIP_STAKE_FRACTION,
        total_stake,
        "gossip vote tip sampler started",
    );

    while !exit.load(Ordering::Relaxed) {
        let now = Instant::now();
        let votes = cluster_info.get_votes(&mut cursor);
        let mut parsed_votes = 0usize;

        for tx in votes {
            let Some((vote_pubkey, vote, _switch_proof, _signature)) =
                vote_parser::parse_vote_transaction(&tx)
            else {
                continue;
            };
            let Some(slot) = vote.last_voted_slot() else {
                continue;
            };
            parsed_votes += 1;

            voters
                .entry(vote_pubkey)
                .and_modify(|tip| {
                    tip.slot = tip.slot.max(slot);
                    tip.seen = now;
                })
                .or_insert(VoterTip { slot, seen: now });
        }

        voters.retain(|_, tip| now.duration_since(tip.seen) <= VOTER_TTL);
        gauge!(TIP_RECENT_VOTERS).set(voters.len() as f64);

        if let Some(estimate) = estimate_tip(&voters, &stakes, total_stake) {
            let prev = tip_out.load(Ordering::Relaxed);
            let candidate = clamp_tip_advance(prev, estimate.slot, now.duration_since(last_tick));
            let published = publish_tip(&tip_out, candidate);
            gauge!(TIP_SLOT).set(published as f64);
            gauge!(TIP_SUPPORT_VOTERS).set(estimate.support_voters as f64);
            gauge!(TIP_SUPPORT_STAKE_FRACTION).set(estimate.support_stake_fraction);

            tracing::debug!(
                parsed_votes,
                recent_voters = voters.len(),
                estimate_slot = estimate.slot,
                published_tip = published,
                support_voters = estimate.support_voters,
                support_stake_fraction = estimate.support_stake_fraction,
                "gossip vote tip sample",
            );
        } else {
            gauge!(TIP_SUPPORT_VOTERS).set(0.0);
            gauge!(TIP_SUPPORT_STAKE_FRACTION).set(0.0);
            tracing::debug!(
                parsed_votes,
                recent_voters = voters.len(),
                "gossip vote tip sample had insufficient support",
            );
        }

        last_tick = now;
        sleep_interruptible(POLL_INTERVAL, &exit);
    }
}

fn estimate_tip(
    voters: &HashMap<Pubkey, VoterTip>,
    stakes: &HashMap<Pubkey, u64>,
    total_stake: u64,
) -> Option<TipEstimate> {
    let mut rows: Vec<(Slot, u64)> = voters
        .iter()
        .map(|(vote_pubkey, tip)| (tip.slot, stakes.get(vote_pubkey).copied().unwrap_or(0)))
        .collect();
    rows.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));

    let weighted = total_stake > 0 && !stakes.is_empty();
    let threshold_stake = ((total_stake as f64 * TIP_STAKE_FRACTION) as u64).max(1);
    let mut support_voters = 0usize;
    let mut support_stake = 0u64;

    for (slot, stake) in rows {
        support_voters += 1;
        support_stake = support_stake.saturating_add(stake);

        let enough_voters = support_voters >= MIN_TIP_VOTERS;
        let enough_stake = !weighted || support_stake >= threshold_stake;
        if enough_voters && enough_stake {
            let support_stake_fraction = if weighted {
                support_stake as f64 / total_stake as f64
            } else {
                0.0
            };
            return Some(TipEstimate {
                slot,
                support_voters,
                support_stake_fraction,
            });
        }
    }

    None
}

/// Rate-limit forward tip movement to `MAX_TIP_SLOTS_PER_SEC` (4× mainnet's
/// ~2.5 slots/s — headroom, not lag), floored at 1 slot per tick so the tip can
/// always creep. The first publish (previous == 0) bypasses the clamp. Purely
/// elapsed-proportional: the old flat +32-slot per-tick margin was sized for 5 s
/// ticks and would have allowed ~330 slots/s at the 100 ms cadence, gutting the
/// outlier clamp `estimate_tip`'s support filter relies on.
fn clamp_tip_advance(previous: Slot, candidate: Slot, elapsed: Duration) -> Slot {
    if previous == 0 || candidate <= previous {
        return candidate;
    }
    let allowed = ((elapsed.as_secs_f64() * MAX_TIP_SLOTS_PER_SEC) as Slot).max(1);
    candidate.min(previous.saturating_add(allowed))
}

fn publish_tip(tip_out: &AtomicU64, candidate: Slot) -> Slot {
    let old = tip_out.fetch_max(candidate, Ordering::Relaxed);
    old.max(candidate)
}

/// Sliced sleep that wakes early on `exit`. Shared with the gossip vote
/// listener (same 100 ms tick discipline).
pub(crate) fn sleep_interruptible(duration: Duration, exit: &AtomicBool) {
    let start = Instant::now();
    while start.elapsed() < duration && !exit.load(Ordering::Relaxed) {
        std::thread::sleep(SLEEP_SLICE.min(duration.saturating_sub(start.elapsed())));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    fn voter(slot: Slot) -> VoterTip {
        VoterTip {
            slot,
            seen: Instant::now(),
        }
    }

    #[test]
    fn rejects_single_high_outlier() {
        let mut stakes = HashMap::new();
        stakes.insert(pk(1), 10);
        stakes.insert(pk(2), 15);
        stakes.insert(pk(3), 10);
        let total_stake = 1_000;

        let mut voters = HashMap::new();
        voters.insert(pk(1), voter(999));
        voters.insert(pk(2), voter(100));
        voters.insert(pk(3), voter(100));

        let estimate = estimate_tip(&voters, &stakes, total_stake).unwrap();
        assert_eq!(estimate.slot, 100);
        assert_eq!(estimate.support_voters, 2);
    }

    #[test]
    fn requires_two_voters_even_when_one_crosses_stake_threshold() {
        let mut stakes = HashMap::new();
        stakes.insert(pk(1), 100);
        stakes.insert(pk(2), 1);
        let total_stake = 1_000;

        let mut voters = HashMap::new();
        voters.insert(pk(1), voter(999));
        voters.insert(pk(2), voter(100));

        let estimate = estimate_tip(&voters, &stakes, total_stake).unwrap();
        assert_eq!(estimate.slot, 100);
        assert_eq!(estimate.support_voters, 2);
    }

    #[test]
    fn unweighted_fallback_uses_second_highest_vote() {
        let stakes = HashMap::new();
        let mut voters = HashMap::new();
        voters.insert(pk(1), voter(300));
        voters.insert(pk(2), voter(200));
        voters.insert(pk(3), voter(199));

        let estimate = estimate_tip(&voters, &stakes, 0).unwrap();
        assert_eq!(estimate.slot, 200);
        assert_eq!(estimate.support_voters, 2);
        assert_eq!(estimate.support_stake_fraction, 0.0);
    }

    #[test]
    fn clamps_only_after_first_publish() {
        assert_eq!(clamp_tip_advance(0, 10_000, Duration::from_secs(5)), 10_000);
        assert_eq!(clamp_tip_advance(100, 10_000, Duration::from_secs(5)), 150);
    }

    #[test]
    fn clamp_at_poll_cadence_allows_normal_slot_rate() {
        // 100 ms tick: allowed = 1 slot (10 slots/s), floored at 1 — mainnet's
        // ~2.5 slots/s (a candidate +1 per tick most ticks) passes unclamped,
        // while a spoofed +10k jump crawls at the capped rate.
        assert_eq!(clamp_tip_advance(100, 101, Duration::from_millis(100)), 101);
        assert_eq!(
            clamp_tip_advance(100, 10_000, Duration::from_millis(100)),
            101
        );
        // Backward/equal candidates pass through untouched (publish_tip's
        // fetch_max keeps the atomic monotone).
        assert_eq!(clamp_tip_advance(100, 100, Duration::from_millis(100)), 100);
    }
}
