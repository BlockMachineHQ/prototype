//! Shared synthetic fixtures driving both vendored pinned-Agave modules and
//! bm's re-implemented ports with identical inputs (algorithm tier).
//!
//! A fixture declares a fork topology (`banks`), a stake table (`stakes` +
//! `total_stake`), and an ordered vote stream (`votes`). Voters are strings
//! `"v0"`, `"v1"`, ... mapped to `Pubkey::new_from_array([i; 32])`; block
//! versions are small integers mapped to `Hash::new_from_array([h; 32])`,
//! so one slot may appear with two hashes (a conflicting version) — a shape
//! bm's slot-keyed port cannot represent, which those fixtures mark with
//! `"bm_skip": true` (asserted as the documented P0-10 divergence, never
//! silently ignored).
//!
//! The runner replays the vote stream one vote at a time through both
//! engines — bm's [`bm_shred::fork_choice::ForkChoice`] one vote per call,
//! and the vendored
//! [`HeaviestSubtreeForkChoice`](crate::vendored::heaviest_subtree_fork_choice::HeaviestSubtreeForkChoice)
//! with single-item `add_votes` batches (its upstream batch API panics on
//! duplicate voters within one batch; per-vote calls match bm's granularity)
//! — and after every step asserts `stake_voted_subtree` equality between the
//! engines for every slot (unless the fixture opts out), then checks the
//! explicit final expectations.

use std::collections::{BTreeMap, HashMap};

use serde::Deserialize;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::vendored::heaviest_subtree_fork_choice::HeaviestSubtreeForkChoice;

pub fn voter_pk(name: &str) -> Pubkey {
    let i: u8 = name
        .strip_prefix('v')
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("voter must be `v<index>`, got {name:?}"));
    Pubkey::new_from_array([i; 32])
}

pub fn version_hash(h: u8) -> Hash {
    Hash::new_from_array([h; 32])
}

#[derive(Debug, Clone, Deserialize)]
pub struct BankEdge {
    pub slot: Slot,
    pub parent: Slot,
    /// Block-version discriminator; multiple banks may share a `slot` with
    /// different `hash` values (conflicting versions).
    pub hash: u8,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Vote {
    pub voter: String,
    pub slot: Slot,
    pub hash: u8,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Expect {
    /// Vendored HSF `best_overall_slot().0` after the final vote.
    pub hsf_best_overall_slot: Slot,
    /// `"slot:hash" -> stake_voted_subtree` spot checks after the final vote.
    #[serde(default)]
    pub hsf_subtree: BTreeMap<String, u64>,
    /// bm `ForkChoice::confirmed_chain_from_root()` after the final vote
    /// (ignored when `bm_skip`).
    #[serde(default)]
    pub bm_confirmed_chain: Vec<Slot>,
    /// bm `ForkChoice::heaviest_tip()` after the final vote (ignored when
    /// `bm_skip`).
    #[serde(default)]
    pub bm_heaviest_tip: Option<Slot>,
    /// Assert per-slot subtree-weight equality between the engines after
    /// every vote (default true; disable only for fixtures that
    /// intentionally leave the shared region, e.g. root transitions bm
    /// models through `set_root` but HSF through `set_tree_root` with
    /// different retained state).
    #[serde(default = "default_true")]
    pub per_step_subtree_match: bool,
    /// Fixture shapes bm's slot-only identity cannot represent (duplicate
    /// slot versions). bm runs on the filtered single-version view only if
    /// `bm_banks`/`bm_votes` are provided; otherwise bm is not driven.
    #[serde(default)]
    pub bm_skip: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct Fixture {
    pub id: String,
    pub description: String,
    pub root: Slot,
    /// `"v<index>" -> delegated stake`; must sum to `total_stake`.
    pub stakes: BTreeMap<String, u64>,
    pub total_stake: u64,
    #[serde(default)]
    pub banks: Vec<BankEdge>,
    pub votes: Vec<Vote>,
    pub expect: Expect,
}

/// Result of replaying a fixture through both engines.
pub struct RunOutcome {
    pub hsf: HeaviestSubtreeForkChoice,
    pub bm: Option<bm_shred::fork_choice::ForkChoice>,
    /// `(slot, hash) -> stake_voted_subtree` snapshot after each vote
    /// (vendored HSF side).
    pub hsf_steps: Vec<BTreeMap<String, u64>>,
    /// `slot -> subtree_stake` snapshot after each vote (bm side; empty when
    /// bm was not driven).
    pub bm_steps: Vec<BTreeMap<Slot, u64>>,
}

/// All-slots-epoch-0 schedule, matching bm's static fork-choice catalog so
/// both engines read the same (single-epoch) stake table.
fn single_epoch_schedule() -> solana_epoch_schedule::EpochSchedule {
    solana_epoch_schedule::EpochSchedule::custom(Slot::MAX, Slot::MAX, false)
}

/// Replay `fixture` through both engines, asserting per-step subtree-weight
/// equality where the fixture requests it. Returns the final state of both
/// engines plus per-step snapshots for the caller's final assertions.
pub fn run(fixture: &Fixture) -> RunOutcome {
    let stakes: HashMap<Pubkey, u64> = fixture
        .stakes
        .iter()
        .map(|(name, stake)| (voter_pk(name), *stake))
        .collect();
    let summed: u64 = stakes.values().sum();
    assert_eq!(
        summed, fixture.total_stake,
        "fixture {}: stakes must sum to total_stake",
        fixture.id
    );

    let mut epoch_stakes = HashMap::new();
    epoch_stakes.insert(
        0,
        crate::stake_table::VersionedEpochStakes::new(stakes.clone(), fixture.total_stake),
    );
    let schedule = single_epoch_schedule();

    // ── vendored HSF ─────────────────────────────────────────────────
    let root_key = (fixture.root, version_hash(0));
    let mut hsf = HeaviestSubtreeForkChoice::new(root_key);
    let mut bank_hash = HashMap::new();
    for bank in &fixture.banks {
        assert!(
            bank_hash.insert(bank.slot, bank.hash).is_none() || fixture.expect.bm_skip,
            "fixture {}: duplicate slot {} in a bm-visible topology requires bm_skip",
            fixture.id,
            bank.slot
        );
        let parent_hash = if bank.parent == fixture.root {
            version_hash(0)
        } else {
            version_hash(
                fixture
                    .banks
                    .iter()
                    .find(|b| b.slot == bank.parent)
                    .map(|b| b.hash)
                    .unwrap_or_else(|| {
                        panic!(
                            "fixture {}: bank {} references missing parent {}",
                            fixture.id, bank.slot, bank.parent
                        )
                    }),
            )
        };
        hsf.add_new_leaf_slot(
            (bank.slot, version_hash(bank.hash)),
            Some((bank.parent, parent_hash)),
        );
    }

    // ── bm port ──────────────────────────────────────────────────────
    let mut bm = if fixture.expect.bm_skip {
        None
    } else {
        let mut bm =
            bm_shred::fork_choice::ForkChoice::new(fixture.root, stakes, fixture.total_stake);
        for bank in &fixture.banks {
            bm.insert(bank.slot, bank.parent);
        }
        Some(bm)
    };

    // ── replay the vote stream ───────────────────────────────────────
    let mut hsf_steps = Vec::new();
    let mut bm_steps = Vec::new();
    for vote in &fixture.votes {
        let voter = voter_pk(&vote.voter);
        hsf.add_votes(
            std::iter::once((voter, (vote.slot, version_hash(vote.hash)))),
            &epoch_stakes,
            &schedule,
        );
        if let Some(bm) = bm.as_mut() {
            bm.add_vote(voter, vote.slot);
        }

        let hsf_snapshot: BTreeMap<String, u64> = hsf
            .all_slots_stake_voted_subtree()
            .map(|((slot, hash), stake)| (format!("{slot}:{}", hash.as_bytes()[0]), stake))
            .collect();
        let bm_snapshot: BTreeMap<Slot, u64> = bm
            .as_ref()
            .map(|bm| {
                let mut m = BTreeMap::new();
                for bank in &fixture.banks {
                    m.insert(bank.slot, bm.subtree_stake(bank.slot));
                }
                m
            })
            .unwrap_or_default();

        if fixture.expect.per_step_subtree_match
            && let Some(bm) = bm.as_ref()
        {
            for bank in &fixture.banks {
                let hsf_weight = hsf
                    .stake_voted_subtree(&(bank.slot, version_hash(bank.hash)))
                    .unwrap_or_else(|| {
                        panic!(
                            "fixture {}: bank {} missing from HSF",
                            fixture.id, bank.slot
                        )
                    });
                let bm_weight = bm.subtree_stake(bank.slot);
                assert_eq!(
                    hsf_weight, bm_weight,
                    "fixture {}: subtree weight diverged at slot {} after vote {} by {}",
                    fixture.id, bank.slot, vote.voter, vote.slot
                );
            }
        }
        hsf_steps.push(hsf_snapshot);
        bm_steps.push(bm_snapshot);
    }

    RunOutcome {
        hsf,
        bm,
        hsf_steps,
        bm_steps,
    }
}
