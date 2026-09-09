//! Synthetic fixtures driving the vendored pinned-Agave HSF (algorithm tier).
//!
//! A fixture declares a fork topology (`banks`), a stake table (`stakes` +
//! `total_stake`), and an ordered vote stream (`votes`). Voters are strings
//! `"v0"`, `"v1"`, ... mapped to `Pubkey::new_from_array([i; 32])`; block
//! versions are small integers mapped to `Hash::new_from_array([h; 32])`,
//! so one slot may appear with two hashes (conflicting versions).
//!
//! Votes are replayed one at a time: upstream `add_votes` rejects duplicate
//! voters within a batch. The runner retains subtree snapshots for explicit
//! transition assertions; it does not compare against a separate bm fork choice.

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
#[serde(deny_unknown_fields)]
pub struct Expect {
    /// Vendored HSF `best_overall_slot().0` after the final vote.
    pub hsf_best_overall_slot: Slot,
    /// `"slot:hash" -> stake_voted_subtree` spot checks after the final vote.
    #[serde(default)]
    pub hsf_subtree: BTreeMap<String, u64>,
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

/// Result of replaying a fixture through the vendored HSF.
pub struct RunOutcome {
    pub hsf: HeaviestSubtreeForkChoice,
    /// `(slot, hash) -> stake_voted_subtree` snapshot after each vote
    /// (vendored HSF side).
    pub hsf_steps: Vec<BTreeMap<String, u64>>,
}

/// All-slots-epoch-0 schedule for the fixture's single stake table.
fn single_epoch_schedule() -> solana_epoch_schedule::EpochSchedule {
    solana_epoch_schedule::EpochSchedule::custom(Slot::MAX, Slot::MAX, false)
}

/// Replay `fixture`, returning the final HSF and per-step subtree snapshots.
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
        crate::stake_table::VersionedEpochStakes::new(stakes, fixture.total_stake),
    );
    let schedule = single_epoch_schedule();

    // ── vendored HSF ─────────────────────────────────────────────────
    let root_key = (fixture.root, version_hash(0));
    let mut hsf = HeaviestSubtreeForkChoice::new(root_key);
    for bank in &fixture.banks {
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

    // ── replay the vote stream ───────────────────────────────────────
    let mut hsf_steps = Vec::new();
    for vote in &fixture.votes {
        let voter = voter_pk(&vote.voter);
        hsf.add_votes_with_stake_lookup(
            std::iter::once((voter, (vote.slot, version_hash(vote.hash)))),
            &schedule,
            |epoch, pubkey| {
                epoch_stakes
                    .get(&epoch)
                    .map(|stakes| stakes.vote_account_stake(pubkey))
                    .unwrap_or(0)
            },
        );
        let hsf_snapshot: BTreeMap<String, u64> = hsf
            .all_slots_stake_voted_subtree()
            .map(|((slot, hash), stake)| (format!("{slot}:{}", hash.as_bytes()[0]), stake))
            .collect();
        hsf_steps.push(hsf_snapshot);
    }

    RunOutcome { hsf, hsf_steps }
}
