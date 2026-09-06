//! Shadow HSF selector (Phase 3 groundwork, evidence mode).
//!
//! The observer-bank design (`docs/design/agave-observer-bank-parity.md`)
//! replaces the 52% latch with Agave's heaviest-subtree + Tower selection
//! at Phase 3. This module runs the vendored
//! [`HeaviestSubtreeForkChoice`](bm_parity::vendored) alongside the latch,
//! fed EXACTLY the design's HSF input — votes from successfully replayed
//! blocks only (`SlotOutcome::votes`; gossip votes never enter subtree
//! weights) — and records the differential between its best-overall
//! selection and the latch-committed frontier.
//!
//! The shadow ALSO carries the vendored
//! `LatestValidatorVotesForFrozenBanks` + `UnfrozenGossipVerifiedVoteHashes`
//! pair: replayed votes and verified gossip votes both enter it
//! (hash-exact frozen lookups; unfrozen gossip votes park until their exact
//! `(slot, hash)` freezes), exactly agave's split — those latest votes are
//! the switch-threshold proof input, never subtree weights.
//!
//! Shadow discipline: NOTHING consumes the shadow's output. It never gates
//! replay, persistence, or publication; the 52% latch remains the only
//! selector. The value is live divergence evidence on real traffic: how
//! often Agave's HSF best would have selected a different slot than bm's
//! latch frontier committed, and the transition cadence of the vendored
//! state machine under mainnet vote load.

use std::collections::{HashMap, HashSet};

use bm_parity::stake_table::VersionedEpochStakes;
use bm_parity::vendored::heaviest_subtree_fork_choice::{HeaviestSubtreeForkChoice, SlotHashKey};
use bm_parity::vendored::latest_validator_votes_for_frozen_banks::LatestValidatorVotesForFrozenBanks;
use bm_parity::vendored::tower_selection as parity_tower_selection;
use bm_parity::vendored::tower_vote_state::TowerVoteState;
use bm_parity::vendored::unfrozen_gossip_verified_vote_hashes::UnfrozenGossipVerifiedVoteHashes;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// One gossip-listener tick's verified votes (voter, voted slot, attested
/// bank hash) — the full ungated stream; the vendored parking structure
/// itself decides what becomes a frozen-bank vote.
pub type GossipVoteBatch = Vec<(Pubkey, Slot, Hash)>;

/// Vote-threshold projection of pinned Tower::collect_vote_lockouts. Capture
/// from the live bank cache before speculative rollback; ancestor expansion
/// waits until this exact frozen bank joins the HSF. No vote accounts survive
/// this projection, and switch-proof intervals remain a separate concern.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BankVoteLockouts {
    bank_slot: Slot,
    total_stake: u64,
    voted_stakes: parity_tower_selection::VotedStakes,
    vote_slots: HashSet<Slot>,
}

impl BankVoteLockouts {
    pub(crate) fn collect(bank_slot: Slot, accounts: &crate::stakes::ReplayVoteAccounts) -> Self {
        let mut result = Self {
            bank_slot,
            total_stake: 0,
            voted_stakes: Default::default(),
            vote_slots: HashSet::new(),
        };
        for (stake, account) in accounts.values() {
            if *stake == 0 {
                continue;
            }
            let mut vote_state = TowerVoteState::from(account.vote_state_view());
            let start_root = vote_state.root_slot;
            vote_state.process_next_vote_slot(bank_slot);
            result
                .vote_slots
                .extend(vote_state.votes.iter().map(|v| v.slot()));
            if start_root != vote_state.root_slot {
                result.vote_slots.extend(start_root);
            }
            result.vote_slots.extend(vote_state.root_slot);
            assert_eq!(vote_state.last_voted_slot(), Some(bank_slot));
            // The newest vote is simulated, not landed. Only the next vote
            // that survived expiration contributes stake (consensus.rs:519-541).
            if let Some(vote) = vote_state.nth_recent_lockout(1) {
                *result.voted_stakes.entry(vote.slot()).or_default() += stake;
            }
            result.total_stake += stake;
        }
        result
    }
}

struct BankVoteStats {
    total_stake: u64,
    voted_stakes: parity_tower_selection::VotedStakes,
}

/// The shadow selector: the vendored HSF over the canonical frozen chain,
/// with a lazily extended epoch-stake table and the vendored latest-votes
/// pair feeding switch-threshold proofs.
pub struct ShadowSelector {
    hsf: HeaviestSubtreeForkChoice,
    epoch_stakes: HashMap<Epoch, VersionedEpochStakes>,
    epoch_schedule: EpochSchedule,
    last_best: SlotHashKey,
    /// Agave's latest frozen-bank votes per validator, split
    /// gossip/replay — the switch-proof input (never subtree weights).
    latest_votes: LatestValidatorVotesForFrozenBanks,
    /// Gossip votes for banks not yet frozen, parked by exact
    /// `(slot, hash)` until a matching freeze drains them.
    unfrozen_gossip: UnfrozenGossipVerifiedVoteHashes,
    bank_vote_stats: HashMap<SlotHashKey, BankVoteStats>,
    /// Cumulative differential counters (mirrored to metrics by the feed).
    pub transitions: u64,
    pub agrees: u64,
    pub diverges: u64,
}

impl ShadowSelector {
    /// Seed from the committed chain head. The HSF tree root is the
    /// canonical frontier at feed start.
    pub fn new(root: Slot, root_hash: Hash, epoch_schedule: EpochSchedule) -> Self {
        let hsf = HeaviestSubtreeForkChoice::new((root, root_hash));
        Self {
            hsf,
            epoch_stakes: HashMap::new(),
            epoch_schedule,
            last_best: (root, root_hash),
            latest_votes: LatestValidatorVotesForFrozenBanks::default(),
            unfrozen_gossip: UnfrozenGossipVerifiedVoteHashes::default(),
            bank_vote_stats: HashMap::new(),
            transitions: 0,
            agrees: 0,
            diverges: 0,
        }
    }

    /// Ensure the stakes table covers `epoch` (lazily extended from the
    /// driver's stake catalog as votes for new epochs arrive).
    pub fn ensure_epoch<F>(&mut self, epoch: Epoch, fetch: F)
    where
        F: FnOnce(Epoch) -> Option<(HashMap<Pubkey, u64>, u64)>,
    {
        if !self.epoch_stakes.contains_key(&epoch)
            && let Some((stakes, total)) = fetch(epoch)
        {
            self.epoch_stakes
                .insert(epoch, VersionedEpochStakes::new(stakes, total));
        }
    }

    /// A bank froze: insert `(slot, hash)` under its parent key, then drain
    /// any gossip votes parked for exactly this `(slot, hash)` into the
    /// latest-votes map (agave's `remove_slot_hash` replay-stage path).
    pub fn on_frozen_bank(&mut self, slot: Slot, hash: Hash, parent: SlotHashKey) {
        self.hsf.add_new_leaf_slot((slot, hash), Some(parent));
        if let Some(new_frozen_voters) = self.unfrozen_gossip.remove_slot_hash(slot, &hash) {
            for voter in new_frozen_voters {
                self.latest_votes
                    .check_add_vote(voter, slot, Some(hash), false);
            }
        }
    }

    pub(crate) fn record_bank_vote_lockouts(
        &mut self,
        bank: SlotHashKey,
        lockouts: &BankVoteLockouts,
    ) {
        assert_eq!(bank.0, lockouts.bank_slot, "foreign bank vote statistics");
        assert!(
            self.hsf.contains_block(&bank),
            "vote statistics for an unfrozen bank"
        );
        let root = self.hsf.tree_root().0;
        let vote_slots: HashSet<_> = lockouts
            .vote_slots
            .iter()
            .copied()
            .filter(|slot| *slot > root)
            .collect();
        let needed: HashSet<_> = vote_slots
            .iter()
            .chain(lockouts.voted_stakes.keys())
            .copied()
            .collect();
        let mut ancestors: HashMap<Slot, HashSet<Slot>> = HashMap::new();
        // Upstream's BankForks is slot-keyed; HSF can retain duplicate versions.
        // Equal slot ancestry is unambiguous here, but differing parents must
        // fail closed rather than choosing a version and claiming duplicate parity.
        // Only keys are used below, never HSF's subtree stake.
        for (key, _) in self.hsf.all_slots_stake_voted_subtree() {
            if needed.contains(&key.0) {
                let slots: HashSet<_> = self
                    .hsf
                    .ancestors(*key)
                    .into_iter()
                    .map(|key| key.0)
                    .collect();
                if let Some(old) = ancestors.get(&key.0) {
                    assert_eq!(
                        old, &slots,
                        "ambiguous vote-stat ancestry at slot {}",
                        key.0
                    );
                } else {
                    ancestors.insert(key.0, slots);
                }
            }
        }
        let mut voted_stakes = parity_tower_selection::VotedStakes::default();
        // Pinned update_ancestor_voted_stakes, followed by
        // populate_ancestor_voted_stakes (including observed zero entries).
        for (&slot, &stake) in &lockouts.voted_stakes {
            if let Some(parents) = ancestors.get(&slot) {
                *voted_stakes.entry(slot).or_default() += stake;
                for parent in parents {
                    *voted_stakes.entry(*parent).or_default() += stake;
                }
            }
        }
        for slot in vote_slots {
            if let Some(parents) = ancestors.get(&slot) {
                voted_stakes.entry(slot).or_default();
                for parent in parents {
                    voted_stakes.entry(*parent).or_default();
                }
            }
        }
        self.bank_vote_stats.insert(
            bank,
            BankVoteStats {
                total_stake: lockouts.total_stake,
                voted_stakes,
            },
        );
    }

    /// Feed the block's successfully replayed votes
    /// (`(vote_account, voted_slot, attested_bank_hash)`) into the HSF and
    /// the latest-votes map, returning the new best-overall key.
    ///
    /// [bm-parity deviation] Upstream's frozen lookup is slot-keyed over
    /// BankForks (any bank at the slot); the shadow HSF holds duplicate
    /// versions, so the vote counts only when the tree holds the voter's
    /// EXACT `(slot, hash)` — a vote for a version bm never froze is not
    /// evidence for the version it did.
    pub fn add_replayed_votes(&mut self, votes: &[(Pubkey, Slot, Hash)]) -> SlotHashKey {
        for &(voter, voted_slot, hash) in votes {
            let frozen_hash = if self.hsf.contains_block(&(voted_slot, hash)) {
                Some(hash)
            } else {
                None
            };
            self.latest_votes
                .check_add_vote(voter, voted_slot, frozen_hash, true);
        }
        if votes.is_empty() {
            return self.hsf.best_overall_slot();
        }
        // Upstream feeds `add_votes` at most ONE vote per pubkey per batch
        // (its `generate_update_operations` asserts the invariant; a slot
        // may legally carry several vote txs from one validator — observed
        // live on the 2026-09-04 resume at slot 444345916). Dedup keeping
        // each voter's LATEST vote, the upstream semantic.
        let mut latest: HashMap<Pubkey, SlotHashKey> = HashMap::new();
        for &(voter, voted_slot, hash) in votes {
            let key = (voted_slot, hash);
            match latest.get(&voter) {
                Some(&(existing_slot, _)) if existing_slot >= voted_slot => {}
                _ => {
                    latest.insert(voter, key);
                }
            }
        }
        let votes: Vec<(Pubkey, SlotHashKey)> = latest
            .into_iter()
            .filter(|&(_, (voted_slot, _))| {
                self.epoch_stakes
                    .contains_key(&self.epoch_schedule.get_epoch(voted_slot))
            })
            .collect();
        self.hsf
            .add_votes(votes.iter(), &self.epoch_stakes, &self.epoch_schedule)
    }

    /// Feed one gossip-listener tick of verified votes into the vendored
    /// parking structure (the full ungated stream — agave parks votes for
    /// unfrozen banks instead of window-dropping them; the
    /// `HARVEST_WINDOW` gate stays a latch-input concern in the listener).
    /// Hash-exact frozen lookups, as `add_replayed_votes` documents.
    pub fn add_gossip_votes(&mut self, batch: &[(Pubkey, Slot, Hash)]) {
        for &(voter, slot, hash) in batch {
            let is_frozen = self.hsf.contains_block(&(slot, hash));
            self.unfrozen_gossip
                .add_vote(voter, slot, hash, is_frozen, &mut self.latest_votes);
        }
    }

    /// The canonical root advanced (the latch committed `slot`): reroot the
    /// tree, dropping losing subtrees exactly as the real Phase 3 runtime
    /// would, and prune parked gossip votes below the root.
    pub fn on_root(&mut self, slot: Slot, hash: Hash) {
        self.unfrozen_gossip.set_root(slot);
        if slot == self.hsf.tree_root().0 {
            return;
        }
        if self.hsf.contains_block(&(slot, hash)) {
            self.hsf.set_tree_root((slot, hash));
            self.bank_vote_stats
                .retain(|key, _| self.hsf.contains_block(key));
        }
    }

    /// Record the differential sample: the shadow's best-overall vs the
    /// latch-committed frontier, plus the transition count.
    pub fn record_differential(&mut self, latch_frontier: Slot) -> SlotHashKey {
        let best = self.hsf.best_overall_slot();
        if best != self.last_best {
            self.transitions += 1;
            self.last_best = best;
        }
        if best.0 == latch_frontier {
            self.agrees += 1;
        } else {
            self.diverges += 1;
        }
        best
    }

    pub fn best(&self) -> SlotHashKey {
        self.hsf.best_overall_slot()
    }

    /// Whether a `(slot, hash)` key is in the tree (diagnostics/tests).
    pub fn contains(&self, key: SlotHashKey) -> bool {
        self.hsf.contains_block(&key)
    }

    /// The vendored HSF (ShadowTower reads it).
    pub fn hsf(&self) -> &HeaviestSubtreeForkChoice {
        &self.hsf
    }

    /// The switch-proof input views for `slot`'s epoch: the latest-vote
    /// maps plus the epoch stakes. `None` while the stakes table does not
    /// cover the epoch yet (no stake context — the tower then keeps its
    /// conservative divergence refusal).
    pub fn vote_views(&self, for_slot: Slot) -> Option<ShadowVoteViews<'_>> {
        let stakes = self
            .epoch_stakes
            .get(&self.epoch_schedule.get_epoch(for_slot))?;
        Some(ShadowVoteViews {
            gossip_frozen_votes: self.latest_votes.max_gossip_frozen_votes(),
            replay_frozen_votes: self.latest_votes.max_replay_frozen_votes(),
            epoch_stakes: stakes,
        })
    }
}

/// Borrowed switch-proof inputs (see [`ShadowSelector::vote_views`]).
pub struct ShadowVoteViews<'a> {
    pub gossip_frozen_votes: &'a HashMap<Pubkey, (Slot, Vec<Hash>)>,
    pub replay_frozen_votes: &'a HashMap<Pubkey, (Slot, Vec<Hash>)>,
    pub epoch_stakes: &'a VersionedEpochStakes,
}

/// Session-local shadow Tower (Phase 3): selects the shadow `processed`
/// candidate from the HSF best-overall, agave's
/// `select_vote_and_reset_forks` shape — the switch-threshold decision
/// over the best bank first (vendored
/// [`make_switch_threshold_decision`](parity_tower_selection) fed the
/// gossip + replayed latest frozen votes), then the votability checks
/// (`is_recent` / `has_voted` / `is_locked_out` /
/// `check_vote_stake_thresholds` with `VOTE_THRESHOLD_DEPTH/SIZE`).
///
/// Parity notes against upstream
/// (`core/src/consensus/fork_choice.rs:313-490` + `replay_stage`):
/// - the propagation precondition is vacuous for the zero-stake observer
///   profile (Phase 0 finding), so it is not modeled;
/// - on `FailedSwitchThreshold` the observer never super-refreshes:
///   upstream's `last_vote_able_to_land` reads the node's OWN landed votes
///   (`progress.my_latest_landed_vote`), and a zero-stake observer never
///   lands votes, so upstream too would keep the failed-switch decision
///   and simply not vote this round;
/// - only threshold failures at depth >= `VOTE_THRESHOLD_DEPTH` (8) veto;
///   the depth-4/5 `SWITCH_FORK_THRESHOLD` checks upstream marks
///   "log only" are counted as evidence, never vetoes;
/// - with no stake context for the epoch (total 0) a diverging best is
///   refused conservatively — no proof can be assembled.
///
/// The vote stack advances through the vendored
/// `TowerVoteState::process_next_vote_slot` (lockout pop/push), so the
/// shadow carries real lockouts across selections. Nothing consumes the
/// selection — the 52% latch remains the only selector.
pub struct ShadowTower {
    vote_state: TowerVoteState,
    /// The last-voted `(slot, hash)` key — hash-exact so a duplicate-slot
    /// sibling's same-SLOT ancestry node never masquerades as the voted
    /// branch.
    last_voted: Option<SlotHashKey>,
    /// Cumulative counters (mirrored to metrics by the feed).
    pub selected_total: u64,
    pub vetoed_recent: u64,
    pub vetoed_voted: u64,
    pub vetoed_lockout: u64,
    pub vetoed_threshold: u64,
    /// Diverging switches the assembled proof could not justify
    /// (`FailedSwitchThreshold` + duplicate-rollback outcomes).
    pub switch_refused: u64,
    /// Diverging switches taken WITH an assembled switch proof.
    pub switch_proofs: u64,
}

/// Whether the threshold decisions veto this round: upstream's
/// `can_vote_on_candidate_bank` ignores the shallow (depth-4/5,
/// `SWITCH_FORK_THRESHOLD`) experiment checks for voting purposes — only
/// `vote_depth >= threshold_depth` (8) failures block the vote.
fn threshold_vetoes(decisions: &[parity_tower_selection::ThresholdDecision]) -> bool {
    decisions.iter().any(|d| {
        matches!(
            d,
            parity_tower_selection::ThresholdDecision::FailedThreshold(depth, _)
                if *depth as usize >= parity_tower_selection::VOTE_THRESHOLD_DEPTH
        )
    })
}

impl ShadowTower {
    /// Fresh tower seeded at the chain head (the observer profile's
    /// session-local tower: never persisted, restarted from the root).
    pub fn new(root: Slot) -> Self {
        Self {
            vote_state: TowerVoteState {
                votes: Default::default(),
                root_slot: Some(root),
            },
            last_voted: None,
            selected_total: 0,
            vetoed_recent: 0,
            vetoed_voted: 0,
            vetoed_lockout: 0,
            vetoed_threshold: 0,
            switch_refused: 0,
            switch_proofs: 0,
        }
    }

    /// The shadow root advanced (the HSF rerooted at a canonical commit):
    /// adopt it as the tower root, dropping at/below-root lockouts —
    /// upstream re-roots the Tower alongside BankForks, and the vendored
    /// `is_locked_out` asserts exactly this lockstep (the candidate's
    /// ancestry must contain the tower root). When the vote stack empties
    /// below the root, the last vote clears too (upstream
    /// `adjust_lockouts_after_replay`'s behavior — a last vote at/below
    /// root must not feed later switch checks).
    pub fn set_root(&mut self, root: Slot) {
        self.vote_state.root_slot = Some(root);
        self.vote_state.votes.retain(|vote| vote.slot() > root);
        if self.last_voted.is_some_and(|key| key.0 <= root) {
            self.last_voted = None;
        }
    }

    /// Run one selection over the shadow HSF, agave's
    /// `select_vote_and_reset_forks` order. Returns the voted candidate
    /// (the shadow `processed` bank) when one passes. Vote thresholds use
    /// the exact frozen bank's live-cache statistics; switch proofs use
    /// the candidate epoch's frozen stakes, never the live-cache total.
    pub fn select(&mut self, shadow: &ShadowSelector) -> Option<SlotHashKey> {
        let hsf = &shadow.hsf;
        let candidate = hsf.best_overall_slot();
        let Some(stats) = shadow.bank_vote_stats.get(&candidate) else {
            tracing::warn!(
                ?candidate,
                "shadow selection refused: missing bank vote statistics"
            );
            self.vetoed_threshold += 1;
            return None;
        };
        if stats.total_stake == 0 {
            tracing::warn!(?candidate, "shadow selection refused: zero live bank stake");
            self.vetoed_threshold += 1;
            return None;
        }
        let ancestry = hsf.ancestors(candidate);
        let ancestor_slots: std::collections::HashSet<Slot> =
            ancestry.iter().map(|key| key.0).collect();

        // Switch-threshold decision first (upstream computes it on the
        // heaviest bank before the votability checks). Without stake
        // context there is no proof to assemble: a diverging best is
        // refused conservatively.
        let last_voted = self.last_voted;
        let diverging =
            last_voted.is_some_and(|last| last != candidate && !ancestry.contains(&last));
        let decision = if diverging {
            let Some(views) = shadow.vote_views(candidate.0) else {
                self.switch_refused += 1;
                return None;
            };
            let total_stake = views.epoch_stakes.total_stake();
            if total_stake == 0 {
                self.switch_refused += 1;
                return None;
            }
            parity_tower_selection::make_switch_threshold_decision(
                hsf,
                candidate,
                &parity_tower_selection::SwitchThresholdInputs {
                    last_voted,
                    total_stake,
                    epoch_stakes: views.epoch_stakes,
                    gossip_frozen_votes: views.gossip_frozen_votes,
                    replay_frozen_votes: views.replay_frozen_votes,
                },
            )
        } else {
            parity_tower_selection::SwitchForkDecision::SameFork
        };
        if diverging {
            if matches!(
                decision,
                parity_tower_selection::SwitchForkDecision::SameFork
            ) {
                // The vendored predicate is slot-keyed (upstream BankForks
                // holds one version per slot after duplicate resolution);
                // a SameFork verdict under a HASH-EXACT divergence means a
                // duplicate-slot sibling occupies the voted slot inside
                // the candidate's slot-keyed ancestry. Refuse
                // conservatively — liveness-only, and the recorded edge
                // for genuine duplicate divergences (rare on mainnet; the
                // A1 corpus saw 36 slots).
                self.switch_refused += 1;
                return None;
            }
            if !decision.can_vote() {
                self.switch_refused += 1;
                return None;
            }
        }

        // Votability checks, upstream order. A veto is terminal for this
        // round — upstream does not descend the ancestry looking for a
        // votable ancestor (the earlier descend-and-count walk was the
        // recorded approximation; this is the parity fix).
        if !parity_tower_selection::is_recent(&self.vote_state, candidate.0) {
            self.vetoed_recent += 1;
            return None;
        }
        if parity_tower_selection::has_voted(&self.vote_state, candidate.0) {
            self.vetoed_voted += 1;
            return None;
        }
        if parity_tower_selection::is_locked_out(&self.vote_state, candidate.0, &ancestor_slots) {
            self.vetoed_lockout += 1;
            return None;
        }
        let decisions = parity_tower_selection::check_vote_stake_thresholds(
            &self.vote_state,
            candidate.0,
            &stats.voted_stakes,
            stats.total_stake,
            parity_tower_selection::VOTE_THRESHOLD_DEPTH,
            parity_tower_selection::VOTE_THRESHOLD_SIZE,
        );
        // Only depth >= 8 failures veto: upstream ignores the shallow
        // (4/5-depth, SWITCH_FORK_THRESHOLD) experiment checks for voting
        // purposes (`can_vote_on_candidate_bank`'s `vote_depth >=
        // tower.threshold_depth` guard) — they are log-only evidence.
        if threshold_vetoes(&decisions) {
            self.vetoed_threshold += 1;
            return None;
        }

        // Votable: advance the tower and publish the candidate. A
        // divergence carried through the checks on an assembled proof is a
        // taken switch.
        self.vote_state.process_next_vote_slot(candidate.0);
        self.last_voted = Some(candidate);
        self.selected_total += 1;
        if diverging {
            self.switch_proofs += 1;
        }
        Some(candidate)
    }

    /// The shadow's last-voted slot (diagnostics).
    pub fn last_voted(&self) -> Option<Slot> {
        self.last_voted.map(|key| key.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vote_account(
        votes: impl IntoIterator<Item = Slot>,
    ) -> solana_vote::vote_account::VoteAccount {
        use solana_account::{AccountSharedData, WritableAccount};
        use solana_vote_program::vote_state::{
            VoteStateV4, VoteStateVersions, handler::VoteStateHandler, process_slot_vote_unchecked,
        };
        let mut state = VoteStateHandler::try_new_from_vote_state_versions(VoteStateVersions::V4(
            Box::default(),
        ))
        .unwrap();
        for slot in votes {
            process_slot_vote_unchecked(&mut state, slot);
        }
        let mut account =
            AccountSharedData::new(1, VoteStateV4::size_of(), &solana_vote_program::id());
        state.serialize_into(account.data_as_mut_slice()).unwrap();
        solana_vote::vote_account::VoteAccount::try_from(account).unwrap()
    }

    // The older lockout/switch fixtures exercise shallow towers. Give their
    // candidate a real, funded but unvoted bank account, independent of HSF votes.
    fn select_unvoted_bank(
        tower: &mut ShadowTower,
        shadow: &mut ShadowSelector,
        total: u64,
    ) -> Option<SlotHashKey> {
        let bank = shadow.best();
        let accounts = HashMap::from([(Pubkey::new_unique(), (total, vote_account([])))]);
        shadow.record_bank_vote_lockouts(bank, &BankVoteLockouts::collect(bank.0, &accounts));
        tower.select(shadow)
    }

    fn stakes(epoch_voters: usize) -> (HashMap<Pubkey, u64>, u64) {
        let mut map = HashMap::new();
        for _ in 0..epoch_voters {
            map.insert(Pubkey::new_unique(), 100);
        }
        let total = 100 * epoch_voters as u64;
        (map, total)
    }

    #[test]
    fn shadow_follows_stake_and_reroots() {
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule.clone());
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));

        // Chain 1 → 2 → 3.
        let h1 = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, h1);
        shadow.on_frozen_bank(3, h3, (2, h2));

        // Upstream tie-break: with zero subtree weight the HIGHER slot is
        // best — best-overall is a tip tracker, not a confirmed chain
        // (exactly why the Tower "votable" filter gates published
        // processed in the design).
        assert_eq!(shadow.best(), (3, h3));
        shadow.record_differential(1);
        assert_eq!(
            shadow.diverges, 1,
            "unvoted best sits ahead of the frontier"
        );

        // Stake locks the choice in: voting 3 keeps (3, h3) the best.
        let best = shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(best, (3, h3));
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(3, h3)),
            Some(100),
            "the voter's stake weights slot 3's subtree"
        );

        // Root advances to 2: below-root state drops; best stays the tip.
        shadow.on_root(2, h2);
        let best = shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(best, (3, h3));
        assert_eq!(
            shadow.transitions, 1,
            "one transition total: the seed root to the tip"
        );
    }

    #[test]
    fn votes_without_stakes_credit_zero() {
        let schedule = EpochSchedule::default();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        // No ensure_epoch call: votes for an unknown epoch credit nothing.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        let best = shadow.add_replayed_votes(&[(Pubkey::new_unique(), 2, h2)]);
        // The zero-weight tie-break still picks the higher slot, but the
        // subtree weight stays zero — the vote credited nothing.
        assert_eq!(best, (2, h2));
        assert_eq!(shadow.hsf.stake_voted_subtree(&(2, h2)), Some(0));
    }

    #[test]
    fn duplicate_slot_sibling_competes_by_stake() {
        // Two versions of the SAME slot under one parent (the Phase 2
        // duplicate-slot shape): both join the tree as distinct
        // (slot, hash) keys and stake decides the best.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let sibling_voters: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));

        let root = shadow.hsf.tree_root();
        let primary_hash = Hash::new_unique();
        let sibling_hash = Hash::new_unique();
        // Same slot 2, two versions, same parent.
        shadow.on_frozen_bank(2, primary_hash, root);
        shadow.on_frozen_bank(2, sibling_hash, root);
        assert!(shadow.contains((2, primary_hash)));
        assert!(shadow.contains((2, sibling_hash)));

        // Primary (canonical) version gets one vote: its subtree outweighs
        // the zero-weight sibling by stake, so it holds best.
        shadow.add_replayed_votes(&[(primary_voter, 2, primary_hash)]);
        assert_eq!(shadow.best(), (2, primary_hash));
        let best = shadow.add_replayed_votes(
            sibling_voters
                .iter()
                .map(|&v| (v, 2, sibling_hash))
                .collect::<Vec<_>>()
                .as_slice(),
        );
        assert_eq!(
            best,
            (2, sibling_hash),
            "3-of-4 stake on the sibling version flips the best"
        );
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(2, sibling_hash)),
            Some(300)
        );
        // The primary version keeps its own separate tally.
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(2, primary_hash)),
            Some(100)
        );
    }

    #[test]
    fn shadow_tower_votes_the_best_and_accrues_lockouts() {
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // Chain 1 → 2 → 3; votes carry the best forward; the tower votes
        // each best in turn and its last-voted tracks it.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        // One vote per pubkey per batch (upstream add_votes rule): the
        // voter's 2-vote first, then its 3-vote.
        shadow.add_replayed_votes(&[(voter, 2, h2)]);
        shadow.add_replayed_votes(&[(voter, 3, h3)]);
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected, Some((3, h3)));
        assert_eq!(tower.last_voted(), Some(3));
        assert_eq!(tower.selected_total, 1);
        // Re-selecting without a new best: slot 3 is no longer NEWER than
        // the last vote — the recent check vetoes and this round simply
        // does not vote (upstream does not descend the ancestry for a
        // votable ancestor).
        assert_eq!(select_unvoted_bank(&mut tower, &mut shadow, total), None);
        assert!(tower.vetoed_recent >= 1);
    }

    #[test]
    fn shadow_tower_bank_local_healthy_chain() {
        bank_local_threshold_selection(true);
    }

    #[test]
    fn shadow_tower_bank_local_insufficient_stake() {
        bank_local_threshold_selection(false);
    }

    fn bank_local_threshold_selection(all_voters_advance: bool) {
        // Pinned consensus.rs::test_collect_vote_lockouts_sums/root: two
        // one-stake accounts vote the parent, so every ancestor has stake 2.
        // The negative control leaves one account unvoted, giving stake 1/2.
        let voters = [Pubkey::new_unique(), Pubkey::new_unique()];
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        // Deliberately different from the live bank's two units of stake.
        shadow.ensure_epoch(0, |_| Some((voters.map(|key| (key, 100)).into(), 200)));
        let mut tower = ShadowTower::new(0);
        let mut parent = shadow.hsf().tree_root();
        for slot in 1..=if all_voters_advance { 12 } else { 9 } {
            let candidate = (slot, Hash::new_unique());
            shadow.on_frozen_bank(slot, candidate.1, parent);
            let mut bank_accounts = crate::stakes::ReplayVoteAccounts::new();
            let mut latest_votes = Vec::new();
            for (index, voter) in voters.iter().enumerate() {
                let account = vote_account(
                    0..if all_voters_advance || index == 0 {
                        slot
                    } else {
                        0
                    },
                );
                let mut lockouts = TowerVoteState::from(account.vote_state_view());
                let expected_last = (all_voters_advance || index == 0).then_some(parent.0);
                assert_eq!(lockouts.last_voted_slot(), expected_last);
                if let Some(last) = expected_last {
                    latest_votes.push((*voter, last, parent.1));
                }
                lockouts.process_next_vote_slot(slot);
                assert_eq!(
                    lockouts.nth_recent_lockout(1).map(|v| v.slot()),
                    expected_last
                );
                bank_accounts.insert(*voter, (1, account));
            }
            shadow.add_replayed_votes(&latest_votes);
            shadow.record_bank_vote_lockouts(
                candidate,
                &BankVoteLockouts::collect(slot, &bank_accounts),
            );
            assert_eq!(shadow.best(), candidate);

            // Independent pinned expected values, not HSF subtree weights:
            // credit the last retained LANDED vote and all its ancestors;
            // populate the simulated candidate with zero, never voted stake.
            let support = if all_voters_advance { 2 } else { 1 };
            let bank_voted_stakes = (0..slot)
                .map(|ancestor| (ancestor, support))
                .chain(std::iter::once((slot, 0)))
                .collect();
            let total = bank_accounts.values().map(|(stake, _)| stake).sum();
            assert_eq!(
                shadow.bank_vote_stats[&candidate].voted_stakes,
                bank_voted_stakes
            );
            assert_eq!(shadow.bank_vote_stats[&candidate].total_stake, total);
            let should_veto = !all_voters_advance && slot == 9;
            let decisions = parity_tower_selection::check_vote_stake_thresholds(
                &tower.vote_state,
                slot,
                &bank_voted_stakes,
                total,
                parity_tower_selection::VOTE_THRESHOLD_DEPTH,
                parity_tower_selection::VOTE_THRESHOLD_SIZE,
            );
            assert_eq!(threshold_vetoes(&decisions), should_veto);
            if slot == 9 {
                let first = shadow
                    .hsf()
                    .ancestors(candidate)
                    .into_iter()
                    .find(|key| key.0 == 1)
                    .unwrap();
                assert_eq!(shadow.hsf().stake_voted_at(&first), Some(0));
                assert_eq!(bank_voted_stakes[&1], support);
            }
            assert_eq!(
                tower.select(&shadow),
                (!should_veto).then_some(candidate),
                "candidate {slot}: bank-local support {support}/{total}"
            );
            parent = candidate;
        }
    }

    #[test]
    fn shadow_tower_reroots_in_lockstep_with_the_hsf() {
        // Regression for the live panic (2026-09-04, P1 slot 444171990):
        // the HSF rerooted at each commit while the tower root stayed at
        // the feed-start seed — the candidate directly above the fresh
        // root had an empty ancestry and the vendored `is_locked_out`
        // asserted the missing tower root. set_root keeps the lockstep.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // Chain 1 → 2 → 3; vote and select at 3.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The canonical commit reroots the HSF at 3; the tower must follow
        // before the next selection, or the empty-ancestry assert fires.
        // The vote stack empties below the root, so the last vote clears
        // too (upstream adjust_lockouts_after_replay's behavior).
        shadow.on_root(3, h3);
        tower.set_root(3);
        assert_eq!(tower.last_voted(), None);
        // A new chain above the fresh root: candidate directly above it,
        // ancestry = [the root] — selection proceeds without panicking.
        let h4 = Hash::new_unique();
        shadow.on_frozen_bank(4, h4, (3, h3));
        shadow.add_replayed_votes(&[(voter, 4, h4)]);
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected.map(|key| key.0), Some(4));
        assert_eq!(tower.last_voted(), Some(4));
    }

    #[test]
    fn bank_vote_stats_match_pinned_expiration_and_root_rollover() {
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let mut banks = vec![shadow.hsf().tree_root()];
        for slot in 1..=31 {
            let bank = (slot, Hash::new_unique());
            shadow.on_frozen_bank(slot, bank.1, banks[slot as usize - 1]);
            banks.push(bank);
        }
        // consensus.rs::test_check_vote_threshold_forks: at bank 9 the
        // three-stake validator's single vote at 6 expires, but its stake
        // remains in the live denominator. Subtree stake cannot express this.
        let accounts = HashMap::from([
            (Pubkey::new_unique(), (3, vote_account([6]))),
            (Pubkey::new_unique(), (1, vote_account(0..8))),
            (Pubkey::new_unique(), (0, vote_account([100]))),
        ]);
        for (slot, support) in [(8, 4), (9, 1)] {
            shadow.record_bank_vote_lockouts(
                banks[slot],
                &BankVoteLockouts::collect(slot as Slot, &accounts),
            );
            let stats = &shadow.bank_vote_stats[&banks[slot]];
            assert_eq!(stats.total_stake, 4);
            for ancestor in 0..=6 {
                assert_eq!(stats.voted_stakes[&ancestor], support);
            }
            assert_eq!(stats.voted_stakes[&7], 1);
            assert_eq!(stats.voted_stakes[&(slot as Slot)], 0);
            assert!(!stats.voted_stakes.contains_key(&100));
        }
        // consensus.rs::test_collect_vote_lockouts_root: a full stack
        // roots slot 0 during simulation; both accounts still support 0..30.
        let accounts = HashMap::from([
            (Pubkey::new_unique(), (1, vote_account(0..31))),
            (Pubkey::new_unique(), (1, vote_account(0..31))),
        ]);
        shadow.record_bank_vote_lockouts(banks[31], &BankVoteLockouts::collect(31, &accounts));
        let stats = &shadow.bank_vote_stats[&banks[31]];
        assert_eq!(stats.total_stake, 2);
        for slot in 0..31 {
            assert_eq!(stats.voted_stakes[&slot], 2);
        }
        assert_eq!(stats.voted_stakes[&31], 0);
    }

    #[test]
    fn bank_vote_stats_follow_exact_best_key_and_missing_stats_refuse() {
        let voter = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 10)]), 10)));
        let parent = (1, Hash::new_unique());
        shadow.on_frozen_bank(1, parent.1, shadow.hsf().tree_root());
        let primary = (2, Hash::new_unique());
        let sibling = (2, Hash::new_unique());
        shadow.on_frozen_bank(2, primary.1, parent);
        shadow.on_frozen_bank(2, sibling.1, parent);
        shadow.add_replayed_votes(&[(voter, 2, primary.1)]);
        let mut tower = ShadowTower::new(0);
        assert_eq!(
            tower.select(&shadow),
            None,
            "no invented missing-bank statistics"
        );
        let accounts = HashMap::from([(voter, (2, vote_account([1])))]);
        shadow.record_bank_vote_lockouts(primary, &BankVoteLockouts::collect(2, &accounts));
        shadow.record_bank_vote_lockouts(sibling, &BankVoteLockouts::collect(2, &HashMap::new()));
        assert_eq!(
            tower.select(&shadow),
            Some(primary),
            "not the last bank whose statistics arrived"
        );
        let child = (3, Hash::new_unique());
        shadow.on_frozen_bank(3, child.1, primary);
        assert_eq!(tower.select(&shadow), None);
        shadow.record_bank_vote_lockouts(child, &BankVoteLockouts::collect(3, &HashMap::new()));
        assert_eq!(
            tower.select(&shadow),
            None,
            "zero live stake does not bypass the checks"
        );
        shadow.on_root(2, primary.1);
        assert!(shadow.bank_vote_stats.contains_key(&primary));
        assert!(!shadow.bank_vote_stats.contains_key(&sibling));
        assert_eq!(tower.last_voted(), Some(2));
    }

    #[test]
    #[should_panic(expected = "ambiguous vote-stat ancestry at slot 2")]
    fn bank_vote_stats_refuse_ambiguous_duplicate_ancestry() {
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let root = shadow.hsf().tree_root();
        let parent = (1, Hash::new_unique());
        let voted = (2, Hash::new_unique());
        let candidate = (3, Hash::new_unique());
        shadow.on_frozen_bank(1, parent.1, root);
        shadow.on_frozen_bank(2, voted.1, parent);
        shadow.on_frozen_bank(2, Hash::new_unique(), root);
        shadow.on_frozen_bank(3, candidate.1, voted);
        let accounts = HashMap::from([(Pubkey::new_unique(), (1, vote_account([2])))]);
        shadow.record_bank_vote_lockouts(candidate, &BankVoteLockouts::collect(3, &accounts));
    }

    #[test]
    fn shadow_tower_switches_with_assembled_proof() {
        // A clean fork split (distinct slots): the tower voted the primary
        // tip, and > 38% of stake observed voting the other fork assembles
        // the switch proof. The immediate switch is LOCKED OUT first (the
        // fresh 3-vote's lockout spans slots 4-5 — upstream's
        // is_locked_out semantics), then the votes move to slot 6, the
        // lockout expires, and the switch is taken.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // root 1 → 2 → 3(primary); the tower votes 3.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The sibling chain forks OFF SLOT 2. First only its head (4s) is
        // frozen and all three switchers vote it: its subtree outweighs
        // the primary tip, so the best flips to the sibling — but the
        // fresh 3-vote's lockout (a count-1 lockout spans slots 4-5)
        // vetoes the switch this round, proof or not — exactly upstream.
        let s4 = Hash::new_unique();
        let s5 = Hash::new_unique();
        let s6 = Hash::new_unique();
        shadow.on_frozen_bank(4, s4, (2, h2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 4, s4)]);
        }
        assert_eq!(shadow.best(), (4, s4));
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            None,
            "fresh lockouts veto the immediate switch"
        );
        assert!(tower.vetoed_lockout >= 1);
        assert_eq!(tower.switch_proofs, 0, "no switch was taken yet");

        // The chain extends (2 → 4s → 5s → 6s) and the switchers' votes
        // move to the new tip: the 3-vote's lockout has expired by 6, the
        // proof re-assembles (3 × 100 / 400 = 75% > 38%), and the switch
        // is taken.
        shadow.on_frozen_bank(5, s5, (4, s4));
        shadow.on_frozen_bank(6, s6, (5, s5));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        // The switch proof uses 300/400 epoch stake, NOT this bank's
        // deliberately much larger live-cache total (300/10_000 would fail).
        let selected = select_unvoted_bank(&mut tower, &mut shadow, 10_000);
        assert_eq!(selected, Some((6, s6)));
        assert_eq!(tower.switch_proofs, 1);
        assert_eq!(tower.switch_refused, 0);
    }

    #[test]
    fn switch_refused_without_sufficient_proof() {
        // Same clean split, but the switch fork carries only 30% of stake
        // (heavier than the primary's 10%, so it IS the best): the proof
        // cannot cross 38%, the diverging best is refused, and nothing is
        // voted this round.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(10);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.take(3).copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        let s6 = Hash::new_unique();
        shadow.on_frozen_bank(6, s6, (2, h2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        assert_eq!(select_unvoted_bank(&mut tower, &mut shadow, total), None);
        assert_eq!(tower.switch_refused, 1);
        assert_eq!(tower.switch_proofs, 0);
    }

    #[test]
    fn duplicate_slot_collision_is_conservatively_refused() {
        // A duplicate-slot SIBLING at the voted slot itself: the vendored
        // switching-proof predicate is slot-keyed (upstream BankForks
        // holds one version per slot after duplicate resolution), so the
        // sibling chain's ancestry carries the voted SLOT and the proof
        // votes do not count. The switch is refused conservatively —
        // liveness-only, and the recorded edge for genuine duplicate
        // divergences (rare on mainnet; the A1 corpus saw 36 slots).
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let primary = Hash::new_unique();
        shadow.on_frozen_bank(2, primary, root);
        shadow.add_replayed_votes(&[(primary_voter, 2, primary)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((2, primary))
        );

        // A divergent SIBLING CHAIN off the root: 1 → 2s → 3s, attracting
        // the switchers' stake so its tip (slot 3) becomes HSF best.
        let sibling2 = Hash::new_unique();
        let sibling3 = Hash::new_unique();
        shadow.on_frozen_bank(2, sibling2, root);
        shadow.on_frozen_bank(3, sibling3, (2, sibling2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 3, sibling3)]);
        }
        assert_eq!(shadow.best(), (3, sibling3));
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected, None, "the collision shape refuses the switch");
        assert!(tower.switch_refused >= 1, "the divergence was counted");
    }

    #[test]
    fn gossip_votes_park_until_their_version_freezes() {
        // The vendored UnfrozenGossipVerifiedVoteHashes wiring: a verified
        // gossip vote for a not-yet-frozen bank parks; freezing the exact
        // (slot, hash) drains it into the latest-votes map where the
        // switch assembly reads it. The shape is decisive: 3 switchers'
        // replayed votes alone (30%) cannot cross the 38% switch
        // threshold — only the parked fourth gossip vote (40%) makes the
        // proof assemble.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(10);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let rest: Vec<Pubkey> = iter.copied().collect();
        let replayed_switchers: Vec<Pubkey> = rest[..3].to_vec();
        let gossip_switcher = rest[3];
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The fourth switcher's vote arrives through GOSSIP before the
        // sibling tip is frozen: it parks (bank not frozen), and the
        // subtree carries no gossip weight.
        let s6 = Hash::new_unique();
        shadow.add_gossip_votes(&[(gossip_switcher, 6, s6)]);
        assert_eq!(shadow.best(), (3, h3), "gossip never weights subtrees");

        // The sibling tip freezes (draining the parked vote into the
        // latest-votes map) and the three replayed switchers vote it —
        // subtree 300 > 100 flips the best. The proof: 300 replayed +
        // 100 parked gossip = 40% > 38%, and the (long-expired) lockouts
        // let the switch through.
        shadow.on_frozen_bank(6, s6, (2, h2));
        for voter in &replayed_switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(
            selected,
            Some((6, s6)),
            "the drained gossip vote carried the proof across 38%"
        );
        assert_eq!(tower.switch_proofs, 1);
    }

    #[test]
    fn shallow_threshold_failures_do_not_veto() {
        // Upstream `can_vote_on_candidate_bank` ignores the depth-4/5
        // SWITCH_FORK_THRESHOLD experiment checks for voting purposes
        // (only `vote_depth >= threshold_depth` vetoes); the shadow's
        // extracted predicate must match.
        use bm_parity::vendored::tower_selection::{ThresholdDecision, VOTE_THRESHOLD_DEPTH};

        let decisions = [
            ThresholdDecision::FailedThreshold(4, 0),
            ThresholdDecision::FailedThreshold(5, 10),
        ];
        assert!(!threshold_vetoes(&decisions), "shallow checks are log-only");
        assert!(threshold_vetoes(&[
            ThresholdDecision::FailedThreshold(4, 0),
            ThresholdDecision::FailedThreshold(VOTE_THRESHOLD_DEPTH as u64, 0),
        ]));
        assert!(!threshold_vetoes(&[ThresholdDecision::PassedThreshold]));
    }

    #[test]
    fn duplicate_votes_from_one_voter_in_a_batch_keep_the_latest() {
        // Live regression (2026-09-04 resume, slot 444345916): a slot
        // carried two vote txs from one validator and the vendored HSF
        // asserted its one-vote-per-pubkey-per-batch invariant. The dedup
        // keeps the voter's LATEST vote (upstream semantic).
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let root = shadow.hsf().tree_root();
        let h2 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        let _ = shadow.add_replayed_votes(&[]);
        // Two votes in ONE batch: an older 2-vote then a 3-vote on a chain
        // that does not exist — the latest (3) wins without asserting.
        shadow.on_frozen_bank(3, Hash::new_unique(), (2, h2));
        let best = shadow.add_replayed_votes(&[(voter, 2, h2), (voter, 3, Hash::new_unique())]);
        assert_eq!(best.0, 3);
    }
}
