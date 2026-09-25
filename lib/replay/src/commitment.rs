//! Cluster optimistic-confirmation tracker — bm's port of agave's exact-hash
//! `confirmed` commitment source (`core/src/cluster_info_vote_listener.rs::
//! track_optimistic_confirmation_vote` + the slot-keyed publication of
//! `rpc/src/optimistically_confirmed_bank_tracker.rs`).
//!
//! `confirmed` is the highest slot whose exact `(slot, bank hash)` received
//! direct last-vote attestations from strictly more than two-thirds of the
//! epoch stake. The tally is the shared per-`(slot, hash)` distinct-voter
//! `SlotConfirm` with the truncated `VoteStakeTracker` crossing test
//! (`old_stake <= floor(total * 2/3) < new_stake`). Votes for descendants do
//! NOT count toward an ancestor — that is the subtree-weight domain, not this
//! tally.
//!
//! Vote sources match the observer-bank design's input table exactly:
//!
//! - successfully REPLAYED votes (`SlotOutcome::votes`, scanned from executed
//!   transactions), and
//! - VERIFIED gossip votes (`bin/bm::vote_listener`: full sigverify plus
//!   authorized-voter-is-signer).
//!
//! Raw votes peeked from unreplayed descendant blocks are deliberately NOT fed
//! here — under the design they carry no commitment role.
//!
//! ## Experimental publication override
//!
//! `enable_confirmation_first` additionally requires the attested bank hash to
//! have executed before publication. The binary on the experimental branch
//! enables this policy; the legacy constructor retains the reference behavior
//! below for differential fixtures. Exact block-ID admission is supplementary
//! evidence, not a different optimistic-confirmation threshold or root source.
//!
//! ## Reference publication is slot-keyed, after the bank exists
//!
//! agave's notification carries only the slot, and `notify_or_defer` publishes
//! on bank freeze without re-checking the hash (Phase 4 re-key, 2026-09-04):
//! a crossing becomes externally visible when bm has FROZEN a bank at that
//! slot — the canonical executed bank or a speculative sibling version
//! ([`Self::note_frozen`]). If `(slot, H)` crossed the tally while bm holds a
//! frozen `(slot, H')`, bm publishes the slot anyway and serves H' — exactly
//! as the slot-keyed reference would; the exact-hash discipline lives in the
//! tally, not the freeze gate. Crossings on slots bm never freezes stay
//! pending (fail-closed). Frozen slots are remembered so catch-up votes can
//! publish immediately. A commit proves only its own exact slot froze, not
//! every slot below the frontier ([`Self::note_committed`]).
//!
//! The tracker is session-local RAM state (the design's RAM confirmed chain
//! input): it is not checkpointed. A restart re-seeds visibility at the
//! checkpoint slot in the caller; the tracker seeds that exact frozen slot
//! and re-crosses from live votes.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bm_shred::EpochStakeCatalog;
use bm_shred::vote_tally::{SlotConfirm, VoteOutcome};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::metrics::{
    COMMITMENT_CAPACITY_REJECTED, COMMITMENT_INTAKE_ENTRIES, COMMITMENT_RESERVED_BYTES,
    COMMITMENT_RETAINED_ENTRIES,
};

/// Unknown future votes are bounded even while execution/root admission pauses.
const CONFIRMED_RETENTION: usize = 8192;
const MAX_VOTE_INTAKE: usize = 1 << 19;
const VOTE_INTAKE_BYTES: u64 = 512;
// Unknown-bank growth must stop before the shared hard cap. Frozen-bank
// confirmations release retained state and have priority over optional gossip.
const OPTIONAL_VOTE_INTAKE: usize = MAX_VOTE_INTAKE * 3 / 4;

/// How far behind bm's committed frontier a vote's slot may lie and still
/// count. During catch-up the votes attesting slot S execute inside blocks bm
/// replays only AFTER committing S — those votes must still tally and confirm
/// S (Agave's pending notifications publish the same way). Far-stale votes
/// (the long tail behind a fast frontier) are dropped-counted, mirroring the
/// oracle's `RETENTION_SLOTS` discipline.
const VOTE_RETENTION_SLOTS: Slot = 8192;

#[derive(Default, Clone, Copy)]
pub struct CommitmentStats {
    /// `(slot, hash)` crossings latched (each slot at most once).
    pub confirmed_total: u64,
    /// Votes dropped because their slot is outside the retained window
    /// behind the committed frontier.
    pub stale_votes: u64,
    /// Votes whose slot's epoch had no stake context (mirrors agave dropping
    /// votes whose epoch stakes are unavailable).
    pub unknown_epoch_votes: u64,
    /// Crossings that latched before an exact-slot freeze was recorded.
    pub pending_publications: u64,
    /// Votes refused under retained-evidence pressure; frozen-bank loss is fatal.
    pub capacity_votes: u64,
}

/// Pinned commitment_service.rs:54-64,246-303: one frozen bank's live vote
/// accounts supply BOTH root weights and denominator. Gossip roots are not
/// bank-state evidence and never authorize durability.
#[derive(Default)]
struct RootAggregation {
    supermajority_root: Slot,
    source_bank: Option<(Slot, Hash)>,
}

pub struct CommitmentTracker {
    pub(crate) admission: Option<crate::replay_admission::AdmissionEvidence>,
    /// Per-slot distinct-voter tallies, held until the >2/3 crossing latches
    /// (then dropped; `confirmed` preserves the latch), or until vote age-out.
    tallies: HashMap<Slot, SlotConfirm>,
    /// Latched `(slot -> crossing hash)`, ascending. Also suppresses repeated
    /// votes after the tally is dropped; live-window latches must not evict.
    confirmed: BTreeMap<Slot, Hash>,
    /// Independent exact-hash 52% evidence. Never a confirmed pointer or root.
    duplicate_confirmed: BTreeMap<Slot, Hash>,
    /// First pinned split observed by the tally — see
    /// [`Self::conflicting_duplicate_confirmed`]. Sticky.
    conflicting_duplicate_confirmed: Option<(Slot, Hash, Hash)>,
    /// Crossed but not yet frozen-at-slot; published (removed) when bm
    /// freezes a bank at the slot ([`Self::note_frozen`]) or commits that
    /// exact slot ([`Self::note_committed`]). Kept separately from
    /// `confirmed` so `confirmed_slot()` reports only VISIBLE confirmations,
    /// matching agave's freeze-gated visibility.
    pending: BTreeSet<Slot>,
    /// Exact slots with a recorded frozen bank, regardless of bank hash.
    /// Retained throughout the vote window for late catch-up crossings.
    frozen: BTreeSet<Slot>,
    /// The highest VISIBLE confirmed slot — the monotone max of every
    /// publication path (freeze-keyed, exact commit, and the
    /// already-frozen crossing return). This, not the frontier-clamped
    /// map range, is the `confirmed` commitment tip.
    visible_tip: Option<Slot>,
    /// bm's committed frontier, used for vote retention and finalized clamping.
    committed_frontier: Slot,
    applied_floor: Slot,
    /// Vote-account root aggregation backing the finalized commitment.
    roots: RootAggregation,
    stake_catalog: EpochStakeCatalog,
    stats: CommitmentStats,
    budget: Option<Arc<crate::overlay::RetainedBudget>>,
    tally_charges: HashMap<Slot, crate::overlay::RetainedCharge>,
    tracked_slots: BTreeSet<Slot>,
    vote_intake: HashMap<Slot, HashMap<(Hash, Pubkey), Option<crate::overlay::RetainedCharge>>>,
    intake_len: usize,
    metadata_charge: Option<crate::overlay::RetainedCharge>,
    evidence_failed: Option<&'static str>,
    last_capacity_log: Option<Instant>,
}

impl CommitmentTracker {
    pub fn new(committed_frontier: Slot, stake_catalog: EpochStakeCatalog) -> Self {
        Self {
            admission: None,
            tallies: HashMap::new(),
            confirmed: BTreeMap::new(),
            duplicate_confirmed: BTreeMap::new(),
            conflicting_duplicate_confirmed: None,
            pending: BTreeSet::new(),
            // Only the bootstrap/checkpoint bank is known frozen on startup;
            // a snapshot does not establish banks for every earlier slot.
            frozen: BTreeSet::from([committed_frontier]),
            visible_tip: None,
            committed_frontier,
            applied_floor: committed_frontier,
            roots: RootAggregation {
                // The bootstrap/checkpoint slot is a cluster supermajority
                // root by definition (a finalized snapshot root): seeding
                // the aggregation baseline keeps root application from
                // starving during a fresh leg's gossip warmup (the
                // 2026-09-04 A1 OOM: nothing sealed while catch-up
                // replayed ~100 slots/s and the unsealed RAM layer grew to
                // the whole box before any gossip roots arrived).
                supermajority_root: committed_frontier,
                ..RootAggregation::default()
            },
            stake_catalog,
            stats: CommitmentStats::default(),
            budget: None,
            tally_charges: HashMap::new(),
            tracked_slots: BTreeSet::new(),
            vote_intake: HashMap::new(),
            intake_len: 0,
            metadata_charge: None,
            evidence_failed: None,
            last_capacity_log: None,
        }
    }

    /// Enable the experimental admission policy before listener/feed startup.
    pub fn enable_confirmation_first(&mut self, speculative: bool) {
        assert!(self.tallies.is_empty() && self.budget.is_none());
        self.admission = Some(crate::replay_admission::AdmissionEvidence::new(speculative));
    }

    fn tally_bytes(&self, voters: usize) -> u64 {
        // Includes up to two signed ID bindings per voter, source bits, weight
        // maps and hash-map capacity slack, reserved BEFORE identity insertion.
        voters as u64 * if self.admission.is_some() { 2048 } else { 512 }
    }

    pub fn observe_identified_vote(
        &mut self,
        vote: crate::replay_admission::IdentifiedVote,
        source: crate::replay_admission::VoteSource,
    ) -> (Option<Slot>, VoteOutcome) {
        let (visible, outcome) =
            self.observe_vote_with_outcome(vote.voter, vote.slot, vote.bank_hash);
        if self
            .tallies
            .get(&vote.slot)
            .is_some_and(|t| t.contains_vote(&vote.voter, &vote.bank_hash))
            && let Some(context) = self.stake_catalog.for_slot(vote.slot)
            && let Some(admission) = &mut self.admission
        {
            admission.observe(
                vote,
                source,
                context.stakes().get(&vote.voter).copied().unwrap_or(0),
                bm_shred::vote_tally::supermajority_stake(context.total_stake().get()),
            );
        }
        // A late certificate may expose a mismatch with an already frozen bank.
        // Do not let that same listener tick publish a misleading notification.
        (visible.filter(|_| !self.evidence_failed()), outcome)
    }

    fn publication_ready(&self, slot: Slot) -> bool {
        self.frozen.contains(&slot)
            && self.admission.as_ref().is_none_or(|admission| {
                admission.failure.is_none()
                    && self
                        .confirmed
                        .get(&slot)
                        .is_some_and(|hash| admission.has_hash(slot, *hash))
            })
    }

    pub(crate) fn note_computed_bank(&mut self, slot: Slot, block_id: Hash, hash: Hash) {
        if let Some(admission) = &mut self.admission {
            admission.note_computed(slot, block_id, hash);
        }
    }

    /// Attach the shared pool after bootstrap, including any gossip tallies
    /// accumulated before the account store existed. This retains no account pin.
    pub(crate) fn bind_retention_budget(
        &mut self,
        store: &crate::overlay::OverlayStore,
    ) -> Result<(), crate::overlay::OverlayError> {
        assert!(self.budget.is_none(), "commitment budget already attached");
        let budget = store.retention_budget();
        let result = (|| {
            let metadata = budget.reserve(3 * crate::observer::MAX_OBSERVER_BANKS as u64 * 1024)?;
            let mut charges = HashMap::new();
            let mut intake_charges = Vec::new();
            assert!(
                self.vote_intake
                    .keys()
                    .all(|slot| self.tallies.contains_key(slot)),
                "accepted intake lacks its tally"
            );
            let mut slots: Vec<_> = self.tallies.keys().copied().collect();
            // Bind optional state first, then let required state use headroom.
            // Nothing is installed until EVERY accepted record is charged.
            slots.sort_unstable_by_key(|slot| (self.frozen.contains(slot), *slot));
            for slot in slots {
                let voters = self
                    .stake_catalog
                    .for_slot(slot)
                    .expect("retained tally epoch")
                    .records()
                    .len();
                charges.insert(
                    slot,
                    self.reserve_vote_bytes(&budget, slot, self.tally_bytes(voters))?,
                );
                if let Some(votes) = self.vote_intake.get(&slot) {
                    for &key in votes.keys() {
                        intake_charges.push((
                            slot,
                            key,
                            self.reserve_vote_bytes(&budget, slot, VOTE_INTAKE_BYTES)?,
                        ));
                    }
                }
            }
            self.metadata_charge = Some(metadata);
            self.tally_charges = charges;
            for (slot, key, charge) in intake_charges {
                self.vote_intake
                    .get_mut(&slot)
                    .unwrap()
                    .insert(key, Some(charge));
            }
            self.budget = Some(budget.clone());
            Ok(())
        })();
        result.inspect_err(|error| {
            let ceiling = match error {
                crate::overlay::OverlayError::RetentionExceeded { limit, .. }
                    if *limit == budget.limit() =>
                {
                    "hard"
                }
                crate::overlay::OverlayError::RetentionExceeded { .. } => "soft",
                _ => "none",
            };
            tracing::error!(
                reason = "bind_budget",
                ceiling,
                ?error,
                global_used_now = budget.used(),
                global_limit = budget.limit(),
                optional_ceiling = budget.limit() * 3 / 4,
                tallies = self.tallies.len(),
                intake_entries = self.intake_len,
                "cannot bind accepted confirmation evidence; no evidence discarded"
            );
        })
    }

    fn reserve_vote_bytes(
        &self,
        budget: &Arc<crate::overlay::RetainedBudget>,
        slot: Slot,
        bytes: u64,
    ) -> Result<crate::overlay::RetainedCharge, crate::overlay::OverlayError> {
        if self.frozen.contains(&slot) {
            budget.reserve_as(crate::overlay::RetainedOwner::Commitment, bytes)
        } else {
            budget.reserve_below_as(
                crate::overlay::RetainedOwner::Commitment,
                bytes,
                budget.limit() * 3 / 4,
            )
        }
    }

    pub(crate) fn evidence_failed(&self) -> bool {
        self.evidence_failure_reason().is_some()
    }

    pub(crate) fn evidence_failure_reason(&self) -> Option<&'static str> {
        self.evidence_failed
            .or_else(|| self.admission.as_ref().and_then(|a| a.failure))
    }

    fn reject_capacity(
        &mut self,
        slot: Slot,
        reason: &'static str,
        epoch_voters: Option<usize>,
        budget_error: Option<&crate::overlay::OverlayError>,
    ) {
        self.stats.capacity_votes += 1;
        let required = self.frozen.contains(&slot);
        let ceiling = if budget_error.is_none() {
            "entries"
        } else if required {
            "hard"
        } else {
            "soft"
        };
        ::metrics::counter!(COMMITMENT_CAPACITY_REJECTED,
            "reason" => reason, "required" => if required { "true" } else { "false" }, "ceiling" => ceiling)
        .increment(1);
        let first_required_failure = required && self.evidence_failed.is_none();
        if first_required_failure {
            self.evidence_failed = Some(reason);
        }
        if first_required_failure
            || (budget_error.is_some()
                && self
                    .last_capacity_log
                    .is_none_or(|last| last.elapsed() >= Duration::from_secs(10)))
        {
            self.last_capacity_log = Some(Instant::now());
            let required_intake: usize = self
                .vote_intake
                .iter()
                .filter(|(slot, _)| self.frozen.contains(slot))
                .map(|(_, votes)| votes.len())
                .sum();
            tracing::warn!(reason, required, ceiling, slot, ?epoch_voters, ?budget_error,
                global_used_now = ?self.budget.as_ref().map(|budget| budget.used()),
                global_limit = ?self.budget.as_ref().map(|budget| budget.limit()),
                optional_ceiling = ?self.budget.as_ref().map(|budget| budget.limit() * 3 / 4),
                intake_entries = self.intake_len, intake_limit = MAX_VOTE_INTAKE,
                optional_intake_entries = self.intake_len - required_intake,
                required_intake_entries = required_intake,
                tallies = self.tallies.len(), tracked_slots = self.tracked_slots.len(),
                oldest_tally_slot = ?self.tallies.keys().min(), newest_tally_slot = ?self.tallies.keys().max(),
                frozen_slots = self.frozen.len(), pending = self.pending.len(),
                confirmed = self.confirmed.len(), duplicate_confirmed = self.duplicate_confirmed.len(),
                metadata_bytes = self.metadata_charge.as_ref().map_or(0, |charge| charge.bytes()),
                tally_bytes = self.tally_charges.values().map(|charge| charge.bytes()).sum::<u64>(),
                applied_floor = self.applied_floor, committed_frontier = self.committed_frontier,
                "confirmation evidence admission refused");
        }
    }

    pub(crate) fn emit_retention_metrics(&self) {
        for (map, len) in [
            ("tallies", self.tallies.len()),
            ("tracked_slots", self.tracked_slots.len()),
            ("frozen_slots", self.frozen.len()),
            ("pending", self.pending.len()),
            ("confirmed", self.confirmed.len()),
            ("duplicate_confirmed", self.duplicate_confirmed.len()),
        ] {
            ::metrics::gauge!(COMMITMENT_RETAINED_ENTRIES, "map" => map).set(len as f64);
        }
        let required: usize = self
            .vote_intake
            .iter()
            .filter(|(slot, _)| self.frozen.contains(slot))
            .map(|(_, votes)| votes.len())
            .sum();
        ::metrics::gauge!(COMMITMENT_INTAKE_ENTRIES, "required" => "true").set(required as f64);
        ::metrics::gauge!(COMMITMENT_INTAKE_ENTRIES, "required" => "false")
            .set((self.intake_len - required) as f64);
        ::metrics::gauge!(COMMITMENT_RESERVED_BYTES, "kind" => "metadata").set(
            self.metadata_charge
                .as_ref()
                .map_or(0, |charge| charge.bytes()) as f64,
        );
        ::metrics::gauge!(COMMITMENT_RESERVED_BYTES, "kind" => "tallies").set(
            self.tally_charges
                .values()
                .map(|charge| charge.bytes())
                .sum::<u64>() as f64,
        );
        let intake_bytes = self
            .budget
            .as_ref()
            .map_or(0, |_| self.intake_len as u64 * VOTE_INTAKE_BYTES);
        ::metrics::gauge!(COMMITMENT_RESERVED_BYTES, "kind" => "intake").set(intake_bytes as f64);
    }

    /// Fold one attested `(voter, voted_slot, bank_hash)` vote into the exact
    /// tally. Returns the slot whose >2/3 crossing just latched AND is
    /// VISIBLE NOW (bm already froze a bank at that exact slot); otherwise
    /// the crossing pends until [`Self::note_frozen`] or an exact commit.
    /// Votes far behind the frontier are dropped-counted; an unknown-epoch
    /// slot credits zero stake (never crosses).
    pub fn observe_vote(&mut self, voter: Pubkey, slot: Slot, hash: Hash) -> Option<Slot> {
        self.observe_vote_with_outcome(voter, slot, hash).0
    }

    /// [`Self::observe_vote`] plus the kernel tally outcome, so the gossip
    /// listener can enforce the pinned verified-vote forwarding gate
    /// (`cluster_info_vote_listener.rs:764-770`: `is_gossip_vote && is_new
    /// && stake > 0`) without re-tallying. Early intake rejections report the
    /// all-default outcome (`counted == false`): they never reached the
    /// kernel, exactly the pin's "not new" there.
    pub fn observe_vote_with_outcome(
        &mut self,
        voter: Pubkey,
        slot: Slot,
        hash: Hash,
    ) -> (Option<Slot>, bm_shred::vote_tally::VoteOutcome) {
        // Deliberate boundary deviation from the pinned admission gate:
        // agave rejects `last_vote_slot <= root` outright
        // (`cluster_info_vote_listener.rs:740`); bm admits a vote at exactly
        // the applied floor (`slot == applied_floor`) so root advancement —
        // not intake — adjudicates the boundary slot's evidence.
        if slot < self.applied_floor
            || (slot <= self.committed_frontier.saturating_sub(VOTE_RETENTION_SLOTS)
                && !self.frozen.contains(&slot))
            || (slot
                > self
                    .committed_frontier
                    .max(self.applied_floor)
                    .saturating_add(VOTE_RETENTION_SLOTS)
                && !self.frozen.contains(&slot))
        {
            self.stats.stale_votes += 1;
            return (None, VoteOutcome::default());
        }
        // No early-out on an already-supermajority-confirmed slot: late votes
        // still tally so a second DISTINCT 52% crossing stays observable (the
        // optimistic-stop must not mask the pinned split signal); only the
        // publication side is gated below. That re-observation is
        // admission-free — no intake charge, no tracked_slots/pending
        // re-insertion — so the terminal intake cap is spent only on
        // undecided slots. The retained tally is bounded (voters ×
        // MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT hashes) and retires with the
        // applied root like every other retained map.
        let already_confirmed = self.confirmed.contains_key(&slot);
        if !self.frozen.contains(&slot)
            && !self.tallies.contains_key(&slot)
            && self.tracked_slots.len() >= CONFIRMED_RETENTION
        {
            self.reject_capacity(slot, "slot_cap", None, None);
            return (None, VoteOutcome::default());
        }
        let context = match self.stake_catalog.for_slot(slot) {
            Some(context) => context,
            None => {
                self.stats.unknown_epoch_votes += 1;
                return (None, VoteOutcome::default());
            }
        };
        let stake = context.stakes().get(&voter).copied().unwrap_or(0);
        if stake == 0 {
            // Outcome-equivalent to the pin's budget-charged zero-stake tracking: voter stake cannot change within an epoch.
            return (None, VoteOutcome::default());
        }
        let total = context.total_stake().get();
        let duplicate_threshold = bm_shred::vote_tally::threshold_stake(total);
        let supermajority_threshold = bm_shred::vote_tally::supermajority_stake(total);
        // Confirmed-slot re-observation never charges intake: it is split
        // detection on already-adjudicated evidence, not new intake the
        // terminal cap must govern.
        let new_intake = !already_confirmed
            && !self
                .vote_intake
                .get(&slot)
                .is_some_and(|votes| votes.contains_key(&(hash, voter)));
        if new_intake && self.intake_len >= MAX_VOTE_INTAKE {
            self.reject_capacity(slot, "intake_cap", Some(context.records().len()), None);
            return (None, VoteOutcome::default());
        }
        if new_intake && !self.frozen.contains(&slot) && self.intake_len >= OPTIONAL_VOTE_INTAKE {
            self.reject_capacity(
                slot,
                "optional_intake_headroom",
                Some(context.records().len()),
                None,
            );
            return (None, VoteOutcome::default());
        }
        let intake_charge = match self
            .budget
            .as_ref()
            .filter(|_| new_intake)
            .map(|budget| self.reserve_vote_bytes(budget, slot, VOTE_INTAKE_BYTES))
            .transpose()
        {
            Ok(charge) => charge,
            Err(error) => {
                self.reject_capacity(
                    slot,
                    "intake_budget",
                    Some(context.records().len()),
                    Some(&error),
                );
                return (None, VoteOutcome::default());
            }
        };
        if !self.tallies.contains_key(&slot)
            && let Some(budget) = &self.budget
        {
            match self.reserve_vote_bytes(budget, slot, self.tally_bytes(context.records().len())) {
                Ok(charge) => {
                    self.tally_charges.insert(slot, charge);
                }
                Err(error) => {
                    self.reject_capacity(
                        slot,
                        "tally_budget",
                        Some(context.records().len()),
                        Some(&error),
                    );
                    return (None, VoteOutcome::default());
                }
            }
        }
        let tally = self.tallies.entry(slot).or_default();
        if new_intake {
            self.vote_intake
                .entry(slot)
                .or_default()
                .insert((hash, voter), intake_charge);
            self.intake_len += 1;
        }
        if !already_confirmed {
            self.tracked_slots.insert(slot);
        }
        let outcome = tally.add(
            voter,
            hash,
            stake,
            duplicate_threshold,
            supermajority_threshold,
        );
        if let Some(crossed) = outcome.newly_duplicate_crossed
            && let Some(&latched) = self.duplicate_confirmed.get(&slot)
            && latched != crossed
        {
            if self.conflicting_duplicate_confirmed.is_none() {
                self.conflicting_duplicate_confirmed = Some((slot, latched, crossed));
            }
            tracing::error!(
                slot,
                latched = %latched,
                crossed = %crossed,
                "conflicting duplicate confirmation: a second distinct hash crossed the 52% \
                 cutoff for an already-latched slot — the cluster cannot be split this way \
                 without a massive turbine failure (pinned replay_stage.rs:2660-2666 asserts \
                 fatal)"
            );
        }
        if already_confirmed {
            // The >2/3 latches stand; only the split check above ran for this
            // late vote.
            return (None, outcome);
        }
        if outcome.newly_confirmed {
            self.duplicate_confirmed
                .insert(slot, tally.confirmed().expect("52% crossing"));
        }
        if !outcome.newly_supermajority_confirmed {
            return (None, outcome);
        }
        let crossing_hash = tally
            .optimistically_confirmed()
            .expect("crossing just latched");
        self.confirmed.insert(slot, crossing_hash);
        self.stats.confirmed_total += 1;
        // Publication releases terminal intake, not protocol evidence. Retain
        // partial hash stakes, consumed voter allowances and their reservation
        // until root retirement so late crossings use the same native history.
        self.intake_len -= self
            .vote_intake
            .remove(&slot)
            .map_or(0, |votes| votes.len());
        if self.publication_ready(slot) {
            // This includes speculative siblings above the committed frontier.
            self.visible_tip = self.visible_tip.max(Some(slot));
            return (Some(slot), outcome);
        }
        self.pending.insert(slot);
        self.stats.pending_publications += 1;
        (None, outcome)
    }

    /// Record that bm FROZE a bank at `slot` — the canonical executed bank
    /// or a speculative sibling version — and publish the slot's pending
    /// crossing if one latched (agave `notify_or_defer`'s freeze-gated
    /// publication, Phase 4 re-key: slot-keyed, no hash re-check — bm serves
    /// whatever bank it froze at the slot). Exact-slot: crossings on other
    /// still-unfrozen slots stay pending even below this one.
    pub fn note_frozen(&mut self, slot: Slot) -> Vec<Slot> {
        if slot < self.applied_floor {
            return Vec::new();
        }
        assert!(
            self.frozen.contains(&slot)
                || self.frozen.len() < crate::observer::MAX_OBSERVER_BANKS + 1,
            "frozen commitment evidence exceeds bank admission capacity"
        );
        self.frozen.insert(slot);
        if self.publication_ready(slot) && self.pending.remove(&slot) {
            self.visible_tip = self.visible_tip.max(Some(slot));
            vec![slot]
        } else {
            Vec::new()
        }
    }

    /// Record that bm committed `slot`, which proves that exact bank froze.
    /// Normally [`Self::note_frozen`] already published it; preserve the exact
    /// commit publication path for callers, but never infer skipped-slot banks
    /// from the frontier. Advances vote retention, not the applied root.
    pub fn note_committed(&mut self, slot: Slot) -> Vec<Slot> {
        if slot <= self.committed_frontier {
            return Vec::new();
        }
        self.committed_frontier = slot;
        self.prune();
        self.note_frozen(slot)
    }

    /// Capture must come from the exact selected bank before workspace rollback.
    /// The feed verifies that this bank actually descends from the proposed root.
    pub fn observe_bank_roots(
        &mut self,
        bank: (Slot, Hash),
        mut rooted_stake: Vec<(Slot, u64)>,
        total: u64,
    ) -> Option<Slot> {
        rooted_stake.sort_by(|a, b| a.0.cmp(&b.0).reverse());
        let mut stake_sum = 0u64;
        let mut highest = 0u64;
        for (root, stake) in rooted_stake {
            stake_sum = stake_sum
                .checked_add(stake)
                .expect("bank root stake overflow");
            if (stake_sum as f64 / total as f64) > bm_shred::vote_tally::SUPERMAJORITY_THRESHOLD {
                highest = root;
                break;
            }
        }
        if highest > self.roots.supermajority_root {
            self.roots.supermajority_root = highest;
            self.roots.source_bank = Some(bank);
            Some(highest)
        } else {
            None
        }
    }

    /// The visible finalized slot: the supermajority root, clamped to bm's
    /// committed frontier (agave resolves finalized within its bank forks;
    /// bm never serves a slot it has not committed).
    pub fn finalized_slot(&self) -> Slot {
        self.roots.supermajority_root.min(self.committed_frontier)
    }

    /// The highest observed supermajority root, UNCLAMPED — the feed's
    /// root-application input (clamped to bm's committed frontier there,
    /// verified against the confirmed chain, then applied to the durable
    /// delta).
    pub fn supermajority_root(&self) -> Slot {
        self.roots.supermajority_root
    }

    pub fn root_source_bank(&self) -> Option<(Slot, Hash)> {
        self.roots.source_bank
    }

    /// The admission floor of the stale gate: votes with
    /// `slot < applied_floor` are dropped outright in
    /// [`Self::observe_vote_with_outcome`] ([`Self::note_applied_root`]'s
    /// highest applied root). Slots in `[applied_floor, supermajority_root)`
    /// are still admissible evidence, so exactly-once forwarding state must
    /// be held through that band and pruned only at this floor.
    pub fn applied_floor(&self) -> Slot {
        self.applied_floor
    }

    /// Retire adjudicated evidence and close its intake permanently. Keep the
    /// root's own attestation until the next root so delayed conflicts at that
    /// exact boundary can still be checked by the coordinator.
    pub fn note_applied_root(&mut self, root: Slot) {
        self.applied_floor = self.applied_floor.max(root);
        if let Some(admission) = &mut self.admission {
            admission.prune(self.applied_floor);
        }
        self.tallies.retain(|slot, _| *slot >= self.applied_floor);
        self.tally_charges
            .retain(|slot, _| *slot >= self.applied_floor);
        self.confirmed.retain(|slot, _| *slot >= self.applied_floor);
        self.duplicate_confirmed
            .retain(|slot, _| *slot >= self.applied_floor);
        self.pending.retain(|slot| *slot >= self.applied_floor);
        self.frozen.retain(|slot| *slot >= self.applied_floor);
        self.tracked_slots
            .retain(|slot| *slot >= self.applied_floor);
        self.vote_intake
            .retain(|slot, _| *slot >= self.applied_floor);
        self.intake_len = self.vote_intake.values().map(HashMap::len).sum();
        self.visible_tip = self.visible_tip.max(Some(root));
    }

    /// The highest VISIBLE confirmed slot — the monotone publication tip
    /// (freeze-keyed, so it may lead bm's committed frontier when a
    /// confirmed slot's bank froze ahead of the latch or only exists as a
    /// speculative sibling), if any.
    pub fn confirmed_slot(&self) -> Option<Slot> {
        self.visible_tip
    }

    /// Iterate the latched crossings ascending — the confirmed-chain sync's
    /// pull source (retained crossings, visible or still pending;
    /// the chain records an entry only once its slot's bank froze).
    pub fn confirmed_entries(&self) -> impl Iterator<Item = (Slot, Hash)> + '_ {
        self.confirmed.iter().map(|(&slot, &hash)| (slot, hash))
    }

    /// The crossing hash latched for `slot`, if it crossed.
    pub fn confirmed_hash(&self, slot: Slot) -> Option<Hash> {
        self.confirmed.get(&slot).copied()
    }

    pub(crate) fn duplicate_hash(&self, slot: Slot) -> Option<Hash> {
        self.duplicate_confirmed.get(&slot).copied()
    }

    /// The first conflicting duplicate confirmation observed by the tally: a
    /// second DISTINCT hash crossed the 52% cutoff for a slot whose
    /// `duplicate_confirmed` latch already holds a different hash. The pin
    /// treats that notification as assert-fatal
    /// (`core/src/replay_stage.rs:2660-2666`: the cluster cannot be split to
    /// 52% on two versions without a massive turbine failure); bm records it
    /// here and the feed fails closed on it. Returns
    /// `(slot, latched hash, newly crossed hash)`; sticky — never cleared by
    /// publication or root retirement. The tracker itself never panics.
    pub(crate) fn conflicting_duplicate_confirmed(&self) -> Option<(Slot, Hash, Hash)> {
        self.conflicting_duplicate_confirmed
    }

    /// Crossings awaiting an exact-slot freeze (observability).
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn stats(&self) -> &CommitmentStats {
        &self.stats
    }

    fn prune(&mut self) {
        let stale_through = self.committed_frontier.saturating_sub(VOTE_RETENTION_SLOTS);
        self.tallies.retain(|&slot, _| {
            slot > stale_through
                || self.frozen.contains(&slot)
                || self.duplicate_confirmed.contains_key(&slot)
        });
        self.tally_charges
            .retain(|&slot, _| self.tallies.contains_key(&slot));
        self.vote_intake
            .retain(|slot, _| self.tallies.contains_key(slot));
        self.intake_len = self.vote_intake.values().map(HashMap::len).sum();
        self.tracked_slots.retain(|slot| {
            self.tallies.contains_key(slot)
                || self.confirmed.contains_key(slot)
                || self.duplicate_confirmed.contains_key(slot)
        });
        // Crossings above the applied floor are root-adjudication evidence,
        // even when their votes have aged out. Only root application retires it.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::{EpochStakeContext, EpochStakeRecord};
    use solana_epoch_schedule::EpochSchedule;

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }

    /// 10 voters × 10 stake: duplicate cutoff floor(100·0.52) = 52 (crosses at
    /// 6 voters = 60), supermajority cutoff floor(100·⅔) = 66 (crosses at
    /// 7 voters = 70).
    fn catalog_10() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        let records = (0..10u8)
            .map(|voter| EpochStakeRecord {
                vote_pubkey: pk(voter),
                stake: 10,
                authorized_voter: pk(voter),
            })
            .collect();
        catalog
            .publish(EpochStakeContext::new(0, records).unwrap())
            .unwrap();
        catalog
    }

    #[test]
    fn confirmation_first_requires_matching_execution_and_publishes_once() {
        use crate::replay_admission::{IdentifiedVote, VoteSource};
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.enable_confirmation_first(false);
        tracker.note_computed_bank(101, h(8), h(9));
        assert!(tracker.note_frozen(101).is_empty());
        for voter in 0..7 {
            assert!(
                tracker
                    .observe_identified_vote(
                        IdentifiedVote {
                            voter: pk(voter),
                            slot: 101,
                            bank_hash: h(1),
                            block_id: Some(h(2)),
                        },
                        VoteSource::Gossip
                    )
                    .0
                    .is_none()
            );
        }
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(
            tracker.confirmed_slot(),
            None,
            "other frozen version must not publish"
        );
        tracker.note_computed_bank(101, h(2), h(1));
        assert_eq!(tracker.note_frozen(101), vec![101]);
        assert!(tracker.note_frozen(101).is_empty());
        assert_eq!(tracker.observe_vote(pk(8), 101, h(1)), None);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn confirmation_first_moves_unfrozen_horizon_with_applied_root() {
        use crate::replay_admission::{IdentifiedVote, VoteSource};
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.enable_confirmation_first(true);
        tracker.note_applied_root(10_000);
        for voter in 0..7 {
            tracker.observe_identified_vote(
                IdentifiedVote {
                    voter: pk(voter),
                    slot: 10_001,
                    bank_hash: h(1),
                    block_id: Some(h(2)),
                },
                VoteSource::Replay,
            );
        }
        assert_eq!(
            tracker
                .admission
                .as_ref()
                .unwrap()
                .next_target(10_000)
                .unwrap()
                .slot,
            10_001
        );
        assert_eq!(
            tracker.confirmed_slot(),
            Some(10_000),
            "pending proof is not publication"
        );
    }

    #[test]
    fn confirmation_first_missing_id_and_native_hash_cap_cannot_authorize_work() {
        use crate::replay_admission::{IdentifiedVote, VoteSource};
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.enable_confirmation_first(true);
        for voter in 0..7 {
            for hash in [h(1), h(2)] {
                tracker.observe_identified_vote(
                    IdentifiedVote {
                        voter: pk(voter),
                        slot: 101,
                        bank_hash: hash,
                        block_id: None,
                    },
                    VoteSource::Gossip,
                );
            }
            let (_, outcome) = tracker.observe_identified_vote(
                IdentifiedVote {
                    voter: pk(voter),
                    slot: 101,
                    bank_hash: h(3),
                    block_id: Some(h(4)),
                },
                VoteSource::Replay,
            );
            assert!(outcome.hash_capped);
        }
        assert!(
            tracker
                .admission
                .as_ref()
                .unwrap()
                .next_target(100)
                .is_none()
        );
    }

    #[test]
    fn required_intake_survives_canary_shaped_future_votes_and_advancing_roots() {
        // P1 dd409f6: epoch 1030 had 686 voting records (not the 6,853 live
        // vote accounts or 1,414,712 delegations). Synthetic equal stakes make
        // the allocation/retirement reproduction independent of validator identity.
        let seed = 445_108_670;
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(432_000, 432_000, false));
        let voters: Vec<_> = (0u64..686)
            .map(|index| {
                let mut bytes = [0; 32];
                bytes[..8].copy_from_slice(&index.to_le_bytes());
                Pubkey::new_from_array(bytes)
            })
            .collect();
        catalog
            .publish(
                EpochStakeContext::new(
                    1030,
                    voters
                        .iter()
                        .map(|&voter| EpochStakeRecord {
                            vote_pubkey: voter,
                            stake: 1,
                            authorized_voter: voter,
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        let dir = std::env::temp_dir().join(format!(
            "bm-commitment-canary-{}-{}",
            std::process::id(),
            Hash::new_unique()
        ));
        let (store, worker) = crate::overlay::OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
            0,
        );
        let mut tracker = CommitmentTracker::new(seed, catalog);
        tracker.bind_retention_budget(&store).unwrap();
        let metadata_bytes = store.retained_bytes();
        for step in 0..1_800 {
            let future = seed + 900 + step;
            for &voter in &voters[..300] {
                tracker.observe_vote(voter, future, h(1));
            }
            if step % 2 == 1 {
                let current = seed + step.div_ceil(2);
                tracker.note_committed(current);
                tracker.observe_vote(voters[0], current, h(2));
                assert!(
                    !tracker.evidence_failed(),
                    "future work starved frozen slot {current}: intake={}, tallies={}, shared_bytes={}",
                    tracker.intake_len,
                    tracker.tallies.len(),
                    store.retained_bytes()
                );
                if current > seed + 32 {
                    tracker.note_applied_root(current - 32);
                }
                assert!(tracker.frozen.len() <= 33);
            }
        }
        assert!(
            tracker.stats.capacity_votes > 0,
            "optional intake must be bounded first"
        );
        assert!(store.retained_bytes() < crate::overlay::MAX_RETAINED_BYTES * 3 / 4);
        // Existing optional votes are preserved, not evicted/reset. Once their
        // actual slot freezes, new voters may complete the same tally at pressure.
        let promoted = seed + 901;
        tracker.note_frozen(promoted);
        for &voter in &voters[..458] {
            tracker.observe_vote(voter, promoted, h(1));
        }
        assert_eq!(tracker.confirmed_hash(promoted), Some(h(1)));
        assert!(!tracker.evidence_failed());
        // Confirmed-slot re-observation (the full crossing voter set, both
        // hashes) is admission-free split detection: it must spend none of
        // the terminal intake quota, so the negative control below still
        // fills the quota to exactly the cap on undecided slots.
        let quota_before = tracker.intake_len;
        let capacity_before = tracker.stats.capacity_votes;
        for hash in [h(1), h(2)] {
            for &voter in &voters[..458] {
                tracker.observe_vote(voter, promoted, hash);
            }
        }
        assert_eq!(tracker.intake_len, quota_before);
        assert_eq!(tracker.stats.capacity_votes, capacity_before);

        // Negative control: if protected evidence itself exhausts the unchanged
        // hard quota, the exact refusal remains terminal, even after retirement.
        let mut slots: Vec<_> = tracker.tallies.keys().copied().collect();
        slots.sort_unstable();
        for slot in slots {
            tracker.note_frozen(slot);
            for &voter in &voters[300..456] {
                tracker.observe_vote(voter, slot, h(1));
                if tracker.evidence_failed() {
                    break;
                }
            }
            if tracker.evidence_failed() {
                break;
            }
        }
        assert_eq!(tracker.evidence_failure_reason(), Some("intake_cap"));
        assert_eq!(tracker.intake_len, MAX_VOTE_INTAKE);
        assert!(store.retained_bytes() < crate::overlay::MAX_RETAINED_BYTES * 3 / 4);
        tracker.note_applied_root(seed + 2_700);
        assert!(tracker.tallies.is_empty());
        assert!(tracker.tally_charges.is_empty());
        assert!(tracker.vote_intake.is_empty());
        assert!(tracker.tracked_slots.is_empty());
        assert_eq!(tracker.intake_len, 0);
        assert!(
            tracker.evidence_failed(),
            "root progress cannot forgive lost required evidence"
        );
        assert_eq!(
            store.retained_bytes(),
            metadata_bytes,
            "root retirement releases every dynamic charge"
        );
        drop((tracker, store));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn optional_byte_ceiling_preserves_votes_and_required_progress_without_pressure_release() {
        for spare in [0, VOTE_INTAKE_BYTES] {
            let dir = std::env::temp_dir().join(format!(
                "bm-commitment-soft-{}-{}",
                std::process::id(),
                Hash::new_unique()
            ));
            let (store, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let mut tracker = CommitmentTracker::new(100, catalog_10());
            tracker.bind_retention_budget(&store).unwrap();
            let metadata_bytes = store.retained_bytes();
            for voter in 0..6 {
                tracker.observe_vote(pk(voter), 101, h(1));
            }
            tracker.observe_vote(pk(0), 102, h(2));
            assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
            let budget = store.retention_budget();
            let ceiling = budget.limit() * 3 / 4;
            // Hold other owners' usage steady. Only real tracker retirement
            // below releases headroom; dropping this pressure is not recovery.
            let pressure = budget.reserve(ceiling - budget.used() - spare).unwrap();
            let before = budget.used();
            let metrics = bm_metrics::Collector::default();
            ::metrics::with_local_recorder(&metrics, || tracker.observe_vote(pk(0), 103, h(3)));
            assert!(!tracker.tallies.contains_key(&103));
            assert!(!tracker.vote_intake.contains_key(&103));
            assert_eq!(tracker.intake_len, 7);
            assert_eq!(
                budget.used(),
                before,
                "failed second allocation refunds its intake reservation"
            );
            let reason = if spare == 0 {
                "intake_budget"
            } else {
                "tally_budget"
            };
            assert!(metrics.render().contains(&format!("reason=\"{reason}\"")));
            assert!(metrics.render().contains("ceiling=\"soft\""));
            assert!(!tracker.evidence_failed());
            if spare == 0 {
                tracker.observe_vote(pk(6), 101, h(1));
                assert_eq!(tracker.confirmed_hash(101), None);
                assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
                assert_eq!(
                    tracker.intake_len, 7,
                    "no accepted evidence was discarded or reset"
                );
            }
            let dropped = tracker.stats.capacity_votes;
            tracker.observe_vote(pk(0), 101, h(1));
            assert_eq!(
                tracker.stats.capacity_votes, dropped,
                "duplicates need no reservation"
            );
            assert_eq!(tracker.duplicate_hash(101), Some(h(1)));

            // Both allocations for a NEW frozen tally can use the hard pool.
            tracker.note_frozen(104);
            tracker.observe_vote(pk(0), 104, h(4));
            assert!(tracker.tallies.contains_key(&104));
            assert!(budget.used() > ceiling);
            assert!(!tracker.evidence_failed());
            let mut gossip = crate::frozen_banks::FrozenBanks::default();
            let before_gossip = budget.used();
            assert!(!gossip.admit_gossip(pk(9), 200, h(8), &store));
            assert_eq!(gossip.gossip_len(), 0);
            assert_eq!(budget.used(), before_gossip);
            tracker.note_frozen(101);
            assert_eq!(tracker.observe_vote(pk(6), 101, h(1)), Some(101));
            assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
            assert!(tracker.tally_charges.contains_key(&101));
            assert!(!tracker.vote_intake.contains_key(&101));
            assert!(!tracker.evidence_failed());

            tracker.note_applied_root(105);
            assert_eq!(budget.used(), pressure.bytes() + metadata_bytes);
            assert!(tracker.tallies.is_empty());
            assert_eq!(tracker.intake_len, 0);
            assert!(gossip.admit_gossip(pk(9), 200, h(8), &store));
            drop(gossip);
            assert_eq!(budget.used(), pressure.bytes() + metadata_bytes);
            tracker.observe_vote(pk(0), 106, h(6));
            assert!(
                tracker.tallies.contains_key(&106),
                "actual root retirement reopened optional headroom"
            );
            tracker.note_applied_root(107);
            assert_eq!(budget.used(), pressure.bytes() + metadata_bytes);
            drop((pressure, tracker, store));
            assert_eq!(budget.used(), 0);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn binding_preserves_accepted_evidence_or_refunds_every_reservation_on_failure() {
        for (frozen, spare) in [(false, 0), (true, 0), (false, VOTE_INTAKE_BYTES)] {
            let dir = std::env::temp_dir().join(format!(
                "bm-commitment-bind-{}-{}",
                std::process::id(),
                Hash::new_unique()
            ));
            let (store, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let mut tracker = CommitmentTracker::new(100, catalog_10());
            if frozen {
                tracker.note_frozen(101);
            }
            for voter in 0..6 {
                tracker.observe_vote(pk(voter), 101, h(1));
            }
            let budget = store.retention_budget();
            let ceiling = budget.limit() * 3 / 4;
            let metadata_bytes = 3 * crate::observer::MAX_OBSERVER_BANKS as u64 * 1024;
            let tally_bytes = 10 * 512;
            let pressure = budget
                .reserve(ceiling - metadata_bytes - tally_bytes - 5 * VOTE_INTAKE_BYTES - spare)
                .unwrap();
            let result = tracker.bind_retention_budget(&store);
            if frozen || spare > 0 {
                result.unwrap();
                assert_eq!(budget.used(), ceiling + VOTE_INTAKE_BYTES - spare);
                assert!(tracker.budget.is_some());
                assert!(tracker.vote_intake[&101].values().all(Option::is_some));
                assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
                tracker.note_frozen(101);
                assert_eq!(tracker.observe_vote(pk(6), 101, h(1)), Some(101));
                assert_eq!(
                    budget.used(),
                    pressure.bytes() + metadata_bytes + tally_bytes
                );
            } else {
                assert!(
                    matches!(result, Err(crate::overlay::OverlayError::RetentionExceeded {
                    requested: VOTE_INTAKE_BYTES, used, limit,
                }) if used == ceiling && limit == ceiling)
                );
                assert_eq!(
                    budget.used(),
                    pressure.bytes(),
                    "partial bind never leaves charges installed"
                );
                assert!(tracker.budget.is_none());
                assert!(tracker.metadata_charge.is_none());
                assert!(tracker.tally_charges.is_empty());
                assert!(tracker.vote_intake[&101].values().all(Option::is_none));
                assert_eq!(tracker.tallies.len(), 1);
                assert_eq!(tracker.intake_len, 6);
                assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
                assert_eq!(tracker.confirmed_hash(101), None);
            }
            drop((pressure, tracker, store));
            assert_eq!(budget.used(), 0);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn required_byte_failures_distinguish_intake_from_tally_and_stay_terminal() {
        for (reason, spare) in [("intake_budget", 0), ("tally_budget", 512)] {
            let dir = std::env::temp_dir().join(format!(
                "bm-commitment-failure-{}-{}",
                std::process::id(),
                Hash::new_unique()
            ));
            let (store, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let mut tracker = CommitmentTracker::new(100, catalog_10());
            tracker.bind_retention_budget(&store).unwrap();
            tracker.note_frozen(101);
            // Fault injection for branch discrimination only, not recovery evidence.
            let pressure = store
                .reserve_retained_bytes(
                    crate::overlay::MAX_RETAINED_BYTES - store.retained_bytes() - spare,
                )
                .unwrap();
            let before = store.retained_bytes();
            let metrics = bm_metrics::Collector::default();
            ::metrics::with_local_recorder(&metrics, || tracker.observe_vote(pk(0), 101, h(1)));
            assert_eq!(tracker.evidence_failure_reason(), Some(reason));
            assert_eq!(
                store.retained_bytes(),
                before,
                "failed tally reservation rolls back its intake charge"
            );
            assert!(tracker.tallies.is_empty());
            assert!(tracker.vote_intake.is_empty());
            assert!(metrics.render().contains(&format!("reason=\"{reason}\"")));
            assert!(metrics.render().contains("required=\"true\""));
            assert!(metrics.render().contains("ceiling=\"hard\""));
            tracker.note_applied_root(102);
            assert_eq!(tracker.evidence_failure_reason(), Some(reason));
            drop((pressure, tracker, store));
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn crossing_requires_two_thirds_not_half() {
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        // 6 voters = 60 > 52 (duplicate-confirmed) but NOT > 66.
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(
            tracker.duplicate_hash(101),
            Some(h(7)),
            "60% is exact duplicate evidence only"
        );
        assert_eq!(tracker.supermajority_root(), 0);
        // 7th voter = 70 > 66: the >2/3 crossing latches — but slot 101 is
        // not committed, so it pends rather than publishing.
        assert_eq!(tracker.observe_vote(pk(6), 101, h(7)), None);
        assert_eq!(tracker.pending_len(), 1);
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        assert_eq!(tracker.note_committed(101), vec![101]);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn duplicate_latch_survives_stale_partial_tally_and_retires_only_at_root() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for voter in 0..6 {
            tracker.observe_vote(pk(voter), 101, h(1));
        }
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
        assert_eq!(tracker.confirmed_hash(101), None);
        tracker.note_committed(20_000);
        tracker.note_frozen(101);
        for voter in 0..6 {
            tracker.observe_vote(pk(voter), 101, h(2));
        }
        assert_eq!(
            tracker.duplicate_hash(101),
            Some(h(1)),
            "never reconstruct a new 52% winner"
        );
        // The 60% second hash is a genuine pinned fatal: two distinct hashes
        // cannot both cross 52% without a massive turbine failure
        // (replay_stage.rs:2660-2666). The tracker records the split without
        // panicking and keeps the first latch.
        assert_eq!(
            tracker.conflicting_duplicate_confirmed(),
            Some((101, h(1), h(2)))
        );
        assert_eq!(tracker.confirmed_hash(101), None);
        assert_eq!(tracker.observe_vote(pk(6), 101, h(1)), Some(101));
        tracker.note_applied_root(102);
        assert_eq!(tracker.duplicate_hash(101), None);
        assert_eq!(
            tracker.conflicting_duplicate_confirmed(),
            Some((101, h(1), h(2))),
            "root retirement never clears the recorded split"
        );
        for voter in 0..10 {
            tracker.observe_vote(pk(voter), 101, h(2));
        }
        assert_eq!(tracker.duplicate_hash(101), None);
    }

    #[test]
    fn fresh_tracker_seeds_the_bootstrap_root() {
        // The 2026-09-04 A1 OOM: a fresh leg's root aggregation warmed for
        // minutes while catch-up sealed nothing. The bootstrap slot is a
        // cluster root by definition — seeded as the baseline.
        let tracker = CommitmentTracker::new(444000000, catalog_10());
        assert_eq!(tracker.supermajority_root(), 444000000);
        assert_eq!(tracker.finalized_slot(), 444000000);
    }

    #[test]
    fn crossing_before_freeze_pends_until_freeze() {
        // Design acceptance test 5: the >2/3 crossing arrives while no bank
        // is frozen at the slot; the notification stays pending and becomes
        // externally visible only when a frozen bank exists there — even a
        // speculative SIBLING version publishes it (slot-keyed).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.pending_len(), 1);
        // A DIFFERENT version froze at the slot (slot-keyed visibility, no
        // hash re-check).
        assert_eq!(tracker.note_frozen(103), vec![103]);
        assert_eq!(tracker.confirmed_slot(), Some(103));
        assert_eq!(tracker.pending_len(), 0);
        // Idempotent: a second freeze notification publishes nothing.
        assert!(tracker.note_frozen(103).is_empty());
    }

    #[test]
    fn crossing_after_sibling_freeze_above_commit_is_immediately_visible() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // The sibling froze before any votes arrived. Freeze carries no hash:
        // visibility does not depend on matching the later attested version.
        assert!(tracker.note_frozen(104).is_empty());
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 104, h(4)), None);
        }
        assert_eq!(tracker.observe_vote(pk(6), 104, h(4)), Some(104));
        assert_eq!(tracker.confirmed_slot(), Some(104));
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(tracker.stats().pending_publications, 0);
        assert!(tracker.note_frozen(104).is_empty());
        assert!(tracker.note_committed(104).is_empty());
        assert!(tracker.note_frozen(102).is_empty());
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 102, h(2)), None);
        }
        // A lower, distinct crossing still notifies without lowering the tip.
        assert_eq!(tracker.observe_vote(pk(6), 102, h(2)), Some(102));
        assert_eq!(tracker.confirmed_slot(), Some(104));
    }

    #[test]
    fn repeated_votes_never_recross_pending_or_visible_slots() {
        for freeze_first in [false, true] {
            let mut tracker = CommitmentTracker::new(100, catalog_10());
            if freeze_first {
                assert!(tracker.note_frozen(101).is_empty());
            }
            for i in 0..7u8 {
                tracker.observe_vote(pk(i), 101, h(7));
            }
            // Repeated source batches cannot replace the first crossing hash
            // or re-cross its retained tally. A conflicting
            // hash that crosses 52% again is the pinned fatal: the flag
            // records it while every latch stays put.
            for hash in [h(7), h(8)] {
                for i in 0..10u8 {
                    assert_eq!(tracker.observe_vote(pk(i), 101, hash), None);
                }
            }
            assert_eq!(
                tracker.conflicting_duplicate_confirmed(),
                Some((101, h(7), h(8))),
                "the second distinct 52% crossing is the pinned fatal"
            );
            assert_eq!(tracker.stats().confirmed_total, 1);
            assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
            assert!(
                tracker.tallies.contains_key(&101),
                "late re-votes use the retained tally for split detection; latches unchanged"
            );
            assert_eq!(
                tracker.intake_len, 0,
                "confirmed-slot re-observation charges no intake"
            );
            assert!(!tracker.vote_intake.contains_key(&101));
            assert_eq!(
                tracker.pending_len(),
                usize::from(!freeze_first),
                "no pending churn from re-observation"
            );
            assert_eq!(
                tracker.stats().pending_publications,
                u64::from(!freeze_first)
            );
            assert_eq!(
                tracker.note_frozen(101),
                if freeze_first { vec![] } else { vec![101] }
            );
            assert!(tracker.note_committed(101).is_empty());
            for i in 0..10u8 {
                assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
            }
            assert!(tracker.note_frozen(101).is_empty());
            assert_eq!(tracker.stats().confirmed_total, 1);
        }
    }

    #[test]
    fn confirmed_tally_stays_charged_until_root_retirement() {
        // Exercise both normal admission and binding evidence accumulated
        // during bootstrap, including an already-confirmed slot.
        for bind_after_confirmation in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "bm-commitment-confirmed-charge-{}",
                Hash::new_unique()
            ));
            let (store, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let budget = store.retention_budget();
            let mut tracker = CommitmentTracker::new(100, catalog_10());
            tracker.note_frozen(101);
            if !bind_after_confirmation {
                tracker.bind_retention_budget(&store).unwrap();
            }
            for voter in 0..6 {
                tracker.observe_vote(pk(voter), 101, h(1));
            }
            let before = budget.used();
            tracker.observe_vote(pk(6), 101, h(1));
            if bind_after_confirmation {
                tracker.bind_retention_budget(&store).unwrap();
            } else {
                assert_eq!(budget.used(), before - 6 * VOTE_INTAKE_BYTES);
            }
            let metadata = tracker.metadata_charge.as_ref().unwrap().bytes();
            assert_eq!(budget.used(), metadata + 10 * 512);
            assert_eq!(tracker.intake_len, 0);
            assert!(tracker.vote_intake.is_empty());
            // No new reservation is needed for late evidence, even at the cap.
            let pressure = budget.reserve(budget.limit() - budget.used()).unwrap();
            tracker.observe_vote(pk(7), 101, h(2));
            assert!(!tracker.evidence_failed());
            assert_eq!(budget.used(), budget.limit());
            tracker.note_applied_root(101);
            assert!(tracker.tallies.contains_key(&101));
            assert_eq!(budget.used(), budget.limit());
            tracker.note_applied_root(102);
            assert!(tracker.tallies.is_empty());
            assert!(tracker.tally_charges.is_empty());
            assert_eq!(budget.used(), pressure.bytes() + metadata);
            drop((pressure, tracker, store));
            assert_eq!(budget.used(), 0);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn supermajority_preserves_consumed_hash_allowances() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_frozen(101);
        for voter in 0..6 {
            tracker.observe_vote(pk(voter), 101, h(1));
            tracker.observe_vote(pk(voter), 101, h(10 + voter));
        }
        assert_eq!(tracker.observe_vote(pk(6), 101, h(1)), Some(101));
        for voter in 0..6 {
            let (_, outcome) = tracker.observe_vote_with_outcome(pk(voter), 101, h(2));
            assert!(outcome.hash_capped);
            assert!(!outcome.counted);
            assert_eq!(outcome.newly_duplicate_crossed, None);
        }
        assert_eq!(tracker.conflicting_duplicate_confirmed(), None);
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(tracker.intake_len, 0);
    }

    #[test]
    fn conflicting_crossing_spans_supermajority_confirmation() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_frozen(101);
        for voter in 0..5 {
            tracker.observe_vote(pk(voter), 101, h(2));
        }
        for voter in 0..7 {
            tracker.observe_vote(pk(voter), 101, h(1));
        }
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(tracker.conflicting_duplicate_confirmed(), None);
        let (_, outcome) = tracker.observe_vote_with_outcome(pk(5), 101, h(2));
        assert_eq!(outcome.newly_duplicate_crossed, Some(h(2)));
        assert_eq!(
            tracker.conflicting_duplicate_confirmed(),
            Some((101, h(1), h(2)))
        );
        assert_eq!(tracker.stats.confirmed_total, 1);
    }

    #[test]
    fn post_supermajority_flip_still_records_the_conflicting_crossing() {
        // Optimistic-stop must not mask the pinned split: after the >2/3
        // latch a second distinct hash crossing 52% is
        // still detected — and the confirmed slot's re-observation is
        // admission-free: no intake charge, no tracked_slots/pending churn.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_frozen(101);
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(1)), None);
        }
        assert_eq!(tracker.observe_vote(pk(6), 101, h(1)), Some(101));
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(tracker.intake_len, 0, "the crossing released its intake");
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(2)), None);
        }
        assert_eq!(
            tracker.conflicting_duplicate_confirmed(),
            Some((101, h(1), h(2)))
        );
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
        assert_eq!(tracker.stats().confirmed_total, 1);
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(
            tracker.intake_len, 0,
            "confirmed-slot re-observation charges no intake"
        );
        assert!(!tracker.vote_intake.contains_key(&101));
        assert_eq!(tracker.stats().capacity_votes, 0);
        // Sustained re-observation (every voter, both hashes, repeatedly)
        // still adds no intake, no tracking, no capacity pressure.
        for _ in 0..100 {
            for hash in [h(1), h(2)] {
                for i in 0..10u8 {
                    assert_eq!(tracker.observe_vote(pk(i), 101, hash), None);
                }
            }
        }
        assert_eq!(tracker.intake_len, 0);
        assert_eq!(tracker.tracked_slots.len(), 1);
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(tracker.stats().capacity_votes, 0);
        assert!(!tracker.evidence_failed());
    }

    #[test]
    fn confirmed_slot_reobservation_cannot_exhaust_the_terminal_intake_cap() {
        // A full intake quota is terminal BY DESIGN for undecided slots.
        // Re-observing an already-confirmed slot must keep tallying (split
        // detection) without spending quota or failing — while the same
        // full quota still refuses an undecided slot.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_frozen(101);
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 101, h(1));
        }
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        tracker.intake_len = MAX_VOTE_INTAKE; // full quota: the terminal boundary
        let (_, outcome) = tracker.observe_vote_with_outcome(pk(9), 101, h(2));
        assert_eq!(tracker.stats().capacity_votes, 0);
        assert_eq!(tracker.intake_len, MAX_VOTE_INTAKE);
        assert!(!tracker.evidence_failed());
        assert!(
            !outcome.hash_capped,
            "the retained tally still admits a new voter's vote"
        );
        // Control: the same full quota refuses an undecided, unfrozen slot
        // (counted refusal, not terminal).
        assert_eq!(tracker.observe_vote(pk(0), 150, h(5)), None);
        assert_eq!(tracker.stats().capacity_votes, 1);
        assert!(!tracker.evidence_failed());
    }

    #[test]
    fn hash_capped_third_hash_never_conflicts_and_never_changes_the_tally() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..6u8 {
            tracker.observe_vote(pk(i), 101, h(1));
        }
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
        // Voter 0's second distinct hash is admitted (no crossing at 10)…
        assert_eq!(tracker.observe_vote(pk(0), 101, h(2)), None);
        let before = bincode::serialize(&tracker.tallies).unwrap();
        // …so its THIRD distinct hash is dropped entirely by the kernel cap
        // (`MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT`): no tally mutation, no
        // crossing, no fatal.
        assert_eq!(tracker.observe_vote(pk(0), 101, h(3)), None);
        assert_eq!(bincode::serialize(&tracker.tallies).unwrap(), before);
        assert_eq!(tracker.conflicting_duplicate_confirmed(), None);
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
        // The budget is per voter: another voter's first h(3) vote still
        // lands — and even three more h(3)/h(2) voters stay below 52%.
        assert_eq!(tracker.observe_vote(pk(6), 101, h(3)), None);
        assert_eq!(tracker.observe_vote(pk(7), 101, h(2)), None);
        assert_eq!(tracker.observe_vote(pk(8), 101, h(2)), None);
        assert_eq!(tracker.conflicting_duplicate_confirmed(), None);
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
    }

    #[test]
    fn identical_recross_of_the_latched_hash_is_not_a_conflict() {
        // After the >2/3 latch, the SAME voters re-voting the SAME latched
        // hash do not count or re-cross either threshold.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_frozen(101);
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 101, h(1));
        }
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        for i in 0..7u8 {
            let (published, outcome) = tracker.observe_vote_with_outcome(pk(i), 101, h(1));
            assert_eq!(published, None);
            assert!(!outcome.counted);
            assert_eq!(outcome.newly_duplicate_crossed, None);
            assert_eq!(outcome.newly_optimistic_crossed, None);
        }
        assert_eq!(tracker.conflicting_duplicate_confirmed(), None);
        assert_eq!(tracker.duplicate_hash(101), Some(h(1)));
        assert_eq!(tracker.confirmed_hash(101), Some(h(1)));
        assert_eq!(tracker.stats().confirmed_total, 1);
        assert_eq!(tracker.pending_len(), 0);
    }

    #[test]
    fn freeze_publication_leads_the_committed_frontier() {
        // Phase 4: the visible confirmed tip may run ahead of bm's
        // committed frontier when a confirmed slot's bank froze first (or
        // only exists as a sibling).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 104, h(4));
        }
        assert_eq!(tracker.note_frozen(104), vec![104]);
        assert_eq!(tracker.confirmed_slot(), Some(104));
        // The commit catch-up path coexists: committing an earlier pending
        // slot does not move the tip backwards.
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
        }
        assert_eq!(tracker.note_committed(102), vec![102]);
        assert_eq!(tracker.confirmed_slot(), Some(104));
    }

    #[test]
    fn unfrozen_lower_slot_stays_pending_across_a_higher_freeze() {
        // Exact-slot publication: freezing slot 104 does not publish a
        // still-unfrozen crossing at 103 (fail-closed; the reference
        // defers each slot's notification to that slot's freeze).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 103, h(3));
            tracker.observe_vote(pk(i), 104, h(4));
        }
        assert_eq!(tracker.pending_len(), 2);
        assert_eq!(tracker.note_frozen(104), vec![104]);
        assert_eq!(tracker.pending_len(), 1, "slot 103 stays pending");
        assert_eq!(tracker.confirmed_slot(), Some(104));
        // Its own freeze publishes it.
        assert_eq!(tracker.note_frozen(103), vec![103]);
    }

    #[test]
    fn catchup_crossing_after_commit_is_immediately_visible() {
        // During catch-up bm commits slot 101 before the blocks carrying its
        // attesting votes replay; those late votes must still tally, cross,
        // and publish immediately.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        assert!(tracker.note_frozen(101).is_empty());
        assert!(tracker.note_committed(101).is_empty());
        assert!(tracker.note_committed(105).is_empty());
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        // 101 is already committed (frontier 105): the crossing is visible NOW.
        assert_eq!(tracker.observe_vote(pk(6), 101, h(7)), Some(101));
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn bootstrap_freeze_is_exact_not_all_slots_below_the_root() {
        let mut tracker = CommitmentTracker::new(105, catalog_10());
        assert_eq!(tracker.confirmed_slot(), None);
        for i in 0..7u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(1)), None);
        }
        assert_eq!(
            tracker.pending_len(),
            0,
            "below-root votes are retired, not pending"
        );
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 105, h(5)), None);
        }
        assert_eq!(tracker.observe_vote(pk(6), 105, h(5)), Some(105));
        assert_eq!(tracker.confirmed_slot(), Some(105));
        assert_eq!(tracker.pending_len(), 0);
        assert!(tracker.note_committed(105).is_empty());
    }

    #[test]
    fn truncated_crossing_boundaries() {
        // Total 3: duplicate cutoff floor(1.56) = 1, supermajority
        // floor(2.0) = 2 — crosses strictly-greater, i.e. stake 3.
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    vec![
                        EpochStakeRecord {
                            vote_pubkey: pk(0),
                            stake: 1,
                            authorized_voter: pk(0),
                        },
                        EpochStakeRecord {
                            vote_pubkey: pk(1),
                            stake: 1,
                            authorized_voter: pk(1),
                        },
                        EpochStakeRecord {
                            vote_pubkey: pk(2),
                            stake: 1,
                            authorized_voter: pk(2),
                        },
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        let mut tracker = CommitmentTracker::new(51, catalog);
        // 2 of 3 voters = 2 stake: 2 > 1 (duplicate) but 2 > 2 is FALSE —
        // the truncated test requires strictly more than floor(3·⅔) = 2.
        assert_eq!(tracker.observe_vote(pk(0), 51, h(1)), None);
        assert_eq!(tracker.observe_vote(pk(1), 51, h(1)), None);
        assert_eq!(tracker.confirmed_slot(), None);
        // The 3rd voter: 3 > 2 crosses; 51 is committed → visible.
        assert_eq!(tracker.observe_vote(pk(2), 51, h(1)), Some(51));
    }

    #[test]
    fn crossing_before_commit_pends_until_commit() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // Slot 101 crosses while bm's frontier is still 100 — the crossing
        // pends (observe returns None; publication waits for the commit).
        for i in 0..7u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        assert_eq!(tracker.pending_len(), 1);
        // Not visible: bm has not committed 101.
        assert_eq!(tracker.confirmed_slot(), None);
        // bm commits 101 — the pending crossing flushes.
        assert_eq!(tracker.note_committed(101), vec![101]);
        assert_eq!(tracker.confirmed_slot(), Some(101));
        assert_eq!(tracker.pending_len(), 0);
    }

    #[test]
    fn later_commit_does_not_publish_a_skipped_pending_slot() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // 102 and 103 cross while 101 has not.
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.pending_len(), 2);
        // A commit proves only its exact slot froze, not skipped slot 102.
        assert_eq!(tracker.note_committed(103), vec![103]);
        assert_eq!(tracker.confirmed_slot(), Some(103));
        assert_eq!(tracker.pending_len(), 1);
        assert_eq!(tracker.confirmed_hash(102), Some(h(2)));
        // A distinct, lower publication does not regress the visible tip.
        assert_eq!(tracker.note_frozen(102), vec![102]);
        assert_eq!(tracker.confirmed_slot(), Some(103));
        assert!(tracker.note_committed(104).is_empty());
    }

    #[test]
    fn skipped_slot_crossing_after_later_commit_still_waits_for_freeze() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        assert!(tracker.note_frozen(103).is_empty());
        assert!(tracker.note_committed(103).is_empty());
        for i in 0..7u8 {
            assert_eq!(tracker.observe_vote(pk(i), 102, h(2)), None);
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.pending_len(), 1);
        assert!(tracker.note_committed(104).is_empty());
        assert_eq!(tracker.note_frozen(102), vec![102]);
        assert_eq!(tracker.confirmed_slot(), Some(102));
    }

    #[test]
    fn retention_keeps_pending_hashes_until_exact_freeze() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for slot in 101..=100 + CONFIRMED_RETENTION as Slot {
            for i in 0..7u8 {
                tracker.observe_vote(pk(i), slot, h(7));
            }
        }
        // Even old pending crossings need their hash for confirmed-chain sync.
        assert!(tracker.note_committed(20_000).is_empty());
        assert_eq!(tracker.pending_len(), CONFIRMED_RETENTION);
        assert_eq!(tracker.confirmed_entries().count(), CONFIRMED_RETENTION);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        assert_eq!(tracker.note_frozen(101), vec![101]);
        assert!(tracker.note_committed(20_001).is_empty());
        assert_eq!(tracker.confirmed_entries().count(), CONFIRMED_RETENTION);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        assert_eq!(tracker.confirmed_slot(), Some(101));
        assert_eq!(tracker.observe_vote(pk(0), 101, h(8)), None);
        assert!(tracker.note_frozen(101).is_empty());
    }

    #[test]
    fn retention_does_not_allow_recent_crossings_to_be_reconstructed() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // Future crossings can exceed the history budget before catch-up.
        for slot in 101..100 + CONFIRMED_RETENTION as Slot {
            tracker.note_frozen(slot);
            for i in 0..7u8 {
                tracker.observe_vote(pk(i), slot, h(7));
            }
        }
        tracker.note_committed(102);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        for i in 0..10u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(8)), None);
        }
        assert_eq!(
            tracker.stats().confirmed_total,
            (CONFIRMED_RETENTION - 1) as u64
        );
        // Numeric age cannot retire evidence for a still-unrooted frozen bank.
        tracker.note_committed(101 + VOTE_RETENTION_SLOTS);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        assert_eq!(tracker.confirmed_entries().count(), CONFIRMED_RETENTION - 1);
        assert_eq!(tracker.observe_vote(pk(0), 101, h(8)), None);
        tracker.note_applied_root(102);
        assert_eq!(tracker.confirmed_hash(101), None);
        assert!(tracker.note_frozen(101).is_empty());
        assert_eq!(tracker.observe_vote(pk(0), 101, h(8)), None);
    }

    #[test]
    fn retention_preserves_unrooted_frozen_tallies_across_sparse_slot_gaps() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for slot in [101, 102] {
            tracker.note_frozen(slot);
            for i in 0..6u8 {
                assert_eq!(tracker.observe_vote(pk(i), slot, h(7)), None);
            }
        }
        tracker.note_committed(101 + VOTE_RETENTION_SLOTS);
        assert!(tracker.tallies.contains_key(&101));
        assert!(tracker.tallies.contains_key(&102));
        assert!(tracker.frozen.contains(&101));
        assert!(tracker.frozen.contains(&102));
        assert!(tracker.note_frozen(101).is_empty());
        assert_eq!(tracker.observe_vote(pk(6), 101, h(7)), Some(101));
        assert_eq!(tracker.stats().stale_votes, 0);
        assert_eq!(tracker.observe_vote(pk(6), 102, h(7)), Some(102));
    }

    #[test]
    fn split_hashes_never_cross() {
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        // 6 voters attest h(1), 4 attest h(2): max tally 60 < 66.
        for i in 0..6u8 {
            tracker.observe_vote(pk(i), 101, h(1));
        }
        for i in 6..10u8 {
            tracker.observe_vote(pk(i), 101, h(2));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.stats().confirmed_total, 0);
    }

    #[test]
    fn gossip_and_replayed_votes_dedup_by_voter() {
        // The same voter's vote arriving over gossip AND inside a replayed
        // block counts once — `SlotConfirm` keys distinct voters.
        let mut tracker = CommitmentTracker::new(101, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 101, h(7));
            tracker.observe_vote(pk(i), 101, h(7));
        }
        assert_eq!(tracker.stats().confirmed_total, 1);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn stale_and_unknown_epoch_votes_do_not_count() {
        let mut tracker = CommitmentTracker::new(10_000, catalog_10());
        // Far behind the frontier (beyond VOTE_RETENTION_SLOTS): stale.
        for i in 0..10u8 {
            tracker.observe_vote(pk(i), 100, h(1));
        }
        assert_eq!(tracker.stats().stale_votes, 10);
        assert_eq!(tracker.confirmed_slot(), None);
        // An epoch with no published stake context: dropped, never crosses.
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(64, 64, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    (0..10u8)
                        .map(|v| EpochStakeRecord {
                            vote_pubkey: pk(v),
                            stake: 10,
                            authorized_voter: pk(v),
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        let mut bounded = CommitmentTracker::new(0, catalog);
        for i in 0..10u8 {
            bounded.observe_vote(pk(i), 1000, h(1)); // epoch 15: unpublished
        }
        assert_eq!(bounded.stats().unknown_epoch_votes, 10);
        assert_eq!(bounded.confirmed_slot(), None);
        assert!(bounded.tallies.is_empty());
    }

    #[test]
    fn descendant_votes_do_not_confirm_ancestor() {
        // Exact-hash semantics: votes naming 102/103 do NOT raise 101's tally.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert!(!tracker.confirmed.contains_key(&101));
    }

    #[test]
    fn supermajority_root_crosses_at_two_thirds() {
        // 10 voters × 10 stake (total 100): the descending-root accumulation
        // crosses 2/3 at the 7th account (70 > 66.67). The tracker seeds its
        // baseline at the bootstrap root, so the frontier first advances to
        // 200 (commit) before the observed roots (120-150) can move it.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_committed(200);
        assert_eq!(tracker.supermajority_root(), 100);
        // 6 accounts rooted at 150: 60 stake, below 2/3 — the baseline
        // (the seeded bootstrap root) holds.
        for i in 0..6u8 {
            let advanced =
                tracker.observe_bank_roots((190, h(1)), vec![(150, (i as u64 + 1) * 10)], 100);
            assert_eq!(advanced, None);
        }
        assert_eq!(tracker.finalized_slot(), 100);
        // The 7th account roots at 120: sorted descending, 150×6 + 120×1 = 70
        // stake — the crossing root is 120 (the one that tipped the sum).
        assert_eq!(
            tracker.observe_bank_roots((190, h(1)), vec![(150, 60), (120, 10)], 100),
            Some(120)
        );
        assert_eq!(tracker.finalized_slot(), 120);
        // An 8th account rooting at 130 does not LOWER the finalized tip; the
        // aggregation keeps the highest crossed root (150×6 + 130 + 120 = 85
        // crosses at 130 now — it advances, monotone).
        assert_eq!(
            tracker.observe_bank_roots((191, h(2)), vec![(150, 60), (130, 10), (120, 10)], 100),
            Some(130)
        );
        assert_eq!(tracker.finalized_slot(), 130);
    }

    #[test]
    fn root_moving_backwards_is_ignored() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_committed(200);
        tracker.observe_bank_roots((190, h(1)), vec![(150, 70)], 100);
        assert_eq!(tracker.finalized_slot(), 150);
        // A stale replayed vote carries an older root: ignored.
        assert_eq!(
            tracker.observe_bank_roots((191, h(2)), vec![(90, 70)], 100),
            None
        );
        assert_eq!(tracker.finalized_slot(), 150);
    }

    #[test]
    fn finalized_is_clamped_to_the_committed_frontier() {
        // Gossip roots for slots bm has not committed yet (catch-up or a
        // replay stall) may not surface as finalized beyond bm's frontier.
        // (Seeded baseline 0 would clamp to the frontier anyway; keep the
        // seed at 0-equivalent by constructing at 0.)
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        tracker.note_committed(100);
        assert_eq!(
            tracker.observe_bank_roots((190, h(1)), vec![(150, 70)], 100),
            Some(150)
        );
        assert_eq!(tracker.finalized_slot(), 100);
        // bm commits through 150: the aggregation's root becomes visible.
        tracker.note_committed(150);
        assert_eq!(tracker.finalized_slot(), 150);
    }

    #[test]
    fn unrooted_live_stake_does_not_supply_a_root() {
        let mut tracker = CommitmentTracker::new(200, catalog_10());
        // A pre-Tower Vote instruction: no root, but the account's stake
        // snapshot still updates (it will root later).
        assert_eq!(
            tracker.observe_bank_roots((201, h(1)), Vec::new(), 100),
            None
        );
        assert_eq!(tracker.root_source_bank(), None);
        assert_eq!(
            tracker.observe_bank_roots((202, h(2)), vec![(150, 100)], 100),
            None
        );
        assert_eq!(tracker.supermajority_root(), 200);
        assert_eq!(tracker.root_source_bank(), None);
    }
}
