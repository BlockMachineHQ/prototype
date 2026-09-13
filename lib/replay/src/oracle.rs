//! Vote oracle — a FREE, self-contained, STAKE-WEIGHTED verification source for
//! bm's computed bank hashes.
//!
//! Every vote transaction carries the bank hash of the slot it votes on
//! (`vote/src/vote_transaction.rs::hash()` in agave — the "signature of the
//! bank's state at the last slot"). bm already ingests and replays the blocks
//! that contain these votes, so the cluster's own truth for "slot N hashed to
//! H" is sitting in the transaction stream — no external RPC required.
//!
//! A SINGLE vote is not proof: a validator can vote on a minority or duplicate
//! fork, so the first vote bm replays for a slot may carry an off-canonical
//! hash. agave only treats `(slot, hash)` as cluster truth once vote accounts
//! holding more than `DUPLICATE_THRESHOLD` (52%) of epoch stake have attested
//! it — `cluster_info_vote_listener::track_optimistic_confirmation_vote`
//! accumulates per-`(slot, hash)` distinct-voter stake in a `VoteStakeTracker`
//! and checks `THRESHOLDS_TO_CHECK` (which includes `DUPLICATE_THRESHOLD`;
//! `core/src/cluster_info_vote_listener.rs`). The oracle mirrors that exactly:
//! it tallies distinct-voter stake per `(slot, hash)` and only reconciles a slot
//! once one of its candidate hashes crosses the 52% threshold. Because 52% is a
//! strict majority, at most one hash per slot can ever cross — the first to do
//! so IS the duplicate-confirmed cluster hash. Below-threshold votes (minority
//! forks, off-canonical duplicates) never trigger a reconcile.
//!
//! The oracle accumulates two sides — `cluster` (slot → per-hash stake tallies,
//! plus the confirmed hash once one crosses) and `computed` (slot → hash bm
//! computed in `ReplayDriver::finalize_slot`) — and reconciles them as both fill
//! in. Votes for a slot arrive in LATER blocks (validators vote with latency),
//! so a slot is reconciled when its duplicate-confirming vote is finally
//! replayed, typically after bm computed the hash.

use std::collections::{BTreeMap, HashMap, HashSet};

use ::metrics::counter;
use bm_shred::{
    EpochStakeCatalog,
    vote_tally::{SlotConfirm, threshold_stake},
};
#[cfg(test)]
use bm_shred::{EpochStakeContext, EpochStakeRecord};
use serde::{Deserialize, Serialize};
use solana_clock::{Epoch, Slot};
#[cfg(test)]
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_transaction::SVMTransaction;
use solana_vote::vote_parser;

/// Named schema-v8 store checkpoint section carrying pending oracle state.
pub const CHECKPOINT_SECTION: &str = "bankhash_oracle_v1";
/// v3 = the `SlotConfirm` layout carrying `optimistically_confirmed`
/// (introduced by the cluster-confirmed commitment work). NOTE: that field
/// landed while the version still read 2, so v2 blobs split into two
/// incompatible layouts: pre-`df8a7c4` v2 checkpoints (without the field,
/// e.g. the `db3ae38` A1 soak) fail decode with a bincode enum-tag error —
/// a spent store class, not a supported resume — while post-`df8a7c4` v2
/// blobs decode as v2. Any change to a checkpoint-embedded type MUST bump
/// this version.
const CHECKPOINT_VERSION: u32 = 3;
const LEGACY_CHECKPOINT_VERSION: u32 = 2;
const LEGACY_CHECKPOINT_VERSION_1: u32 = 1;
/// Late votes remain eligible for exact reconciliation across this many
/// executed slots. On overflow the computed hash is dropped EXPLICITLY and
/// counted — never silently as the old replay-root prune did (audit P0-1).
const RETENTION_SLOTS: Slot = 8192;
/// Bound detailed diagnostics even when a root jump expires the whole window.
const MAX_EXPIRATION_DETAILS: usize = 8;

struct ExpiringComputed {
    old_floor: Slot,
    new_floor: Slot,
    count: u64,
    // The oldest expired computed slots, in ascending order. Fixed stack scratch;
    // neither this projection nor tally summaries enter persistent Oracle state.
    oldest: [(Slot, Hash); MAX_EXPIRATION_DETAILS],
    len: usize,
}

/// The `(vote_account, last_voted_slot, attested_bank_hash)` a vote transaction
/// carries, or `None` for a non-vote transaction (or a vote-program accounting
/// instruction like Authorize/Withdraw, which carries no bank hash). The
/// `vote_account` is the dedup + stake-weight key — agave keys duplicate
/// confirmation on the vote account and weights it by that account's delegated
/// stake (`cluster_info_vote_listener::sum_stake` →
/// `vote_accounts().get_delegated_stake(vote_pubkey)`). The switch-proof hash on
/// `*Switch` variants is NOT the bank hash and is correctly ignored by
/// `last_voted_slot_hash`.
pub fn vote_bank_hash(tx: &impl SVMTransaction) -> Option<(Pubkey, Slot, Hash)> {
    let (vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_sanitized_vote_transaction(tx)?;
    let (slot, hash) = vote.last_voted_slot_hash()?;
    Some((vote_account, slot, hash))
}

/// Same `(vote_account, last_voted_slot, attested_bank_hash)` triple as
/// [`vote_bank_hash`], but extracted from a RAW `VersionedTransaction` read out of
/// a block buffered AHEAD of the replay frontier — WITHOUT sanitizing or
/// resolving address-lookup tables. This is what lets fork choice harvest the
/// confirming votes for a slot before bm has replayed (and thus prepared the
/// per-slot ALT state for) that region.
///
/// It is safe to skip ALT resolution because a vote transaction always carries
/// the vote program and the vote account in its STATIC account keys — votes never
/// route the vote account through a lookup table. We pre-filter on the static
/// program id, then hand the legacy form to agave's own `parse_vote_transaction`.
/// v0 vote transactions do not occur in practice (validators send legacy votes),
/// so we skip them rather than fabricate an ALT context; a missed v0 vote can
/// only *delay* a confirmation, never corrupt one.
/// Test/fixture-only vote parser (the production raw-harvest consumer was
/// removed with the 52% latch; executed-vote collection lives in the feed's
/// `collect_successful_votes` through the driver).
#[cfg(test)]
pub fn vote_bank_hash_versioned(
    tx: &solana_transaction::versioned::VersionedTransaction,
) -> Option<(Pubkey, Slot, Hash)> {
    use solana_message::VersionedMessage;
    use solana_transaction::Transaction;
    let message = &tx.message;
    // Cheap static-key pre-filter: is the first instruction to the vote program?
    let instruction = message.instructions().first()?;
    let program_id = message
        .static_account_keys()
        .get(usize::from(instruction.program_id_index))?;
    if !solana_sdk_ids::vote::check_id(program_id) {
        return None;
    }
    let VersionedMessage::Legacy(legacy_message) = message else {
        return None;
    };
    let legacy = Transaction {
        signatures: tx.signatures.clone(),
        message: legacy_message.clone(),
    };
    let (vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_vote_transaction(&legacy)?;
    let (slot, hash) = vote.last_voted_slot_hash()?;
    Some((vote_account, slot, hash))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OracleStats {
    /// Distinct computed hashes accepted (one per executed slot while bank-hash
    /// tracking is active).
    pub computed: u64,
    pub matched: u64,
    pub mismatched: u64,
    /// Computed hashes that reached the explicit retention bound without an
    /// exact cluster reconciliation. This is the P0-1 coverage denominator gap.
    pub computed_unreconciled: u64,
    /// Cluster duplicate-confirmed a hash but bm never reconciled that slot
    /// (never computed it, or pruned it before the confirming vote arrived).
    pub cluster_only: u64,
    /// A slot accrued votes for more than one distinct hash (minority-fork or
    /// duplicate votes observed). Expected, not an error — diagnostic only.
    pub cluster_disagreements: u64,
}

pub struct Oracle {
    /// Per-slot distinct-voter stake tally (the shared `VoteStakeTracker`).
    cluster: HashMap<Slot, SlotConfirm>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    /// Lowest slot we are still willing to reconcile. Pruning below the replay
    /// root drops the long tail of votes for slots bm has already moved past.
    floor: Slot,
    /// Highest slot whose exact computed hash matched the cluster-attested hash.
    /// This may advance over slots lacking exact votes; those remain visible in
    /// `computed_unreconciled` if they age out.
    reconciled_frontier: Slot,
    /// Shared frozen stake contexts. Every vote resolves through the voted
    /// slot's epoch; a slot whose epoch is absent contributes no weight.
    stake_catalog: EpochStakeCatalog,
}

#[derive(Serialize, Deserialize)]
struct OracleCheckpoint {
    version: u32,
    cluster: HashMap<Slot, SlotConfirm>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    epoch_fingerprints: BTreeMap<Epoch, [u8; 32]>,
}

/// Exact schema written before the epoch-aware oracle. Its blake3 fingerprint
/// covered one stake map + total and did not include an epoch or authorized
/// voters.
#[derive(Serialize, Deserialize)]
struct OracleCheckpointV1 {
    version: u32,
    cluster: HashMap<Slot, SlotConfirm>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    stake_fingerprint: [u8; 32],
}

fn legacy_stake_fingerprint(stakes: &HashMap<Pubkey, u64>, total_stake: u64) -> [u8; 32] {
    let mut entries: Vec<_> = stakes.iter().collect();
    entries.sort_unstable_by_key(|(pubkey, _)| **pubkey);
    let mut hasher = blake3::Hasher::new();
    hasher.update(&total_stake.to_le_bytes());
    hasher.update(&(entries.len() as u64).to_le_bytes());
    for (pubkey, stake) in entries {
        hasher.update(pubkey.as_ref());
        hasher.update(&stake.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
fn static_stake_catalog(
    stakes: HashMap<Pubkey, u64>,
    total_stake: u64,
) -> Result<EpochStakeCatalog, String> {
    let epoch_schedule = EpochSchedule::custom(Slot::MAX, Slot::MAX, false);
    let records = stakes
        .into_iter()
        .map(|(vote_pubkey, stake)| EpochStakeRecord {
            vote_pubkey,
            stake,
            authorized_voter: vote_pubkey,
        })
        .collect();
    let context = EpochStakeContext::new(0, records)
        .map_err(|error| format!("invalid oracle stake context: {error}"))?;
    if context.total_stake().get() != total_stake {
        return Err(format!(
            "oracle stake context total {} != {total_stake}",
            context.total_stake()
        ));
    }
    let catalog = EpochStakeCatalog::new(epoch_schedule);
    catalog
        .publish(context)
        .map_err(|error| format!("publish oracle stake context: {error}"))?;
    Ok(catalog)
}

fn epoch_fingerprints(
    stake_catalog: &EpochStakeCatalog,
    computed: &HashMap<Slot, Hash>,
    cluster: &HashMap<Slot, SlotConfirm>,
) -> Result<BTreeMap<Epoch, [u8; 32]>, String> {
    let mut fingerprints = BTreeMap::new();
    for slot in computed.keys().chain(cluster.keys()) {
        let context = stake_catalog.for_slot(*slot).ok_or_else(|| {
            format!("oracle checkpoint references slot {slot} with unknown epoch stake context")
        })?;
        fingerprints.insert(context.epoch(), context.fingerprint().to_bytes());
    }
    Ok(fingerprints)
}

fn validate_checkpoint_bounds(
    floor: Slot,
    computed: &HashMap<Slot, Hash>,
    cluster: &HashMap<Slot, SlotConfirm>,
    reconciled_frontier: Slot,
    current_slot: Slot,
) -> Result<(), String> {
    if floor > current_slot
        || computed.keys().any(|slot| *slot > current_slot)
        || cluster.keys().any(|slot| *slot > current_slot)
        || reconciled_frontier > current_slot
    {
        return Err(format!(
            "oracle checkpoint contains state beyond store slot {current_slot}"
        ));
    }
    Ok(())
}

/// Outcome of reconciling a single slot, returned so the caller can log the
/// interesting transitions (first match, first divergence) without the oracle
/// owning a logger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconcile {
    Match(Slot),
    Mismatch {
        slot: Slot,
        computed: Hash,
        cluster: Hash,
    },
}

impl Oracle {
    /// `stakes` maps each vote account to its frozen delegated stake;
    /// `total_stake` is the epoch's total active stake (the duplicate-confirmation
    /// denominator).
    #[cfg(test)]
    pub fn new(floor: Slot, stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        let stake_catalog =
            static_stake_catalog(stakes, total_stake).unwrap_or_else(|error| panic!("{error}"));
        Self::new_with_catalog(floor, stake_catalog)
    }

    pub fn new_with_catalog(floor: Slot, stake_catalog: EpochStakeCatalog) -> Self {
        Self {
            cluster: HashMap::new(),
            computed: HashMap::new(),
            reconciled: HashSet::new(),
            stats: OracleStats::default(),
            floor,
            // The snapshot/resume seed is the trusted starting point for this
            // run; exact oracle reconciliation applies to slots after it.
            reconciled_frontier: floor,
            stake_catalog,
        }
    }

    /// Restore pending exact-reconciliation state from the same account-store
    /// generation as `current_slot`. Stake weights are reconstructed from the
    /// manifest (not serialized) and must match this checkpoint's epoch.
    #[cfg(test)]
    pub fn restore(
        blob: &[u8],
        current_slot: Slot,
        stakes: HashMap<Pubkey, u64>,
        total_stake: u64,
    ) -> Result<Self, String> {
        let stake_catalog = static_stake_catalog(stakes, total_stake)?;
        Self::restore_with_catalog(blob, current_slot, stake_catalog, None)
    }

    /// `legacy_stake_weights` is the UNfiltered `(vote_pubkey → stake)` map
    /// (zero-stake entries included) plus the effective total for the resume
    /// epoch — the exact inputs pre-catalog builds hashed into their v1
    /// checkpoint `stake_fingerprint` (`Oracle::new` over
    /// `driver.epoch_stake_weights()`). The catalog holds only positive-stake
    /// records, so it cannot reproduce that fingerprint on manifests that
    /// carry zero-stake vote accounts (mainnet does); without this input a v1
    /// checkpoint from such a manifest is unverifiable and refused.
    pub fn restore_with_catalog(
        blob: &[u8],
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
        legacy_stake_weights: Option<&(HashMap<Pubkey, u64>, u64)>,
    ) -> Result<Self, String> {
        let version: u32 = bincode::deserialize_from(&mut std::io::Cursor::new(blob))
            .map_err(|error| format!("decode oracle checkpoint version: {error}"))?;
        match version {
            CHECKPOINT_VERSION | LEGACY_CHECKPOINT_VERSION => {
                // v3 and the post-df8a7c4 v2 blobs share the current
                // `OracleCheckpoint` layout (see CHECKPOINT_VERSION).
                let saved: OracleCheckpoint = bincode::deserialize(blob)
                    .map_err(|error| format!("decode v2/v3 oracle checkpoint: {error}"))?;
                Self::restore_v2(saved, current_slot, stake_catalog)
            }
            LEGACY_CHECKPOINT_VERSION_1 => {
                let saved: OracleCheckpointV1 = bincode::deserialize(blob)
                    .map_err(|error| format!("decode v1 oracle checkpoint: {error}"))?;
                Self::restore_v1(saved, current_slot, stake_catalog, legacy_stake_weights)
            }
            version => Err(format!(
                "oracle checkpoint version {version} is neither {LEGACY_CHECKPOINT_VERSION_1} \
                 nor {LEGACY_CHECKPOINT_VERSION} nor {CHECKPOINT_VERSION}"
            )),
        }
    }

    fn restore_v2(
        saved: OracleCheckpoint,
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
    ) -> Result<Self, String> {
        validate_checkpoint_bounds(
            saved.floor,
            &saved.computed,
            &saved.cluster,
            saved.reconciled_frontier,
            current_slot,
        )?;
        let expected = epoch_fingerprints(&stake_catalog, &saved.computed, &saved.cluster)?;
        if saved.epoch_fingerprints != expected {
            return Err("oracle checkpoint epoch stake contexts do not match catalog".into());
        }
        Ok(Self {
            cluster: saved.cluster,
            computed: saved.computed,
            reconciled: saved.reconciled,
            stats: saved.stats,
            floor: saved.floor,
            reconciled_frontier: saved.reconciled_frontier,
            stake_catalog,
        })
    }

    fn restore_v1(
        saved: OracleCheckpointV1,
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
        legacy_stake_weights: Option<&(HashMap<Pubkey, u64>, u64)>,
    ) -> Result<Self, String> {
        validate_checkpoint_bounds(
            saved.floor,
            &saved.computed,
            &saved.cluster,
            saved.reconciled_frontier,
            current_slot,
        )?;

        let mut referenced_epoch = None;
        for slot in saved.computed.keys().chain(saved.cluster.keys()) {
            let context = stake_catalog.for_slot(*slot).ok_or_else(|| {
                format!(
                    "v1 oracle checkpoint references slot {slot} with unknown epoch stake context"
                )
            })?;
            if referenced_epoch.is_some_and(|epoch| epoch != context.epoch()) {
                return Err("v1 oracle checkpoint spans multiple epoch stake contexts".into());
            }
            referenced_epoch = Some(context.epoch());
        }
        let context = if let Some(epoch) = referenced_epoch {
            stake_catalog
                .get(epoch)
                .expect("referenced epoch context was resolved above")
        } else {
            stake_catalog.for_slot(saved.floor).ok_or_else(|| {
                format!(
                    "v1 oracle checkpoint floor {} has unknown epoch stake context",
                    saved.floor
                )
            })?
        };
        // v1 writers fingerprinted the FULL manifest stake map — zero-stake
        // vote accounts included — while catalog contexts hold only the
        // positive-stake subset. Verify against the caller-supplied legacy map
        // when present (the production upgrade path); the catalog recompute
        // remains only for maps without zero-stake entries, where the two are
        // identical.
        let fingerprint = match legacy_stake_weights {
            Some((stakes, total_stake)) => legacy_stake_fingerprint(stakes, *total_stake),
            None => {
                legacy_stake_fingerprint(context.stakes().as_ref(), context.total_stake().get())
            }
        };
        if saved.stake_fingerprint != fingerprint {
            return Err("v1 oracle checkpoint stake context does not match catalog".into());
        }

        Ok(Self {
            cluster: saved.cluster,
            computed: saved.computed,
            reconciled: saved.reconciled,
            stats: saved.stats,
            floor: saved.floor,
            reconciled_frontier: saved.reconciled_frontier,
            stake_catalog,
        })
    }

    pub fn checkpoint_blob(&self) -> Vec<u8> {
        let epoch_fingerprints =
            epoch_fingerprints(&self.stake_catalog, &self.computed, &self.cluster)
                .expect("oracle pending state must have an epoch stake context");
        bincode::serialize(&OracleCheckpoint {
            version: CHECKPOINT_VERSION,
            cluster: self.cluster.clone(),
            computed: self.computed.clone(),
            reconciled: self.reconciled.clone(),
            stats: self.stats.clone(),
            floor: self.floor,
            reconciled_frontier: self.reconciled_frontier,
            epoch_fingerprints,
        })
        .expect("serialize oracle checkpoint")
    }

    /// Record bm's computed bank hash for `slot`; reconcile if the cluster has
    /// already duplicate-confirmed a hash for it.
    pub fn observe_computed(&mut self, slot: Slot, hash: Hash) -> Option<Reconcile> {
        if slot < self.floor {
            return None;
        }
        if self.computed.insert(slot, hash).is_none() {
            self.stats.computed += 1;
        }
        let reconciled = self.try_reconcile(slot);
        self.advance_retention(slot);
        reconciled
    }

    /// Record one `(vote_account, voted_slot, bank_hash)` harvested from a
    /// replayed vote tx, accumulating the voter's stake into the `(slot, hash)`
    /// tally. Reconciles only when this vote pushes a hash past the 52% stake
    /// threshold AND bm has already computed that slot. A single block votes for
    /// a range of recent slots, so the feed calls this once per vote it harvests.
    pub fn observe_cluster_vote(
        &mut self,
        voter: Pubkey,
        slot: Slot,
        hash: Hash,
    ) -> Option<Reconcile> {
        if slot < self.floor {
            counter!(crate::metrics::BANKHASH_ORACLE_INTAKE, "outcome" => "below_floor")
                .increment(1);
            return None;
        }
        if self.reconciled.contains(&slot) {
            counter!(crate::metrics::BANKHASH_ORACLE_INTAKE, "outcome" => "already_reconciled")
                .increment(1);
            return None;
        }
        let Some(context) = self.stake_catalog.for_slot(slot) else {
            counter!(crate::metrics::BANKHASH_ORACLE_INTAKE, "outcome" => "unknown_epoch")
                .increment(1);
            return None;
        };
        let stake = context.stakes().get(&voter).copied().unwrap_or(0);
        let threshold = threshold_stake(context.total_stake().get());
        let supermajority = bm_shred::vote_tally::supermajority_stake(context.total_stake().get());

        // Fold the vote into the shared per-slot tally. `newly_confirmed` is
        // agave's strict-greater crossing (> 52% is a strict majority, so the
        // first hash to cross is uniquely the cluster's confirmed hash);
        // `new_candidate_hash` flags a slot accruing votes for >1 distinct hash.
        // The >2/3 crossing is reported for the commitment tracker; this
        // reconciliation instrument itself still keys on 52%.
        let outcome =
            self.cluster
                .entry(slot)
                .or_default()
                .add(voter, hash, stake, threshold, supermajority);

        // Zero-stake votes still enter the tally and its voter/hash dedup set.
        // Classify only after add; these counters never change intake behavior.
        let intake_outcome = if outcome.newly_confirmed {
            "duplicate_threshold_crossing"
        } else if !outcome.counted {
            "duplicate_voter_hash"
        } else if stake == 0 {
            "zero_stake"
        } else {
            "weighted_addition"
        };
        counter!(crate::metrics::BANKHASH_ORACLE_INTAKE, "outcome" => intake_outcome).increment(1);

        if outcome.new_candidate_hash {
            self.stats.cluster_disagreements += 1;
        }
        if outcome.newly_confirmed {
            self.try_reconcile(slot)
        } else {
            None
        }
    }

    fn try_reconcile(&mut self, slot: Slot) -> Option<Reconcile> {
        if self.reconciled.contains(&slot) {
            return None;
        }
        let computed = *self.computed.get(&slot)?;
        let cluster = self.cluster.get(&slot).and_then(|v| v.confirmed())?;
        self.reconciled.insert(slot);
        self.computed.remove(&slot);
        self.cluster.remove(&slot);
        if computed == cluster {
            self.stats.matched += 1;
            self.reconciled_frontier = self.reconciled_frontier.max(slot);
            Some(Reconcile::Match(slot))
        } else {
            self.stats.mismatched += 1;
            Some(Reconcile::Mismatch {
                slot,
                computed,
                cluster,
            })
        }
    }

    fn advance_retention(&mut self, executed: Slot) {
        let new_floor = executed
            .saturating_sub(RETENTION_SLOTS.saturating_sub(1))
            .max(self.floor);
        if new_floor <= self.floor {
            return;
        }
        let expired = self.expiring_computed(new_floor);
        self.stats.computed_unreconciled += expired.count;
        for &(slot, computed_hash) in &expired.oldest[..expired.len] {
            let tally = self
                .cluster
                .get(&slot)
                .map(SlotConfirm::diagnostic_summary)
                .unwrap_or_default();
            let total_stake = self
                .stake_catalog
                .for_slot(slot)
                .map(|context| context.total_stake().get());
            tracing::warn!(
                event = "oracle_computed_expired",
                slot, %computed_hash, executed_slot = executed,
                old_floor = expired.old_floor, new_floor = expired.new_floor,
                highest_candidate_hash = ?tally.highest_hash,
                highest_candidate_stake = tally.highest_stake,
                highest_candidate_distinct_voters = tally.highest_distinct_voters,
                distinct_voters = tally.distinct_voters, hash_count = tally.hash_count,
                total_stake = ?total_stake,
                duplicate_threshold_stake = ?total_stake.map(threshold_stake),
                computed_unreconciled_total = self.stats.computed_unreconciled,
                "retained computed bank hash expired without exact oracle reconciliation"
            );
        }
        let suppressed = expired.count - expired.len as u64;
        if suppressed != 0 {
            tracing::warn!(
                event = "oracle_computed_expiry_suppressed",
                executed_slot = executed,
                old_floor = expired.old_floor,
                new_floor = expired.new_floor,
                expired_count = expired.count,
                emitted_count = expired.len,
                suppressed_count = suppressed,
                computed_unreconciled_total = self.stats.computed_unreconciled,
                "additional computed expiry details suppressed for this retention advance"
            );
        }
        for (slot, votes) in self.cluster.iter() {
            if *slot < new_floor && votes.confirmed().is_some() && !self.reconciled.contains(slot) {
                self.stats.cluster_only += 1;
            }
        }
        self.cluster.retain(|slot, _| *slot >= new_floor);
        self.computed.retain(|slot, _| *slot >= new_floor);
        self.reconciled.retain(|slot| *slot >= new_floor);
        self.floor = new_floor;
    }

    /// Shares the existing expiry-count scan; no history or voter-set copies.
    /// Only the capped oldest samples will have their candidate tallies inspected.
    fn expiring_computed(&self, new_floor: Slot) -> ExpiringComputed {
        let mut expired = ExpiringComputed {
            old_floor: self.floor,
            new_floor,
            count: 0,
            oldest: [(0, Hash::default()); MAX_EXPIRATION_DETAILS],
            len: 0,
        };
        for (&slot, &hash) in &self.computed {
            if slot >= new_floor {
                continue;
            }
            expired.count += 1;
            let index = expired.oldest[..expired.len].partition_point(|(prior, _)| *prior < slot);
            if index < MAX_EXPIRATION_DETAILS {
                expired.len = (expired.len + 1).min(MAX_EXPIRATION_DETAILS);
                expired
                    .oldest
                    .copy_within(index..expired.len - 1, index + 1);
                expired.oldest[index] = (slot, hash);
            }
        }
        expired
    }

    pub fn stats(&self) -> &OracleStats {
        &self.stats
    }

    /// Slots awaiting their counterpart: computed-but-not-yet-confirmed plus
    /// confirmed-but-not-yet-computed (a slot with both present is reconciled
    /// immediately, so the two sets are disjoint), for the periodic summary.
    pub fn pending(&self) -> usize {
        self.computed_pending() + self.confirmed_cluster_pending()
    }

    /// Computed hashes still awaiting a duplicate-confirmed cluster counterpart.
    pub fn computed_pending(&self) -> usize {
        self.computed
            .keys()
            .filter(|slot| !self.reconciled.contains(slot))
            .count()
    }

    /// Duplicate-confirmed cluster hashes still awaiting a computed counterpart.
    /// Partial cluster tallies do not contribute to this count or to `pending()`.
    pub fn confirmed_cluster_pending(&self) -> usize {
        self.cluster
            .iter()
            .filter(|(slot, votes)| votes.confirmed().is_some() && !self.reconciled.contains(slot))
            .count()
    }

    /// Lowest slot still eligible for oracle intake and exact reconciliation.
    pub fn floor(&self) -> Slot {
        self.floor
    }

    pub fn oldest_unreconciled(&self) -> Option<Slot> {
        self.computed.keys().copied().min()
    }

    pub fn reconciled_frontier(&self) -> Slot {
        self.reconciled_frontier
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode::Options;
    use std::collections::BTreeSet;

    const TEST_SLOTS_PER_EPOCH: Slot = 32;

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }
    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    /// 10 voters, 10 stake each → total 100, threshold_stake = 52. Confirmation
    /// needs tallied stake > 52, i.e. ≥ 6 distinct voters (60); 5 voters (50) is
    /// below.
    fn stakes_10() -> (HashMap<Pubkey, u64>, u64) {
        let mut m = HashMap::new();
        for i in 0..10u8 {
            m.insert(pk(i), 10);
        }
        (m, 100)
    }

    fn publish_context(catalog: &EpochStakeCatalog, epoch: Epoch, stakes: &[(u8, u64)]) {
        let records = stakes
            .iter()
            .map(|(voter, stake)| EpochStakeRecord {
                vote_pubkey: pk(*voter),
                stake: *stake,
                authorized_voter: pk(*voter),
            })
            .collect();
        catalog
            .publish(EpochStakeContext::new(epoch, records).unwrap())
            .unwrap();
    }

    fn two_epoch_catalog() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(
            TEST_SLOTS_PER_EPOCH,
            TEST_SLOTS_PER_EPOCH,
            false,
        ));
        publish_context(
            &catalog,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        publish_context(&catalog, 1, &[(20, 20), (21, 20), (22, 20)]);
        catalog
    }

    // Decode the unchanged v3 wire shape into ordered containers. Comparing
    // serialized HashMaps directly would compare randomized iteration order.
    #[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
    struct NormalizedSlotConfirm {
        tallies: BTreeMap<Hash, (BTreeSet<Pubkey>, u64)>,
        confirmed: Option<Hash>,
        optimistically_confirmed: Option<Hash>,
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
    struct NormalizedCheckpoint {
        version: u32,
        cluster: BTreeMap<Slot, NormalizedSlotConfirm>,
        computed: BTreeMap<Slot, Hash>,
        reconciled: BTreeSet<Slot>,
        stats: OracleStats,
        floor: Slot,
        reconciled_frontier: Slot,
        epoch_fingerprints: BTreeMap<Epoch, [u8; 32]>,
    }

    fn normalized(oracle: &Oracle) -> NormalizedCheckpoint {
        let state: NormalizedCheckpoint = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(&oracle.checkpoint_blob())
            .unwrap();
        assert_eq!(state.version, 3, "the v3 checkpoint layout must not change");
        assert_eq!(
            state.stats.computed,
            state.stats.matched
                + state.stats.mismatched
                + state.stats.computed_unreconciled
                + state.computed.len() as u64,
            "exact accounting after every event and restore"
        );
        assert!(
            state
                .computed
                .keys()
                .all(|slot| { *slot >= state.floor && !state.reconciled.contains(slot) })
        );
        assert!(
            state
                .cluster
                .keys()
                .all(|slot| { *slot >= state.floor && !state.reconciled.contains(slot) })
        );
        let cluster_pending = state
            .cluster
            .iter()
            .filter(|(slot, tally)| {
                if tally.confirmed.is_some() {
                    assert!(!state.computed.contains_key(slot));
                    true
                } else {
                    false
                }
            })
            .count();
        assert_eq!(oracle.pending(), state.computed.len() + cluster_pending);
        assert_eq!(oracle.computed_pending(), state.computed.len());
        assert_eq!(oracle.confirmed_cluster_pending(), cluster_pending);
        assert_eq!(oracle.floor(), state.floor);
        assert_eq!(
            oracle.oldest_unreconciled(),
            state.computed.keys().next().copied()
        );
        state
    }

    #[derive(Clone, Copy)]
    enum Event {
        Computed(Slot, Hash),
        Vote(Pubkey, Slot, Hash),
    }

    fn apply_event(oracle: &mut Oracle, event: Event) -> Option<Reconcile> {
        match event {
            Event::Computed(slot, hash) => oracle.observe_computed(slot, hash),
            Event::Vote(voter, slot, hash) => oracle.observe_cluster_vote(voter, slot, hash),
        }
    }

    #[test]
    fn oracle_intake_outcomes_are_exclusive_and_preserve_zero_stake_tallies() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            let mut oracle = Oracle::new_with_catalog(28, two_epoch_catalog());
            assert_eq!(oracle.observe_cluster_vote(pk(250), 27, h(1)), None);
            assert_eq!(oracle.observe_cluster_vote(pk(0), 64, h(1)), None);
            assert!(oracle.cluster.is_empty());

            oracle.observe_computed(28, h(1));
            for voter in 0..5 {
                assert_eq!(oracle.observe_cluster_vote(pk(voter), 28, h(1)), None);
            }
            assert_eq!(
                oracle.observe_cluster_vote(pk(5), 28, h(1)),
                Some(Reconcile::Match(28))
            );
            // Already-reconciled rejection precedes the zero-stake classification.
            assert_eq!(oracle.observe_cluster_vote(pk(250), 28, h(1)), None);
            assert_eq!(oracle.observe_cluster_vote(pk(250), 29, h(1)), None);
            let before_duplicate = normalized(&oracle);
            assert_eq!(oracle.observe_cluster_vote(pk(250), 29, h(1)), None);
            assert_eq!(normalized(&oracle), before_duplicate);
            assert_eq!(oracle.observe_cluster_vote(pk(0), 29, h(1)), None);
            assert_eq!(oracle.observe_cluster_vote(pk(0), 29, h(1)), None);
            // Dedup is per voter AND hash; another hash adds weight as before.
            assert_eq!(oracle.observe_cluster_vote(pk(0), 29, h(2)), None);
            let state = normalized(&oracle);
            assert_eq!(
                state.cluster[&29].tallies[&h(1)],
                (BTreeSet::from([pk(0), pk(250)]), 10)
            );
            assert_eq!(state.stats.cluster_disagreements, 1);
            assert_eq!(
                oracle.pending(),
                0,
                "partial tallies are not pending counterparts"
            );
        });
        let out = collector.render();
        let samples: BTreeSet<_> = out
            .lines()
            .filter(|line| line.starts_with("bm_bankhash_oracle_intake_total{"))
            .collect();
        let expected: BTreeSet<_> = [
            ("below_floor", 1),
            ("already_reconciled", 1),
            ("unknown_epoch", 1),
            ("zero_stake", 1),
            ("duplicate_voter_hash", 2),
            ("weighted_addition", 7),
            ("duplicate_threshold_crossing", 1),
        ]
        .into_iter()
        .map(|(outcome, count)| {
            format!("bm_bankhash_oracle_intake_total{{outcome=\"{outcome}\"}} {count}")
        })
        .collect();
        assert_eq!(samples, expected.iter().map(String::as_str).collect());
    }

    #[test]
    fn oracle_restart_preserves_exhausted_hash_allowances() {
        for computed_first in [false, true] {
            let mut fresh = Oracle::new_with_catalog(28, two_epoch_catalog());
            if computed_first {
                fresh.observe_computed(28, h(99));
            }
            for voter in 0..6 {
                for hash in [h(10 + voter), h(20 + voter)] {
                    assert_eq!(fresh.observe_cluster_vote(pk(voter), 28, hash), None);
                }
            }
            let mut resumed = Oracle::restore_with_catalog(
                &fresh.checkpoint_blob(),
                28,
                two_epoch_catalog(),
                None,
            )
            .unwrap();
            for voter in 0..6 {
                // Previously this manufactured a 60% crossing only after restore.
                assert_eq!(fresh.observe_cluster_vote(pk(voter), 28, h(99)), None);
                assert_eq!(resumed.observe_cluster_vote(pk(voter), 28, h(99)), None);
                assert_eq!(normalized(&fresh), normalized(&resumed));
                resumed = Oracle::restore_with_catalog(
                    &resumed.checkpoint_blob(),
                    28,
                    two_epoch_catalog(),
                    None,
                )
                .unwrap();
            }
            if !computed_first {
                assert_eq!(fresh.observe_computed(28, h(99)), None);
                assert_eq!(resumed.observe_computed(28, h(99)), None);
            }
            assert_eq!(normalized(&fresh), normalized(&resumed));
            assert_eq!(resumed.stats().matched, 0);
            assert_eq!(resumed.stats().mismatched, 0);
            assert_eq!(resumed.computed_pending(), 1);
        }
    }

    #[test]
    fn oracle_restore_rejects_over_cap_persisted_evidence() {
        let mut oracle = Oracle::new_with_catalog(28, two_epoch_catalog());
        oracle.observe_cluster_vote(pk(0), 28, h(1));
        let mut saved = normalized(&oracle);
        for hash in [h(2), h(3)] {
            saved
                .cluster
                .get_mut(&28)
                .unwrap()
                .tallies
                .insert(hash, (BTreeSet::from([pk(0)]), 10));
        }
        let error = Oracle::restore_with_catalog(
            &bincode::serialize(&saved).unwrap(),
            28,
            two_epoch_catalog(),
            None,
        )
        .err()
        .expect("invalid admission history must reject the checkpoint");
        assert!(error.contains("decode v2/v3 oracle checkpoint"));
        assert!(error.contains("two distinct hashes per voter"));
    }

    #[test]
    fn oracle_multigeneration_equivalence() {
        let mut fresh = Oracle::new_with_catalog(28, two_epoch_catalog());
        let mut resumed = Oracle::new_with_catalog(28, two_epoch_catalog());
        let mut current = 28;
        let mut generations = 0;
        for slot in 28..60 {
            let voters: Vec<_> = if slot < 32 {
                (0..10).collect()
            } else {
                vec![20, 21, 22]
            };
            let hash = h(slot as u8);
            let mut events = vec![Event::Vote(pk(250), slot, hash)]; // zero stake
            // Alternate votes-before-compute and computed-before-votes; every
            // event round-trips, including partial and already-latched tallies.
            if slot % 2 == 0 {
                events.push(Event::Computed(slot, hash));
            }
            for voter in voters {
                events.push(Event::Vote(pk(voter), slot, hash));
                events.push(Event::Vote(pk(voter), slot, hash));
            }
            if slot % 2 != 0 {
                events.push(Event::Computed(slot, hash));
            }
            events.push(Event::Vote(pk(0), 1, hash)); // below floor
            events.push(Event::Vote(pk(20), 64, hash)); // unknown epoch
            for event in events {
                current = current.max(slot);
                assert_eq!(
                    apply_event(&mut fresh, event),
                    apply_event(&mut resumed, event)
                );
                let expected = normalized(&fresh);
                assert_eq!(expected, normalized(&resumed));
                resumed = Oracle::restore_with_catalog(
                    &resumed.checkpoint_blob(),
                    current,
                    two_epoch_catalog(),
                    None,
                )
                .unwrap();
                generations += 1;
                assert_eq!(expected, normalized(&resumed));
            }
        }
        assert!(generations >= 3);
        assert_eq!(fresh.stats().matched, 32);
        assert_eq!(resumed.stats().matched, 32);
        assert_eq!(resumed.pending(), 0);
        assert_eq!(resumed.reconciled_frontier(), 59);
    }

    #[test]
    fn retention_accounting_survives_repeated_resume() {
        let (stakes, total) = stakes_10();
        let mut fresh = Oracle::new(0, stakes.clone(), total);
        let mut resumed = Oracle::new(0, stakes.clone(), total);
        let mut events = vec![
            Event::Computed(1, h(1)),
            Event::Computed(3, h(3)),
            Event::Computed(4, h(4)),
        ];
        for voter in 0..6 {
            // An unfinished computed slot, a cluster-only slot, a match, and
            // a mismatch. Both hash candidates at slot 1 survive restarts.
            if voter < 5 {
                events.push(Event::Vote(pk(voter), 1, h(1)));
            }
            events.push(Event::Vote(pk(voter), 2, h(2)));
            events.push(Event::Vote(pk(voter), 3, h(3)));
            events.push(Event::Vote(pk(voter), 4, h(9)));
        }
        events.extend([
            Event::Vote(pk(9), 1, h(8)),
            Event::Computed(RETENTION_SLOTS, h(5)),
            Event::Computed(RETENTION_SLOTS + 1, h(6)),
            Event::Vote(pk(5), 1, h(1)), // late completing vote is now ineligible
            Event::Computed(2 * RETENTION_SLOTS + 3, h(7)),
        ]);
        let mut current = 0;
        for event in events {
            let slot = match event {
                Event::Computed(slot, _) | Event::Vote(_, slot, _) => slot,
            };
            current = current.max(slot);
            assert_eq!(
                apply_event(&mut fresh, event),
                apply_event(&mut resumed, event)
            );
            if matches!(event, Event::Computed(RETENTION_SLOTS, _)) {
                assert_eq!(fresh.oldest_unreconciled(), Some(1));
                assert_eq!(fresh.stats().computed_unreconciled, 0);
            }
            if matches!(event, Event::Computed(slot, _) if slot == RETENTION_SLOTS + 1) {
                assert_eq!(fresh.oldest_unreconciled(), Some(RETENTION_SLOTS));
                assert_eq!(fresh.stats().computed_unreconciled, 1);
            }
            let expected = normalized(&fresh);
            assert_eq!(expected, normalized(&resumed));
            resumed = Oracle::restore(&resumed.checkpoint_blob(), current, stakes.clone(), total)
                .unwrap();
            assert_eq!(expected, normalized(&resumed));
        }
        assert_eq!(resumed.stats().computed, 6);
        assert_eq!(resumed.stats().matched, 1);
        assert_eq!(resumed.stats().mismatched, 1);
        assert_eq!(resumed.stats().computed_unreconciled, 3);
        assert_eq!(resumed.stats().cluster_only, 1);
        assert_eq!(resumed.pending(), 1);
        assert_eq!(resumed.oldest_unreconciled(), Some(2 * RETENTION_SLOTS + 3));
    }

    #[test]
    fn reconciles_match_only_once_threshold_crossed() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(100, stakes, total);
        // bm computes slot 101 first; votes arrive later.
        assert_eq!(oracle.observe_computed(101, h(7)), None);
        // 5 voters = 50 stake (< 52): not yet confirmed, no reconcile.
        for i in 0..5u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 101, h(7)), None);
        }
        // 6th voter = 60 stake (> 52): crosses → reconciles MATCH.
        assert_eq!(
            oracle.observe_cluster_vote(pk(5), 101, h(7)),
            Some(Reconcile::Match(101))
        );
        assert_eq!(oracle.stats().matched, 1);
        // Reconciled once only; later votes are inert.
        assert_eq!(oracle.observe_cluster_vote(pk(6), 101, h(7)), None);
    }

    #[test]
    fn duplicate_voter_is_not_double_counted() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(1));
        // The same 5 voters hammered repeatedly stays at 50 stake (< 52).
        for _ in 0..3 {
            for i in 0..5u8 {
                assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(1)), None);
            }
        }
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
    }

    #[test]
    fn reconciles_mismatch_when_majority_attests_other_hash() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(2)); // bm computed h(2)
        let mut last = None;
        for i in 0..6u8 {
            last = oracle.observe_cluster_vote(pk(i), 5, h(1)); // cluster attests h(1)
        }
        assert_eq!(
            last,
            Some(Reconcile::Mismatch {
                slot: 5,
                computed: h(2),
                cluster: h(1),
            })
        );
        assert_eq!(oracle.stats().mismatched, 1);
    }

    #[test]
    fn split_minority_votes_never_confirm() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(2));
        // 4 voters attest h(1) (40), 5 voters attest h(9) (50): neither > 52.
        for i in 0..4u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(1)), None);
        }
        for i in 4..9u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(9)), None);
        }
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
        assert!(oracle.stats().cluster_disagreements >= 1);
    }

    #[test]
    fn retention_counts_confirmed_but_unreconciled_as_cluster_only() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        // Slot 3 duplicate-confirms (6 voters) but bm never computes it.
        for i in 0..6u8 {
            oracle.observe_cluster_vote(pk(i), 3, h(1));
        }
        // Slot 9 reconciles as a match.
        for i in 0..6u8 {
            oracle.observe_cluster_vote(pk(i), 9, h(2));
        }
        oracle.observe_computed(9, h(2));
        // Executing far enough ahead moves the explicit retention floor to 4,
        // dropping slot 3 but retaining slot 9.
        oracle.observe_computed(RETENTION_SLOTS + 3, h(3));
        assert_eq!(oracle.stats().cluster_only, 1); // slot 3 dropped unmatched
        assert_eq!(oracle.stats().matched, 1);
        assert!(oracle.reconciled.contains(&9));
        assert!(!oracle.cluster.contains_key(&3));
    }

    #[test]
    fn expiration_diagnostics_only_report_actual_expiry_and_cap_large_jumps() {
        use std::sync::{Arc, Mutex};
        struct LogWriter(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let output = bytes.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || LogWriter(output.clone()))
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let (stakes, total) = stakes_10();
            let mut oracle = Oracle::new(1, stakes, total);
            for slot in 1..=24 {
                oracle.observe_computed(slot, h(slot as u8));
            }
            // S1: 30% for a different hash, 10% for the computed hash.
            for voter in 0..3 {
                oracle.observe_cluster_vote(pk(voter), 1, h(99));
            }
            oracle.observe_cluster_vote(pk(0), 1, h(99)); // duplicate
            oracle.observe_cluster_vote(pk(3), 1, h(1));
            // S2: no evidence. S3: reconciled, never an expiry diagnostic.
            for voter in 0..6 {
                oracle.observe_cluster_vote(pk(voter), 3, h(3));
            }
            assert_eq!(oracle.stats().matched, 1);
            assert!(bytes.lock().unwrap().is_empty());
            let before = oracle.checkpoint_blob();
            let expired = oracle.expiring_computed(4);
            assert_eq!(
                (
                    expired.old_floor,
                    expired.new_floor,
                    expired.count,
                    expired.len
                ),
                (1, 4, 2, 2)
            );
            assert_eq!(&expired.oldest[..expired.len], &[(1, h(1)), (2, h(2))]);
            assert_eq!(
                oracle.checkpoint_blob(),
                before,
                "diagnostic projection is read-only"
            );
            oracle.observe_computed(RETENTION_SLOTS + 3, h(90)); // actual floor4
            assert_eq!(oracle.stats().computed_unreconciled, 2);
            assert_eq!(oracle.floor(), 4);
            assert_eq!(oracle.oldest_unreconciled(), Some(4));
            let log = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
            let lines: Vec<_> = log
                .lines()
                .filter(|line| line.contains("event=\"oracle_computed_expired\""))
                .collect();
            assert_eq!(lines.len(), 2, "{log}");
            for (line, slot) in lines.iter().zip([1, 2]) {
                assert!(line.contains(&format!("slot={slot} ")));
                assert!(line.contains(&format!("computed_hash={}", h(slot))));
                assert!(line.contains("old_floor=1 new_floor=4"));
                assert!(line.contains("total_stake=Some(100)"));
                assert!(line.contains("duplicate_threshold_stake=Some(52)"));
            }
            assert!(lines[0].contains(&format!("highest_candidate_hash=Some({})", h(99))));
            assert!(lines[0].contains("highest_candidate_stake=30"));
            assert!(lines[0].contains("highest_candidate_distinct_voters=3"));
            assert!(lines[0].contains("distinct_voters=4 hash_count=2"));
            assert!(lines[1].contains("highest_candidate_hash=None"));
            assert!(lines[1].contains("highest_candidate_stake=0"));
            assert!(lines[1].contains("distinct_voters=0 hash_count=0"));
            bytes.lock().unwrap().clear();
            let expired = oracle.expiring_computed(30);
            assert_eq!((expired.count, expired.len), (21, MAX_EXPIRATION_DETAILS));
            assert_eq!(
                expired.oldest.map(|(slot, _)| slot),
                [4, 5, 6, 7, 8, 9, 10, 11]
            );
            oracle.observe_computed(RETENTION_SLOTS + 29, h(91));
            assert_eq!(oracle.stats().computed_unreconciled, 23);
            assert_eq!(oracle.oldest_unreconciled(), Some(RETENTION_SLOTS + 3));
            let log = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
            assert_eq!(
                log.matches("event=\"oracle_computed_expired\"").count(),
                MAX_EXPIRATION_DETAILS
            );
            assert_eq!(
                log.matches("event=\"oracle_computed_expiry_suppressed\"")
                    .count(),
                1
            );
            assert!(log.contains("expired_count=21 emitted_count=8 suppressed_count=13"));
            bytes.lock().unwrap().clear();
            oracle.observe_computed(RETENTION_SLOTS + 29, h(91)); // no floor advance
            oracle.observe_computed(RETENTION_SLOTS + 30, h(92)); // no computed expiry
            assert!(bytes.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn computed_hash_ages_out_explicitly_never_silently() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(1, h(1));
        oracle.observe_computed(RETENTION_SLOTS + 1, h(2));
        assert_eq!(oracle.stats().computed_unreconciled, 1);
        assert!(!oracle.computed.contains_key(&1));
        assert_eq!(oracle.oldest_unreconciled(), Some(RETENTION_SLOTS + 1));
    }

    #[test]
    fn pending_state_survives_checkpoint_round_trip() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes.clone(), total);
        oracle.observe_computed(5, h(7));
        for i in 0..5u8 {
            oracle.observe_cluster_vote(pk(i), 5, h(7));
        }
        let blob = oracle.checkpoint_blob();
        let mut restored = Oracle::restore(&blob, 5, stakes, total).unwrap();
        assert_eq!(restored.stats().computed, 1);
        assert_eq!(restored.oldest_unreconciled(), Some(5));
        assert_eq!(
            restored.observe_cluster_vote(pk(5), 5, h(7)),
            Some(Reconcile::Match(5))
        );
    }

    #[test]
    fn pending_adjacent_epochs_restore_with_distinct_stakes_and_thresholds() {
        let catalog = two_epoch_catalog();
        let mut oracle = Oracle::new_with_catalog(0, catalog.clone());
        oracle.observe_computed(31, h(7));
        oracle.observe_computed(32, h(8));

        // Epoch 0 totals 100, so 5 * 10 remains below its threshold of 52.
        for voter in 0..5 {
            assert_eq!(oracle.observe_cluster_vote(pk(voter), 31, h(7)), None);
        }
        // Epoch 1 totals 60, so one 20-stake voter remains below 31.
        assert_eq!(oracle.observe_cluster_vote(pk(20), 32, h(8)), None);

        let blob = oracle.checkpoint_blob();
        let saved: OracleCheckpoint = bincode::deserialize(&blob).unwrap();
        assert_eq!(saved.version, CHECKPOINT_VERSION);
        assert_eq!(saved.epoch_fingerprints.len(), 2);

        let mut restored = Oracle::restore_with_catalog(&blob, 32, catalog, None).unwrap();
        assert_eq!(
            restored.observe_cluster_vote(pk(5), 31, h(7)),
            Some(Reconcile::Match(31))
        );
        assert_eq!(
            restored.observe_cluster_vote(pk(21), 32, h(8)),
            Some(Reconcile::Match(32))
        );
    }

    #[test]
    fn checkpoint_refuses_changed_fingerprint_for_one_referenced_epoch() {
        let catalog = two_epoch_catalog();
        let mut oracle = Oracle::new_with_catalog(0, catalog);
        oracle.observe_computed(31, h(7));
        oracle.observe_computed(32, h(8));
        let blob = oracle.checkpoint_blob();

        let changed = EpochStakeCatalog::new(EpochSchedule::custom(
            TEST_SLOTS_PER_EPOCH,
            TEST_SLOTS_PER_EPOCH,
            false,
        ));
        publish_context(
            &changed,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        publish_context(&changed, 1, &[(20, 21), (21, 19), (22, 20)]);

        let error = match Oracle::restore_with_catalog(&blob, 32, changed, None) {
            Err(error) => error,
            Ok(_) => panic!("changed epoch context must fail restore"),
        };
        assert!(error.contains("epoch stake contexts"));
    }

    #[test]
    fn unknown_epoch_is_not_weighted_and_is_rejected_on_restore() {
        let complete = two_epoch_catalog();
        let mut oracle = Oracle::new_with_catalog(0, complete);
        oracle.observe_computed(32, h(8));
        let blob = oracle.checkpoint_blob();

        let incomplete = EpochStakeCatalog::new(EpochSchedule::custom(
            TEST_SLOTS_PER_EPOCH,
            TEST_SLOTS_PER_EPOCH,
            false,
        ));
        publish_context(
            &incomplete,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        let mut unknown = Oracle::new_with_catalog(0, incomplete.clone());
        assert_eq!(unknown.observe_cluster_vote(pk(20), 32, h(8)), None);
        assert!(unknown.cluster.is_empty());

        let error = match Oracle::restore_with_catalog(&blob, 32, incomplete, None) {
            Err(error) => error,
            Ok(_) => panic!("unknown epoch context must fail restore"),
        };
        assert!(error.contains("unknown epoch stake context"));
    }

    #[test]
    fn restores_v1_checkpoint_with_matching_single_epoch_context() {
        let (stakes, total) = stakes_10();
        let catalog = static_stake_catalog(stakes.clone(), total).unwrap();
        let blob = bincode::serialize(&OracleCheckpointV1 {
            version: LEGACY_CHECKPOINT_VERSION_1,
            cluster: HashMap::new(),
            computed: HashMap::from([(5, h(7))]),
            reconciled: HashSet::new(),
            stats: OracleStats {
                computed: 1,
                ..OracleStats::default()
            },
            floor: 0,
            reconciled_frontier: 0,
            stake_fingerprint: legacy_stake_fingerprint(&stakes, total),
        })
        .unwrap();

        let mut changed_stakes = stakes.clone();
        changed_stakes.insert(pk(0), 11);
        let changed_catalog = static_stake_catalog(changed_stakes, total + 1).unwrap();
        let error = match Oracle::restore_with_catalog(&blob, 5, changed_catalog, None) {
            Err(error) => error,
            Ok(_) => panic!("changed v1 stake context must fail restore"),
        };
        assert!(error.contains("v1 oracle checkpoint stake context"));

        let mut restored = Oracle::restore_with_catalog(&blob, 5, catalog, None).unwrap();
        for voter in 0..5 {
            assert_eq!(restored.observe_cluster_vote(pk(voter), 5, h(7)), None);
        }
        assert_eq!(
            restored.observe_cluster_vote(pk(5), 5, h(7)),
            Some(Reconcile::Match(5))
        );
    }

    /// C3 regression: pre-catalog builds fingerprinted the FULL manifest stake
    /// map, which on mainnet includes zero-stake vote accounts. The catalog
    /// holds only positive-stake records, so the recompute-from-catalog path
    /// cannot verify such a checkpoint — the caller must supply the legacy
    /// full-map weights, and with them the warm resume must succeed.
    #[test]
    fn restores_v1_checkpoint_written_with_zero_stake_entries() {
        let (stakes, total) = stakes_10();
        let catalog = static_stake_catalog(stakes.clone(), total).unwrap();
        // The v1 writer's map carried a zero-stake vote account the catalog
        // cannot represent.
        let mut legacy_map = stakes.clone();
        legacy_map.insert(pk(200), 0);
        let blob = bincode::serialize(&OracleCheckpointV1 {
            version: LEGACY_CHECKPOINT_VERSION_1,
            cluster: HashMap::new(),
            computed: HashMap::from([(5, h(7))]),
            reconciled: HashSet::new(),
            stats: OracleStats {
                computed: 1,
                ..OracleStats::default()
            },
            floor: 0,
            reconciled_frontier: 0,
            stake_fingerprint: legacy_stake_fingerprint(&legacy_map, total),
        })
        .unwrap();

        // Without the legacy weights the fingerprint is unverifiable → refused.
        let error = match Oracle::restore_with_catalog(&blob, 5, catalog.clone(), None) {
            Err(error) => error,
            Ok(_) => panic!("zero-stake v1 fingerprint must fail the catalog recompute"),
        };
        assert!(error.contains("v1 oracle checkpoint stake context"));

        // With them, the checkpoint restores and reconciles normally.
        let legacy = (legacy_map, total);
        let mut restored =
            Oracle::restore_with_catalog(&blob, 5, catalog.clone(), Some(&legacy)).unwrap();
        for voter in 0..5 {
            assert_eq!(restored.observe_cluster_vote(pk(voter), 5, h(7)), None);
        }
        assert_eq!(
            restored.observe_cluster_vote(pk(5), 5, h(7)),
            Some(Reconcile::Match(5))
        );

        // A replaced manifest (different weights) still fails loud.
        let mut changed = legacy.0.clone();
        changed.insert(pk(0), 11);
        let changed = (changed, total + 1);
        let error = match Oracle::restore_with_catalog(&blob, 5, catalog, Some(&changed)) {
            Err(error) => error,
            Ok(_) => panic!("changed legacy stake weights must fail restore"),
        };
        assert!(error.contains("v1 oracle checkpoint stake context"));
    }

    #[test]
    fn v1_checkpoint_cannot_span_epoch_contexts() {
        let catalog = two_epoch_catalog();
        let context = catalog.get(0).unwrap();
        let blob = bincode::serialize(&OracleCheckpointV1 {
            version: LEGACY_CHECKPOINT_VERSION_1,
            cluster: HashMap::new(),
            computed: HashMap::from([(31, h(7)), (32, h(8))]),
            reconciled: HashSet::new(),
            stats: OracleStats::default(),
            floor: 0,
            reconciled_frontier: 0,
            stake_fingerprint: legacy_stake_fingerprint(
                context.stakes().as_ref(),
                context.total_stake().get(),
            ),
        })
        .unwrap();

        let error = match Oracle::restore_with_catalog(&blob, 32, catalog, None) {
            Err(error) => error,
            Ok(_) => panic!("multi-epoch v1 checkpoint must fail restore"),
        };
        assert!(error.contains("multiple epoch stake contexts"));
    }

    #[test]
    fn checkpoint_refuses_a_different_manifest_stake_context() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes.clone(), total);
        oracle.observe_computed(1, h(1));
        let blob = oracle.checkpoint_blob();
        let mut changed = stakes;
        changed.insert(pk(0), 11);
        let error = match Oracle::restore(&blob, 1, changed, total + 1) {
            Err(error) => error,
            Ok(_) => panic!("different stake context must fail restore"),
        };
        assert!(error.contains("stake context"));
    }

    #[test]
    fn below_floor_is_ignored() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(100, stakes, total);
        assert_eq!(oracle.observe_computed(50, h(1)), None);
        assert!(oracle.computed.is_empty());
        assert_eq!(oracle.observe_cluster_vote(pk(0), 50, h(1)), None);
        assert!(oracle.cluster.is_empty());
    }
}
