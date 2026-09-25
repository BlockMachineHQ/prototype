//! Per-slot sysvar synthesis, byte-exact to Agave 4.2.1.
//!
//! A bank rewrites a small set of sysvar accounts as it crosses each slot
//! boundary, and those rewritten accounts are part of the slot's
//! lattice-hash delta — so to reproduce mainnet's bank hash we must reproduce
//! the sysvar account BYTES exactly, not just the values execution happens to
//! read. Mirrors `Bank::{update_slot_hashes, update_clock, update_slot_history}`
//! and the `create_account_with_fields` / `adjust_sysvar_balance_for_rent`
//! account-construction path.
//!
//! Per intra-epoch slot (no epoch boundary, no hard fork) exactly four sysvar
//! accounts change:
//!
//! - **SlotHashes** (at bank construction) — `add(parent_slot, parent_bank_hash)`.
//!   The hash is now the parent's REAL bank hash (the driver's parent-hash
//!   chain), not a placeholder, which is required for the bytes to match.
//!   Always serialized to 20 488 bytes (512 entries), zero-padded.
//! - **Clock** (at bank construction) — `slot`/`epoch`/`leader_schedule_epoch`
//!   exact from the slot + `EpochSchedule`; `unix_timestamp` the stake-weighted
//!   vote-timestamp estimate (`timestamp::calculate_stake_weighted_timestamp`),
//!   clamped to never decrease; `epoch_start_timestamp` carried forward
//!   intra-epoch. 40 bytes.
//! - **SlotHistory** (at freeze) — `add(slot)` for the current slot. 131 097 bytes.
//! - **RecentBlockhashes** (at the block boundary) — `register_recent_blockhash`
//!   prepends the slot's blockhash with its derived governor fee (newest-first)
//!   and rewrites the account. Deprecated for execution READS, but agave STILL
//!   rewrites the ACCOUNT every slot (`update_recent_blockhashes`), so it is part
//!   of the slot's accounts-delta and MUST be reproduced for the bank hash to
//!   match. 6008 bytes (150 entries), zero-padded.
//!
//! Deliberately NOT rewritten intra-epoch (agave no-ops them): StakeHistory and
//! LastRestartSlot (epoch-boundary / hard-fork only). The snapshot's accounts for
//! those carry forward unchanged.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::{Clock, Slot, UnixTimestamp};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_runtime::sysvar_updates::{
    adjust_sysvar_balance_for_rent, inherit_specially_retained_account_fields,
};
use solana_sdk_ids::sysvar;
use solana_slot_hashes::SlotHashes;
use solana_slot_history::SlotHistory;

use crate::slot_params::SlotParamsArchive;
use crate::timestamp::{
    MAX_ALLOWABLE_DRIFT_PERCENTAGE_FAST, MAX_ALLOWABLE_DRIFT_PERCENTAGE_SLOW_V2, MaxAllowableDrift,
    calculate_stake_weighted_timestamp,
};

/// `solana_sysvar`'s golden `SysvarSerialize::size_of` overrides — the data
/// length agave always allocates for each, zero-padding past the live bytes.
const SLOT_HASHES_LEN: usize = solana_slot_hashes::SIZE;
const SLOT_HISTORY_LEN: usize = solana_slot_history::SIZE;
/// RecentBlockhashes golden `size_of`: `8` (vec len) + `MAX_RECENT_BLOCKHASHES`
/// × `40` (32-byte hash + 8-byte lamports_per_signature) = 6008.
pub(crate) const RECENT_BLOCKHASHES_LEN: usize = 6008;
pub(crate) const MAX_RECENT_BLOCKHASHES: usize = 150;
/// Static fee used by the standalone sysvar fixtures.
#[cfg(test)]
const LAMPORTS_PER_SIGNATURE: u64 = 5000;

pub struct SlotSysvars {
    epoch_schedule: EpochSchedule,
    /// Historical slot-parameter archive: the timestamp estimate's PoH offset
    /// is integrated piecewise across slot-time regimes (agave
    /// `Bank::get_timestamp_estimate`, runtime/src/bank.rs at the Cargo.toml pin). Rebuilt at each
    /// epoch-boundary swap.
    slot_params: Arc<SlotParamsArchive>,
    clock: Clock,
    // Logical data remains cached per branch. This does not claim native parity
    // for malformed-present sysvar data; account fields come from the live view.
    slot_hashes: SlotHashes,
    slot_history: SlotHistory,
    recent_blockhashes: VecDeque<(Hash, u64)>,
}

/// Manual clone: the SDK's `SlotHashes` is not `Clone`, so reconstruct it
/// from its entries via `slot_hashes_snapshot` (same pattern).
impl Clone for SlotSysvars {
    fn clone(&self) -> Self {
        Self {
            epoch_schedule: self.epoch_schedule.clone(),
            slot_params: Arc::clone(&self.slot_params),
            clock: self.clock.clone(),
            slot_hashes: self.slot_hashes_snapshot(),
            slot_history: self.slot_history.clone(),
            recent_blockhashes: self.recent_blockhashes.clone(),
        }
    }
}

impl SlotSysvars {
    pub fn new(
        clock: Clock,
        slot_hashes: SlotHashes,
        slot_history: SlotHistory,
        recent_blockhashes_account: AccountSharedData,
        epoch_schedule: EpochSchedule,
        slot_params: Arc<SlotParamsArchive>,
    ) -> Self {
        let recent_blockhashes = parse_recent_blockhashes(recent_blockhashes_account.data())
            .unwrap_or_else(|error| panic!("invalid RecentBlockhashes sysvar account: {error}"));
        Self {
            epoch_schedule,
            slot_params,
            clock,
            slot_hashes,
            slot_history,
            recent_blockhashes,
        }
    }

    /// Swap in the epoch-boundary archive rebuild (agave refreshes slot params
    /// at every `process_new_epoch`). Called between slots by the driver's
    /// `advance_epoch`.
    pub fn update_slot_params(&mut self, slot_params: Arc<SlotParamsArchive>) {
        self.slot_params = slot_params;
    }

    /// Bank-construction sysvar rewrites for `slot` (parent `parent_slot`,
    /// whose real bank hash is `parent_bank_hash`): SlotHashes += parent, and
    /// the recomputed Clock. Returns the accounts to stage (the driver mixes
    /// them into the lattice and refills the SVM sysvar cache from them).
    ///
    /// `recent_timestamps` is each staked vote account's live `(last_voted_slot,
    /// timestamp)`; `epoch_stakes` is the frozen per-epoch stake weighting.
    #[allow(clippy::too_many_arguments)]
    pub fn advance(
        &mut self,
        slot: Slot,
        parent_slot: Slot,
        parent_bank_hash: Hash,
        recent_timestamps: &HashMap<Pubkey, (Slot, UnixTimestamp)>,
        epoch_stakes: &HashMap<Pubkey, (u64, ())>,
        rent: &Rent,
        current: [Option<&AccountSharedData>; 2],
    ) -> Vec<(Pubkey, AccountSharedData)> {
        // `SlotHashes::add` dedups by slot and keeps the newest 512 sorted, so a
        // re-add of an already-present parent is a no-op overwrite.
        self.slot_hashes.add(parent_slot, parent_bank_hash);

        self.update_clock(slot, parent_slot, recent_timestamps, epoch_stakes);

        let clock_account = sysvar_account(current[1], &self.clock, rent);
        let slot_hashes_account = sysvar_account_from_bytes(
            current[0],
            &wincode::serialize(&self.slot_hashes).expect("serialize SlotHashes"),
            SLOT_HASHES_LEN,
            rent,
        );

        vec![
            (sysvar::slot_hashes::id(), slot_hashes_account),
            (sysvar::clock::id(), clock_account),
        ]
    }

    /// Freeze-time sysvar rewrites: SlotHistory marks `slot` present, and the
    /// slot's `blockhash` is registered into RecentBlockhashes (agave's
    /// `register_recent_blockhash` at the block boundary). Both accounts are part
    /// of the slot's accounts-delta; the driver mixes them into the lattice.
    #[cfg(test)]
    pub fn finalize(
        &mut self,
        slot: Slot,
        blockhash: Hash,
        lamports_per_signature: u64,
        rent: &Rent,
        current: [Option<&AccountSharedData>; 2],
    ) -> Vec<(Pubkey, AccountSharedData)> {
        vec![
            (
                sysvar::slot_history::id(),
                self.finalize_history(slot, rent, current[0]),
            ),
            (
                sysvar::recent_blockhashes::id(),
                self.register_blockhash(blockhash, lamports_per_signature, rent, current[1]),
            ),
        ]
    }

    pub(crate) fn finalize_history(
        &mut self,
        slot: Slot,
        rent: &Rent,
        current: Option<&AccountSharedData>,
    ) -> AccountSharedData {
        self.slot_history.add(slot);
        sysvar_account_from_bytes(
            current,
            &wincode::serialize(&self.slot_history).expect("serialize SlotHistory"),
            SLOT_HISTORY_LEN,
            rent,
        )
    }

    pub(crate) fn register_blockhash(
        &mut self,
        blockhash: Hash,
        lamports_per_signature: u64,
        rent: &Rent,
        current: Option<&AccountSharedData>,
    ) -> AccountSharedData {
        // Prepend this slot's blockhash (newest-first) and re-serialize. `old`
        // entries past 150 fall off the back, matching the BlockhashQueue ring.
        self.recent_blockhashes
            .push_front((blockhash, lamports_per_signature));
        self.recent_blockhashes.truncate(MAX_RECENT_BLOCKHASHES);
        sysvar_account_from_bytes(
            current,
            &serialize_recent_blockhashes(&self.recent_blockhashes),
            RECENT_BLOCKHASHES_LEN,
            rent,
        )
    }

    /// A standalone copy of the live SlotHashes for ALT resolution. `SlotHashes`
    /// is not `Clone`, so reconstruct it from its (already descending-sorted)
    /// entries via `SlotHashes::new`.
    pub fn slot_hashes_snapshot(&self) -> SlotHashes {
        SlotHashes::new(self.slot_hashes.slot_hashes())
    }

    /// The branch Clock's current slot (diagnostic/snapshot read).
    #[cfg(test)]
    pub fn clock_slot(&self) -> Slot {
        self.clock.slot
    }

    /// Mirror of `Bank::update_clock` + `get_timestamp_estimate` (intra-epoch).
    fn update_clock(
        &mut self,
        slot: Slot,
        parent_slot: Slot,
        recent_timestamps: &HashMap<Pubkey, (Slot, UnixTimestamp)>,
        epoch_stakes: &HashMap<Pubkey, (u64, ())>,
    ) {
        let epoch = self.epoch_schedule.get_epoch(slot);
        let parent_epoch = self.epoch_schedule.get_epoch(parent_slot);

        let ancestor_timestamp = self.clock.unix_timestamp;
        // agave passes `Some((first_slot_in_epoch(parent_epoch), parent_clock
        // .epoch_start_timestamp))` as the drift anchor.
        let epoch_start_anchor = Some((
            self.epoch_schedule.get_first_slot_in_epoch(parent_epoch),
            self.clock.epoch_start_timestamp,
        ));
        let max_allowable_drift = MaxAllowableDrift {
            fast: MAX_ALLOWABLE_DRIFT_PERCENTAGE_FAST,
            slow: MAX_ALLOWABLE_DRIFT_PERCENTAGE_SLOW_V2,
        };
        // Pinned `Bank::get_timestamp_estimate` (runtime/src/bank.rs): the elapsed
        // PoH duration covers slots `(from_slot, to_slot]`, integrated
        // piecewise across historical slot-time regimes.
        let slot_params = self.slot_params.clone();
        let elapsed_slot_duration = move |from_slot: Slot, to_slot: Slot| {
            if from_slot >= to_slot {
                Duration::ZERO
            } else {
                Duration::from_nanos_u128(
                    slot_params.slot_range_duration_nanos(from_slot.saturating_add(1), to_slot),
                )
            }
        };

        // `unix_timestamp` starts at the parent's value and only moves to the
        // estimate when one exists; it never decreases (monotonic clamp).
        let mut unix_timestamp = ancestor_timestamp;
        if let Some(estimate) = calculate_stake_weighted_timestamp(
            recent_timestamps,
            epoch_stakes,
            slot,
            elapsed_slot_duration,
            epoch_start_anchor,
            max_allowable_drift,
        ) {
            unix_timestamp = estimate.max(ancestor_timestamp);
        }

        // Intra-epoch the epoch start carries forward; only an epoch boundary
        // refreshes it to the new timestamp.
        let epoch_start_timestamp = if parent_epoch != epoch {
            unix_timestamp
        } else {
            self.clock.epoch_start_timestamp
        };

        self.clock = Clock {
            slot,
            epoch_start_timestamp,
            epoch,
            leader_schedule_epoch: self.epoch_schedule.get_leader_schedule_epoch(slot),
            unix_timestamp,
        };
    }
}

/// Reproduce `create_account_with_fields` + `adjust_sysvar_balance_for_rent`:
/// the account is owned by the sysvar program, non-executable, its data is the
/// bincode serialization front-loaded into a zero-filled buffer of the golden
/// `size_of` length, and its lamports are `max(rent_min(data_len),
/// inherited_lamports, 1)` via pinned `sysvar_updates::adjust_sysvar_balance_for_rent`.
/// `rent_epoch` is inherited but is irrelevant — the
/// lattice does not hash it.
pub(crate) fn sysvar_account<T: solana_sysvar::SysvarSerialize>(
    current: Option<&AccountSharedData>,
    value: &T,
    rent: &Rent,
) -> AccountSharedData {
    let mut account = solana_account::create_account_shared_data_with_fields(
        value,
        inherit_specially_retained_account_fields(current),
    );
    adjust_sysvar_balance_for_rent(rent, &mut account);
    account
}

/// As `sysvar_account`, but for a value already serialized to bytes (the
/// RecentBlockhashes account, whose agave-exact layout we build by hand).
pub(crate) fn sysvar_account_from_bytes(
    current: Option<&AccountSharedData>,
    serialized: &[u8],
    size_of: usize,
    rent: &Rent,
) -> AccountSharedData {
    let data_len = size_of.max(serialized.len());
    let mut data = vec![0u8; data_len];
    data[..serialized.len()].copy_from_slice(serialized);
    finish_sysvar_account(current, data, rent)
}

/// Shared tail of `create_account_with_fields`: wrap the finished data buffer
/// (moved, not re-copied) with the rent-adjusted lamports + sysvar owner.
fn finish_sysvar_account(
    current: Option<&AccountSharedData>,
    data: Vec<u8>,
    rent: &Rent,
) -> AccountSharedData {
    let (lamports, rent_epoch) = inherit_specially_retained_account_fields(current);
    let mut account = AccountSharedData::from(solana_account::Account {
        lamports,
        data,
        owner: sysvar::id(),
        executable: false,
        rent_epoch,
    });
    adjust_sysvar_balance_for_rent(rent, &mut account);
    account
}

/// Parse the RecentBlockhashes sysvar account into a newest-first ring of
/// `(blockhash, lamports_per_signature)`. The on-account layout mirrors agave's
/// bincode `RecentBlockhashes(Vec<Entry>)`: a u64 count (LE) followed by each
/// `Entry` as `Hash(32) ‖ lamports_per_signature(u64 LE)`, then zero padding.
/// Entry 0 is the most recent (the BlockhashQueue sorts by descending
/// `hash_index` into the account).
pub(crate) fn parse_recent_blockhashes(data: &[u8]) -> Result<VecDeque<(Hash, u64)>, String> {
    if data.len() != RECENT_BLOCKHASHES_LEN {
        return Err(format!(
            "RecentBlockhashes data is {} bytes; expected {RECENT_BLOCKHASHES_LEN}",
            data.len()
        ));
    }

    let count_u64 = u64::from_le_bytes(
        data[0..8]
            .try_into()
            .map_err(|_| "RecentBlockhashes data has no count".to_string())?,
    );
    let count = usize::try_from(count_u64)
        .map_err(|_| format!("RecentBlockhashes count {count_u64} does not fit usize"))?;
    if count > MAX_RECENT_BLOCKHASHES {
        return Err(format!(
            "RecentBlockhashes count is {count}; maximum is {MAX_RECENT_BLOCKHASHES}"
        ));
    }

    let payload_len = 8usize
        .checked_add(
            count
                .checked_mul(40)
                .ok_or_else(|| "RecentBlockhashes payload length overflow".to_string())?,
        )
        .ok_or_else(|| "RecentBlockhashes payload length overflow".to_string())?;
    let mut entries = VecDeque::with_capacity(count);
    let mut off = 8;
    for index in 0..count {
        let entry = data
            .get(off..off + 40)
            .ok_or_else(|| format!("RecentBlockhashes entry {index} is truncated at byte {off}"))?;
        let hash = Hash::new_from_array(
            entry[..32]
                .try_into()
                .map_err(|_| format!("RecentBlockhashes entry {index} has a truncated hash"))?,
        );
        let lamports_per_signature = u64::from_le_bytes(
            entry[32..]
                .try_into()
                .map_err(|_| format!("RecentBlockhashes entry {index} has a truncated fee"))?,
        );
        entries.push_back((hash, lamports_per_signature));
        off += 40;
    }
    if data[payload_len..].iter().any(|byte| *byte != 0) {
        return Err("RecentBlockhashes account has nonzero trailing padding".to_string());
    }
    Ok(entries)
}

/// Serialize a newest-first ring back to agave's on-account byte layout (before
/// zero-padding to the golden size).
fn serialize_recent_blockhashes(entries: &VecDeque<(Hash, u64)>) -> Vec<u8> {
    let mut data = Vec::with_capacity(8 + entries.len() * 40);
    data.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for (hash, lamports_per_signature) in entries {
        data.extend_from_slice(hash.as_ref());
        data.extend_from_slice(&lamports_per_signature.to_le_bytes());
    }
    data
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slot_params::LEGACY_SLOT_PARAMS;

    /// A legacy-only archive (no slot-time gates active) — the mainnet shape
    /// through the end of epoch 1019.
    fn legacy_archive() -> Arc<SlotParamsArchive> {
        Arc::new(SlotParamsArchive::new(
            &agave_feature_set::FeatureSet::default(),
            &EpochSchedule::custom(432_000, 432_000, false),
            LEGACY_SLOT_PARAMS,
        ))
    }

    fn seed() -> (SlotSysvars, EpochSchedule, Slot) {
        let owner = sysvar::id();
        let epoch_schedule = EpochSchedule::custom(432_000, 432_000, false);
        let seed_slot = 432_000 * 988 + 10;
        let clock = Clock {
            slot: seed_slot,
            epoch: epoch_schedule.get_epoch(seed_slot),
            epoch_start_timestamp: 1_700_000_000,
            leader_schedule_epoch: epoch_schedule.get_leader_schedule_epoch(seed_slot),
            unix_timestamp: 1_700_000_000,
        };
        let slot_hashes = SlotHashes::new(&[(seed_slot, Hash::new_unique())]);
        let rent = Rent::default();
        let recent_blockhashes_account = AccountSharedData::new(
            rent.minimum_balance(RECENT_BLOCKHASHES_LEN),
            RECENT_BLOCKHASHES_LEN,
            &owner,
        );
        let sysvars = SlotSysvars::new(
            clock,
            slot_hashes,
            SlotHistory::default(),
            recent_blockhashes_account,
            epoch_schedule.clone(),
            legacy_archive(),
        );
        (sysvars, epoch_schedule, seed_slot)
    }

    #[test]
    fn recurring_sysvars_retain_only_current_fields_and_never_defund() {
        use solana_account::WritableAccount;
        let (mut sysvars, _, slot) = seed();
        let rent = Rent::default();
        let current: Vec<_> = (0..4)
            .map(|index| {
                let mut account =
                    AccountSharedData::new(10_000_000_000 + index, 7, &Pubkey::new_unique());
                account.set_rent_epoch(73 + index);
                account.set_executable(true);
                account
            })
            .collect();
        let mut writes = sysvars.advance(
            slot + 1,
            slot,
            Hash::new_unique(),
            &HashMap::new(),
            &HashMap::new(),
            &rent,
            [Some(&current[0]), Some(&current[1])],
        );
        writes.extend(sysvars.finalize(
            slot + 1,
            Hash::new_unique(),
            LAMPORTS_PER_SIGNATURE,
            &rent,
            [Some(&current[2]), Some(&current[3])],
        ));
        for ((_, account), old) in writes.iter().zip(&current) {
            assert_eq!(account.lamports(), old.lamports());
            assert_eq!(account.rent_epoch(), old.rent_epoch());
            assert_eq!(account.owner(), &sysvar::id());
            assert!(!account.executable());
            assert_ne!(account.data(), old.data());
        }
        let free = Rent::free();
        let mut next = sysvars.advance(
            slot + 2,
            slot + 1,
            Hash::new_unique(),
            &HashMap::new(),
            &HashMap::new(),
            &free,
            [Some(&writes[0].1), Some(&writes[1].1)],
        );
        next.extend(sysvars.finalize(
            slot + 2,
            Hash::new_unique(),
            LAMPORTS_PER_SIGNATURE,
            &free,
            [Some(&writes[2].1), Some(&writes[3].1)],
        ));
        for ((_, account), (_, old)) in next.iter().zip(&writes) {
            assert_eq!(account.lamports(), old.lamports());
            assert_eq!(account.rent_epoch(), old.rent_epoch());
        }
    }

    #[test]
    fn recurring_sysvars_absent_and_zero_balance_floor() {
        use solana_account::WritableAccount;
        let (mut sysvars, _, slot) = seed();
        let mut zero = AccountSharedData::default();
        zero.set_rent_epoch(91);
        for current in [None, Some(&zero)] {
            let mut writes = sysvars.advance(
                slot + 1,
                slot,
                Hash::new_unique(),
                &HashMap::new(),
                &HashMap::new(),
                &Rent::free(),
                [current; 2],
            );
            writes.extend(sysvars.finalize(
                slot + 1,
                Hash::new_unique(),
                LAMPORTS_PER_SIGNATURE,
                &Rent::free(),
                [current; 2],
            ));
            for (_, account) in writes {
                assert_eq!(account.lamports(), 1);
                assert_eq!(
                    account.rent_epoch(),
                    current.map_or(solana_clock::INITIAL_RENT_EPOCH, |a| a.rent_epoch())
                );
                assert_eq!(account.owner(), &sysvar::id());
                assert!(!account.executable());
            }
        }
    }

    #[test]
    fn advance_writes_exact_clock_fields_and_padded_slot_hashes() {
        let (mut sysvars, epoch_schedule, seed_slot) = seed();
        let rent = Rent::default();
        // Empty timestamp/stake maps: types inferred from `advance` below.
        let recent = HashMap::new();
        let stakes = HashMap::new();
        let slot = seed_slot + 100;
        let parent_hash = Hash::new_unique();
        let writes = sysvars.advance(
            slot,
            slot - 1,
            parent_hash,
            &recent,
            &stakes,
            &rent,
            [None; 2],
        );

        assert_eq!(writes[1].0, sysvar::clock::id());
        let clock: Clock = bincode::deserialize(writes[1].1.data()).unwrap();
        assert_eq!(clock.slot, slot);
        assert_eq!(clock.epoch, epoch_schedule.get_epoch(slot));
        assert_eq!(
            clock.leader_schedule_epoch,
            epoch_schedule.get_leader_schedule_epoch(slot)
        );
        // No vote timestamps → estimate is None → clock holds at the ancestor.
        assert_eq!(clock.unix_timestamp, 1_700_000_000);

        // SlotHashes data is always the golden length, zero-padded.
        assert_eq!(writes[0].0, sysvar::slot_hashes::id());
        assert_eq!(writes[0].1.data().len(), SLOT_HASHES_LEN);
        let slot_hashes: SlotHashes = wincode::deserialize(writes[0].1.data()).unwrap();
        assert_eq!(slot_hashes.slot_hashes()[0], (slot - 1, parent_hash));
        // Owner is the sysvar program, rent-exempt.
        assert_eq!(writes[0].1.owner(), &sysvar::id());
        assert_eq!(
            writes[0].1.lamports(),
            rent.minimum_balance(SLOT_HASHES_LEN)
        );
    }

    #[test]
    fn timestamp_is_stake_weighted_and_monotonic() {
        let (mut sysvars, epoch_schedule, seed_slot) = seed();
        let rent = Rent::default();
        let slot = seed_slot + 10;
        // The PoH offset is measured from the epoch start, not the seed: votes
        // matching it land inside the drift band so the estimate is taken
        // verbatim (no clamp).
        let epoch_start = epoch_schedule.get_first_slot_in_epoch(epoch_schedule.get_epoch(slot));
        let poh_secs = (slot - epoch_start) * 400 / 1000; // 400ms/slot
        let poh_matching_ts = 1_700_000_000 + poh_secs as i64;

        let v0 = Pubkey::new_unique();
        let v1 = Pubkey::new_unique();
        let mut recent = HashMap::new();
        recent.insert(v0, (slot, poh_matching_ts));
        recent.insert(v1, (slot, poh_matching_ts));
        let mut stakes = HashMap::new();
        stakes.insert(v0, (100u64, ()));
        stakes.insert(v1, (100u64, ()));

        let writes = sysvars.advance(
            slot,
            slot - 1,
            Hash::new_unique(),
            &recent,
            &stakes,
            &rent,
            [None; 2],
        );
        let clock: Clock = bincode::deserialize(writes[1].1.data()).unwrap();
        let ts1 = clock.unix_timestamp;
        // Stake-weighted median of two agreeing votes at the PoH estimate.
        assert_eq!(ts1, poh_matching_ts);

        // A subsequent slot whose (even drift-clamped) estimate is below the
        // ancestor must not move the clock backwards.
        let mut recent2 = HashMap::new();
        recent2.insert(v0, (slot, 1_600_000_000));
        recent2.insert(v1, (slot, 1_600_000_000));
        let writes2 = sysvars.advance(
            slot + 1,
            slot,
            Hash::new_unique(),
            &recent2,
            &stakes,
            &rent,
            [None; 2],
        );
        let clock2: Clock = bincode::deserialize(writes2[1].1.data()).unwrap();
        assert!(clock2.unix_timestamp >= ts1, "clock moved backwards");
        assert_eq!(clock2.unix_timestamp, ts1);
    }

    #[test]
    fn finalize_adds_slot_to_padded_history_and_registers_blockhash() {
        let (mut sysvars, _, seed_slot) = seed();
        let rent = Rent::default();
        let slot = seed_slot + 5;
        let blockhash = Hash::new_unique();
        let writes = sysvars.finalize(slot, blockhash, LAMPORTS_PER_SIGNATURE, &rent, [None; 2]);

        // SlotHistory marks the slot present, padded to the golden length.
        assert_eq!(writes[0].0, sysvar::slot_history::id());
        assert_eq!(writes[0].1.data().len(), SLOT_HISTORY_LEN);
        let history: SlotHistory = wincode::deserialize(writes[0].1.data()).unwrap();
        assert_eq!(history.check(slot), solana_slot_history::Check::Found);

        // RecentBlockhashes prepends this slot's blockhash newest-first, padded.
        assert_eq!(writes[1].0, sysvar::recent_blockhashes::id());
        assert_eq!(writes[1].1.data().len(), RECENT_BLOCKHASHES_LEN);
        let entries = parse_recent_blockhashes(writes[1].1.data()).unwrap();
        assert_eq!(entries.front(), Some(&(blockhash, LAMPORTS_PER_SIGNATURE)));
    }

    /// Across a slot-time transition the PoH offset is integrated piecewise:
    /// with the real mainnet archive (350 ms effective at slot 440_640_000), a
    /// slot 1_000 slots into epoch 1020 drift-clamps low votes against a PoH
    /// estimate of 350 s — a constant-400 ms model would clamp at 400 s and
    /// produce a different Clock.
    #[test]
    fn timestamp_poh_offset_is_piecewise_across_a_slot_time_transition() {
        let owner = sysvar::id();
        let epoch_schedule = EpochSchedule::custom(432_000, 432_000, false);
        // First slot of epoch 1020 (350 ms effective from here).
        let transition = 440_640_000;
        let mut feature_set = agave_feature_set::FeatureSet::default();
        feature_set.activate(
            &agave_feature_set::reduce_slot_time_to_350ms::id(),
            440_208_000,
        );
        let archive = Arc::new(SlotParamsArchive::new(
            &feature_set,
            &epoch_schedule,
            LEGACY_SLOT_PARAMS,
        ));

        let seed_slot = transition + 1_000; // inside epoch 1020
        let epoch_start =
            epoch_schedule.get_first_slot_in_epoch(epoch_schedule.get_epoch(seed_slot));
        assert_eq!(epoch_start, transition);
        let clock = Clock {
            slot: seed_slot,
            epoch: epoch_schedule.get_epoch(seed_slot),
            epoch_start_timestamp: 1_700_000_000,
            leader_schedule_epoch: epoch_schedule.get_leader_schedule_epoch(seed_slot),
            unix_timestamp: 1_700_000_000,
        };
        let rent = Rent::default();
        let mut sysvars = SlotSysvars::new(
            clock,
            SlotHashes::new(&[(seed_slot, Hash::new_unique())]),
            SlotHistory::default(),
            AccountSharedData::new(
                rent.minimum_balance(RECENT_BLOCKHASHES_LEN),
                RECENT_BLOCKHASHES_LEN,
                &owner,
            ),
            epoch_schedule.clone(),
            archive,
        );

        // Votes far in the past force the fast-drift clamp, whose value
        // exposes the integrated regime. Bank slot = seed_slot + 1, so the
        // anchor range covers 1001 slots at 350 ms: poh = 350 s, band =
        // floor(350.35 * 25 / 100) = 87 s → estimate = 1_700_000_263. The
        // constant-400 ms model would give 400 - 100 = 1_700_000_300.
        let v0 = Pubkey::new_unique();
        let recent = HashMap::from([(v0, (seed_slot, 1_600_000_000i64))]);
        let stakes = HashMap::from([(v0, (100u64, ()))]);
        let writes = sysvars.advance(
            seed_slot + 1,
            seed_slot,
            Hash::new_unique(),
            &recent,
            &stakes,
            &rent,
            [None; 2],
        );
        let clock: Clock = bincode::deserialize(writes[1].1.data()).unwrap();
        assert_eq!(clock.unix_timestamp, 1_700_000_263);
    }

    #[test]
    fn recent_blockhashes_byte_layout_and_roundtrip() {
        // u64 count (LE) then each entry as Hash(32) ‖ lamports_per_signature(u64
        // LE) — agave's bincode `RecentBlockhashes(Vec<Entry>)` layout.
        let h0 = Hash::new_from_array([9u8; 32]);
        let h1 = Hash::new_from_array([3u8; 32]);
        let mut ring = VecDeque::new();
        ring.push_back((h0, LAMPORTS_PER_SIGNATURE));
        ring.push_back((h1, LAMPORTS_PER_SIGNATURE));

        let bytes = serialize_recent_blockhashes(&ring);
        assert_eq!(bytes.len(), 8 + 2 * 40);
        assert_eq!(&bytes[0..8], &2u64.to_le_bytes());
        assert_eq!(&bytes[8..40], &[9u8; 32]);
        assert_eq!(&bytes[40..48], &LAMPORTS_PER_SIGNATURE.to_le_bytes());
        assert_eq!(&bytes[48..80], &[3u8; 32]);
        assert!(parse_recent_blockhashes(&bytes).is_err());

        // The on-account form has the golden length and zero padding.
        let mut padded = bytes.clone();
        padded.resize(RECENT_BLOCKHASHES_LEN, 0);
        assert_eq!(parse_recent_blockhashes(&padded).unwrap(), ring);
    }
}
