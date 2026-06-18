//! Per-slot sysvar synthesis.
//!
//! A faithful bank refreshes Clock, SlotHashes, RecentBlockhashes, etc. at
//! every slot boundary (agave `Bank::prepare_for_block_execution` →
//! `update_clock` / `update_slot_hashes` / …). Our replay driver historically
//! filled the SVM sysvar cache ONCE at startup, so every slot executed against
//! a frozen `Clock.slot` and stale `SlotHashes` — the root cause of replay
//! divergence from mainnet.
//!
//! We do not compute bank hashes, so we reproduce only the subset that (a)
//! transaction execution actually reads and (b) is derivable without a bank
//! hash:
//!
//! - **Clock** — `slot` / `epoch` / `leader_schedule_epoch` are exact
//!   (deterministic from the slot + `EpochSchedule`). `unix_timestamp` is a
//!   deterministic slot-count estimate, NOT the stake-weighted vote-timestamp
//!   estimate a real bank derives (that needs vote-tx processing); it advances
//!   monotonically so time-gated programs see a moving clock. The exact
//!   timestamp is the remaining timestamp-fidelity gap.
//! - **SlotHashes** — correct slot numbers, seeded from the snapshot account
//!   and extended with each replayed parent. The stored hash VALUES are
//!   placeholders (the parent slot's blockhash) because we lack real bank
//!   hashes — this is safe: execution reads only the slot positions (ALT
//!   deactivation-cooldown via `SlotHashes::position`, durable nonces), never
//!   the hash bytes.
//!
//! Deliberately omitted here: RecentBlockhashes (deprecated; our check-results
//! pass no nonce so age validation is bypassed, and ~no program reads it) and
//! real bank hashes (a separate redesign that would also unlock bank-hash
//! verification of replayed state).

use solana_account::AccountSharedData;
use solana_clock::{Clock, DEFAULT_MS_PER_SLOT, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_sdk_ids::sysvar;
use solana_slot_hashes::SlotHashes;

pub struct SlotSysvars {
    epoch_schedule: EpochSchedule,
    clock: Clock,
    /// Snapshot Clock account, kept as a template so each rewrite inherits the
    /// real owner / rent-exempt lamports (agave's
    /// `inherit_specially_retained_account_fields`).
    clock_account: AccountSharedData,
    slot_hashes: SlotHashes,
    slot_hashes_account: AccountSharedData,
    /// The snapshot slot + its timestamp, the fixed point the per-slot
    /// `unix_timestamp` estimate counts forward from.
    seed_slot: Slot,
    seed_unix_timestamp: i64,
}

impl SlotSysvars {
    pub fn new(
        clock: Clock,
        clock_account: AccountSharedData,
        slot_hashes: SlotHashes,
        slot_hashes_account: AccountSharedData,
        epoch_schedule: EpochSchedule,
    ) -> Self {
        let seed_slot = clock.slot;
        let seed_unix_timestamp = clock.unix_timestamp;
        Self {
            epoch_schedule,
            clock,
            clock_account,
            slot_hashes,
            slot_hashes_account,
            seed_slot,
            seed_unix_timestamp,
        }
    }

    /// Advance the running sysvars to `slot` (whose parent is `parent_slot`) and
    /// return the sysvar accounts to stage, so the SVM sysvar cache can be
    /// refilled from them. `parent_hash` is the parent slot's blockhash, used
    /// only as the SlotHashes placeholder; `None` for the first replayed slot,
    /// whose parent is already the newest entry in the seeded ring.
    pub fn advance(
        &mut self,
        slot: Slot,
        parent_slot: Slot,
        parent_hash: Option<Hash>,
    ) -> Vec<(Pubkey, AccountSharedData)> {
        // `SlotHashes::add` dedups by slot and keeps the newest 512 sorted, so a
        // re-add of an already-present parent is a no-op overwrite.
        if let Some(hash) = parent_hash {
            self.slot_hashes.add(parent_slot, hash);
        }

        let epoch = self.epoch_schedule.get_epoch(slot);
        let elapsed = slot.saturating_sub(self.seed_slot);
        let estimate = self
            .seed_unix_timestamp
            .saturating_add((elapsed.saturating_mul(DEFAULT_MS_PER_SLOT) / 1000) as i64);
        // Non-decreasing, like a real bank's timestamp.
        let unix_timestamp = estimate.max(self.clock.unix_timestamp);
        if epoch != self.clock.epoch {
            self.clock.epoch_start_timestamp = unix_timestamp;
        }
        self.clock.slot = slot;
        self.clock.epoch = epoch;
        self.clock.leader_schedule_epoch = self.epoch_schedule.get_leader_schedule_epoch(slot);
        self.clock.unix_timestamp = unix_timestamp;

        let mut clock_account = self.clock_account.clone();
        clock_account
            .set_data_from_slice(&bincode::serialize(&self.clock).expect("serialize clock sysvar"));
        let mut slot_hashes_account = self.slot_hashes_account.clone();
        slot_hashes_account.set_data_from_slice(
            &bincode::serialize(&self.slot_hashes).expect("serialize slot_hashes sysvar"),
        );

        vec![
            (sysvar::clock::id(), clock_account),
            (sysvar::slot_hashes::id(), slot_hashes_account),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::ReadableAccount;

    fn seed() -> (SlotSysvars, EpochSchedule, Slot) {
        let owner = solana_sdk_ids::sysvar::id();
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
        let sysvars = SlotSysvars::new(
            clock,
            AccountSharedData::new(1_000_000, 0, &owner),
            slot_hashes,
            AccountSharedData::new(1_000_000, 0, &owner),
            epoch_schedule.clone(),
        );
        (sysvars, epoch_schedule, seed_slot)
    }

    #[test]
    fn advance_writes_exact_clock_that_round_trips() {
        let (mut sysvars, epoch_schedule, seed_slot) = seed();
        let slot = seed_slot + 100;
        let writes = sysvars.advance(slot, slot - 1, Some(Hash::new_unique()));

        assert_eq!(writes[0].0, sysvar::clock::id());
        let clock: Clock = bincode::deserialize(writes[0].1.data()).unwrap();
        assert_eq!(clock.slot, slot);
        assert_eq!(clock.epoch, epoch_schedule.get_epoch(slot));
        assert_eq!(
            clock.leader_schedule_epoch,
            epoch_schedule.get_leader_schedule_epoch(slot)
        );
        // 100 slots * 400ms = 40s past the seed timestamp.
        assert_eq!(clock.unix_timestamp, 1_700_000_000 + 40);
    }

    #[test]
    fn advance_appends_parent_to_slot_hashes_keeping_seed() {
        let (mut sysvars, _, seed_slot) = seed();
        let parent_slot = seed_slot + 1;
        let parent_hash = Hash::new_unique();
        let writes = sysvars.advance(seed_slot + 2, parent_slot, Some(parent_hash));

        assert_eq!(writes[1].0, sysvar::slot_hashes::id());
        let slot_hashes: SlotHashes = bincode::deserialize(writes[1].1.data()).unwrap();
        // Newest entry is the appended parent; the seeded slot is still present.
        assert_eq!(slot_hashes.slot_hashes()[0], (parent_slot, parent_hash));
        assert!(slot_hashes.position(&seed_slot).is_some());
    }

    #[test]
    fn first_slot_without_parent_hash_leaves_ring_seeded() {
        let (mut sysvars, _, seed_slot) = seed();
        // First replayed slot: parent (== seed slot) already newest in the ring.
        let writes = sysvars.advance(seed_slot + 1, seed_slot, None);
        let slot_hashes: SlotHashes = bincode::deserialize(writes[1].1.data()).unwrap();
        assert_eq!(slot_hashes.slot_hashes().len(), 1);
        assert_eq!(slot_hashes.slot_hashes()[0].0, seed_slot);
    }
}
