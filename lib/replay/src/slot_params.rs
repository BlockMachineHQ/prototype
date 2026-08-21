//! Historical slot-parameter archive, ported from agave 4.2.1
//! `runtime/src/slot_params.rs` (verified at the pinned fork revision
//! `3e516432e5`) plus `Bank::slot_range_duration_in_years`
//! (runtime/src/bank.rs:2850-2874) and the snapshot-restore baseline
//! selection of `Bank::snapshot_restore_slot_params_baseline`
//! (runtime/src/bank.rs:2775-2791).
//!
//! Slot-time reduction features (`reduce_slot_time_to_{350,300,250,200}ms`)
//! select explicit table values instead of deriving ratios at runtime, which
//! avoids rounding drift in consensus paths. A gate that activates in epoch E
//! is effective from the first slot of epoch E + 1, giving shred filters a
//! full epoch of advance notice. On mainnet-beta,
//! `reduce_slot_time_to_350ms` activated at slot `440208000` (first slot of
//! epoch 1019), so the 350 ms params govern from slot `440640000` (first slot
//! of epoch 1020).
//!
//! The archive is rebuilt from feature-gate accounts on startup instead of
//! being serialized into snapshots (agave `SlotParamsArchive` doc); the
//! source of truth remains the feature set.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

use agave_feature_set::{self as feature_set, FeatureSet};
use solana_clock::Slot;
use solana_cost_model::cost_tracker::CostTrackerLimits;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::Pubkey;

pub const DEFAULT_MAX_ENTRY_BYTES_PER_SLOT: u64 = 20 * 1024 * 1024; // 20 MiB

/// Runtime parameters tied to a slot-time regime.
///
/// Slot-time reduction features select explicit table values instead of
/// deriving ratios at runtime, which avoids rounding drift in consensus paths.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SlotParams {
    pub(crate) ns_per_slot: u128,
    pub(crate) slots_per_year: f64,
    pub(crate) hashes_per_tick: Option<u64>,
    pub(crate) cost_tracker_limits: CostTrackerLimits,
    pub(crate) max_data_shreds_per_slot: u32,
    pub(crate) max_code_shreds_per_slot: u32,
    pub(crate) max_entry_bytes_per_slot: u64,
    pub(crate) partitioned_epoch_rewards_stake_account_stores_per_block: u64,
    pub(crate) vat_to_burn_per_epoch: u64,
}

impl SlotParams {
    /// Builds the slot-0 params baseline from genesis-derived Bank fields.
    ///
    /// Genesis can customize timing values. Bank construction can also
    /// customize the partitioned-rewards write budget. Values without an
    /// explicit construction-time knob retain the legacy baseline.
    pub fn genesis_baseline(
        ns_per_slot: u128,
        slots_per_year: f64,
        hashes_per_tick: Option<u64>,
        partitioned_epoch_rewards_stake_account_stores_per_block: u64,
    ) -> Self {
        Self {
            ns_per_slot,
            slots_per_year,
            hashes_per_tick,
            partitioned_epoch_rewards_stake_account_stores_per_block,
            ..LEGACY_SLOT_PARAMS
        }
    }

    /// Nanoseconds per slot for these params.
    pub const fn ns_per_slot(&self) -> u128 {
        self.ns_per_slot
    }

    /// Slots per year for these params.
    pub const fn slots_per_year(&self) -> f64 {
        self.slots_per_year
    }

    /// PoH hashes per tick for these params.
    pub const fn hashes_per_tick(&self) -> Option<u64> {
        self.hashes_per_tick
    }

    /// Maximum data shred index capacity for these params.
    pub const fn max_data_shreds_per_slot(&self) -> u32 {
        self.max_data_shreds_per_slot
    }

    /// Maximum coding shred index capacity for these params.
    pub const fn max_code_shreds_per_slot(&self) -> u32 {
        self.max_code_shreds_per_slot
    }

    /// Maximum bytes that can be reserved for entries in one slot.
    pub const fn max_entry_bytes_per_slot(&self) -> u64 {
        self.max_entry_bytes_per_slot
    }

    /// Number of stake account reward stores allowed in one block.
    pub const fn partitioned_epoch_rewards_stake_account_stores_per_block(&self) -> u64 {
        self.partitioned_epoch_rewards_stake_account_stores_per_block
    }

    /// Validator Admission Ticket burn amount for one epoch.
    pub const fn vat_to_burn_per_epoch(&self) -> u64 {
        self.vat_to_burn_per_epoch
    }

    /// Returns the per-bank cost limits for these params.
    pub const fn cost_limits(self, raise_block_limits_to_100m: bool) -> CostTrackerLimits {
        let cost_tracker_limits = self.cost_tracker_limits;
        let (account_cost, block_cost) = if raise_block_limits_to_100m {
            (
                cost_tracker_limits
                    .account_cost
                    .saturating_mul(100)
                    .saturating_div(60),
                cost_tracker_limits
                    .block_cost
                    .saturating_mul(100)
                    .saturating_div(60),
            )
        } else {
            (
                cost_tracker_limits.account_cost,
                cost_tracker_limits.block_cost,
            )
        };

        CostTrackerLimits::new(
            account_cost,
            block_cost,
            cost_tracker_limits.allocated_data_size,
        )
    }
}

pub const LEGACY_HASHES_PER_TICK: u64 = 62_500;
pub(crate) const LEGACY_SLOT_PARAMS: SlotParams = SlotParams {
    ns_per_slot: 400_000_000,
    slots_per_year: 78_892_314.984,
    hashes_per_tick: Some(LEGACY_HASHES_PER_TICK),
    cost_tracker_limits: CostTrackerLimits::new(24_000_000, 60_000_000, 100_000_000),
    max_data_shreds_per_slot: 32_768,
    max_code_shreds_per_slot: 32_768,
    max_entry_bytes_per_slot: 20 * 1024 * 1024,
    partitioned_epoch_rewards_stake_account_stores_per_block: 4096,
    vat_to_burn_per_epoch: 1_600_000_000,
};

pub(crate) const SLOT_PARAMS_350MS: SlotParams = SlotParams {
    ns_per_slot: 350_000_000,
    slots_per_year: 90_162_645.696,
    hashes_per_tick: Some(54_687),
    cost_tracker_limits: CostTrackerLimits::new(21_000_000, 52_500_000, 87_500_000),
    max_data_shreds_per_slot: 28_672,
    max_code_shreds_per_slot: 28_672,
    max_entry_bytes_per_slot: 18_350_080,
    partitioned_epoch_rewards_stake_account_stores_per_block: 3_584,
    vat_to_burn_per_epoch: 1_400_000_000,
};

pub(crate) const SLOT_PARAMS_300MS: SlotParams = SlotParams {
    ns_per_slot: 300_000_000,
    slots_per_year: 105_189_753.312,
    hashes_per_tick: Some(46_875),
    cost_tracker_limits: CostTrackerLimits::new(18_000_000, 45_000_000, 75_000_000),
    max_data_shreds_per_slot: 24_576,
    max_code_shreds_per_slot: 24_576,
    max_entry_bytes_per_slot: 15_728_640,
    partitioned_epoch_rewards_stake_account_stores_per_block: 3_072,
    vat_to_burn_per_epoch: 1_200_000_000,
};

pub(crate) const SLOT_PARAMS_250MS: SlotParams = SlotParams {
    ns_per_slot: 250_000_000,
    slots_per_year: 126_227_703.974,
    hashes_per_tick: Some(39_062),
    cost_tracker_limits: CostTrackerLimits::new(15_000_000, 37_500_000, 62_500_000),
    max_data_shreds_per_slot: 20_480,
    max_code_shreds_per_slot: 20_480,
    max_entry_bytes_per_slot: 13_107_200,
    partitioned_epoch_rewards_stake_account_stores_per_block: 2_560,
    vat_to_burn_per_epoch: 1_000_000_000,
};

pub(crate) const SLOT_PARAMS_200MS: SlotParams = SlotParams {
    ns_per_slot: 200_000_000,
    slots_per_year: 157_784_629.968,
    hashes_per_tick: Some(31_250),
    cost_tracker_limits: CostTrackerLimits::new(12_000_000, 30_000_000, 50_000_000),
    max_data_shreds_per_slot: 16_384,
    max_code_shreds_per_slot: 16_384,
    max_entry_bytes_per_slot: 10_485_760,
    partitioned_epoch_rewards_stake_account_stores_per_block: 2_048,
    vat_to_burn_per_epoch: 800_000_000,
};

/// Slot-time reduction gates in the intended activation order.
const SLOT_TIME_REDUCTION_PARAMS: [(Pubkey, SlotParams); 4] = [
    (
        feature_set::reduce_slot_time_to_350ms::ID,
        SLOT_PARAMS_350MS,
    ),
    (
        feature_set::reduce_slot_time_to_300ms::ID,
        SLOT_PARAMS_300MS,
    ),
    (
        feature_set::reduce_slot_time_to_250ms::ID,
        SLOT_PARAMS_250MS,
    ),
    (
        feature_set::reduce_slot_time_to_200ms::ID,
        SLOT_PARAMS_200MS,
    ),
];

/// Returns slot-time feature gates mapped to runtime slot parameters.
pub fn slot_time_feature_gates() -> [(Pubkey, SlotParams); 4] {
    SLOT_TIME_REDUCTION_PARAMS
}

/// Returns all slot-time reduction feature IDs in activation order.
pub fn slot_time_feature_ids() -> [Pubkey; 4] {
    SLOT_TIME_REDUCTION_PARAMS.map(|(feature_id, _)| feature_id)
}

/// Bank-local archive of slot-parameter transitions.
///
/// This is rebuilt from feature accounts on startup instead of being serialized
/// into snapshots. The source of truth remains the feature set; this cache only
/// avoids repeatedly scanning, collecting, and sorting slot-time gates once they
/// are added.
#[derive(Clone, Debug)]
pub struct SlotParamsArchive {
    /// Sorted `(effective_slot, params)` transitions, including baseline at slot 0.
    ///
    /// This is used when a bank, usually the root bank, must answer "which
    /// parameters apply to some other slot?" Examples include shred filtering
    /// for incoming shreds and inflation calculations that span historical slot
    /// ranges. The transitions are normalized so slot duration never increases
    /// as slots advance, even if slot-time features activate out of order.
    param_transitions: BTreeMap<Slot, SlotParams>,
}

impl SlotParamsArchive {
    /// Rebuilds slot-parameter transitions from the active feature set.
    pub fn new(
        feature_set: &FeatureSet,
        epoch_schedule: &EpochSchedule,
        baseline_params: SlotParams,
    ) -> Self {
        let mut param_transitions = BTreeMap::from([(0, baseline_params)]);
        let mut earliest_same_or_shorter_slot = Slot::MAX;

        // The feature table is ordered longest-to-shortest. Walk it in reverse
        // so once a same-or-shorter target is effective at slot S, any longer
        // target effective at S or later is known to be redundant.
        for (feature_id, params) in slot_time_feature_gates().into_iter().rev() {
            if params.ns_per_slot > baseline_params.ns_per_slot {
                continue;
            }
            let Some(activation_slot) = feature_set.activated_slot(&feature_id) else {
                continue;
            };
            let effective_slot = Self::feature_effective_slot(epoch_schedule, activation_slot);
            if effective_slot < earliest_same_or_shorter_slot {
                param_transitions.insert(effective_slot, params);
                earliest_same_or_shorter_slot = effective_slot;
            }
        }

        Self { param_transitions }
    }

    /// Returns the baseline params supplied at genesis or snapshot restore.
    pub fn baseline_params(&self) -> SlotParams {
        self.param_transitions
            .first_key_value()
            .map(|(_, params)| *params)
            .unwrap_or(LEGACY_SLOT_PARAMS)
    }

    /// Returns the slot params effective at `slot`.
    pub fn params_at_slot(&self, slot: Slot) -> SlotParams {
        self.param_transitions
            .range(..=slot)
            .next_back()
            .map(|(_, params)| *params)
            .unwrap_or(LEGACY_SLOT_PARAMS)
    }

    /// Returns sorted slot-parameter transitions.
    pub fn param_transitions(&self) -> impl Iterator<Item = (Slot, SlotParams)> + '_ {
        self.param_transitions
            .iter()
            .map(|(slot, params)| (*slot, *params))
    }

    /// Returns the exact wall-clock duration in nanoseconds for
    /// `start_slot..=end_slot`.
    pub fn slot_range_duration_nanos(&self, start_slot: Slot, end_slot: Slot) -> u128 {
        if start_slot > end_slot {
            return 0;
        }

        let mut cursor = start_slot;
        let mut params = self.params_at_slot(start_slot);
        let mut duration = 0u128;

        for (&effective_slot, &effective_params) in self
            .param_transitions
            .range((Excluded(start_slot), Included(end_slot)))
        {
            duration = duration.saturating_add(
                u128::from(effective_slot.saturating_sub(cursor))
                    .saturating_mul(params.ns_per_slot()),
            );
            cursor = effective_slot;
            params = effective_params;
        }

        let remaining_slots = u128::from(end_slot.saturating_sub(cursor)) + 1;
        duration.saturating_add(remaining_slots.saturating_mul(params.ns_per_slot()))
    }

    /// Returns the wall-clock duration in years for `[start_slot, end_slot)`.
    ///
    /// Verbatim port of agave `Bank::slot_range_duration_in_years`
    /// (runtime/src/bank.rs:2850-2874), moved onto the archive because bm has
    /// no Bank. Piecewise across param transitions, unlike a single
    /// `num_slots / slots_per_year` ratio.
    pub fn slot_range_duration_in_years(&self, start_slot: Slot, end_slot: Slot) -> f64 {
        if start_slot >= end_slot {
            return 0.0;
        }

        let mut cursor = start_slot;
        let mut params = self.baseline_params();
        let mut duration = 0.0;

        for (effective_slot, effective_params) in self.param_transitions() {
            if effective_slot <= start_slot {
                params = effective_params;
                continue;
            }
            if effective_slot >= end_slot {
                break;
            }

            duration += (effective_slot - cursor) as f64 / params.slots_per_year();
            cursor = effective_slot;
            params = effective_params;
        }

        duration + (end_slot - cursor) as f64 / params.slots_per_year()
    }

    /// Returns the first slot where a slot-time feature may affect bank state.
    ///
    /// A gate that activates in epoch E is effective starting at the first slot
    /// of epoch E + 1, giving shred filters a full epoch of advance notice
    /// before enforcing lower shred limits.
    pub fn feature_effective_slot(epoch_schedule: &EpochSchedule, activation_slot: Slot) -> Slot {
        let activation_epoch = epoch_schedule.get_epoch(activation_slot);
        epoch_schedule.get_first_slot_in_epoch(activation_epoch.saturating_add(1))
    }

    /// Returns true if any slot-time reduction has taken effect by this bank.
    ///
    /// Feature activation happens in one epoch, but slot params become effective
    /// at the start of the following epoch.
    pub fn any_slot_time_reduction_effective(
        epoch_schedule: &EpochSchedule,
        slot: Slot,
        feature_set: &FeatureSet,
        ns_per_slot: u128,
    ) -> bool {
        slot_time_feature_gates()
            .into_iter()
            .filter(|(_, params)| params.ns_per_slot() <= ns_per_slot)
            .filter_map(|(feature_id, _)| feature_set.activated_slot(&feature_id))
            .any(|activation_slot| {
                Self::feature_effective_slot(epoch_schedule, activation_slot) <= slot
            })
    }
}

/// Build the archive for a snapshot-restored replay start, mirroring agave
/// `Bank::snapshot_restore_slot_params_baseline` (runtime/src/bank.rs:2775-2791).
///
/// Before any slot-time reduction is effective, the baseline matches the
/// restored bank fields (bm: the manifest timing seed), because historical
/// non-slot-time feature gates may have already changed some values away from
/// genesis. Once a slot-time reduction is effective, the genesis baseline
/// (mainnet = `LEGACY_SLOT_PARAMS`) applies instead so historical lookups for
/// pre-reduction slots remain correct.
pub fn archive_for_snapshot(
    feature_set: &FeatureSet,
    epoch_schedule: &EpochSchedule,
    snapshot_slot: Slot,
    restored: SlotParams,
) -> SlotParamsArchive {
    let baseline = if SlotParamsArchive::any_slot_time_reduction_effective(
        epoch_schedule,
        snapshot_slot,
        feature_set,
        restored.ns_per_slot(),
    ) {
        // bm has no GenesisConfig; mainnet-beta genesis equals the legacy
        // table exactly (400 ms / 78_892_314.984 slots-per-year / 62_500
        // hashes-per-tick). A restored seed disagreeing with the effective
        // table is caught by `check_matches_slot_params` at construction.
        LEGACY_SLOT_PARAMS
    } else {
        restored
    };
    SlotParamsArchive::new(feature_set, epoch_schedule, baseline)
}

/// Verify snapshot-restored timing fields are consistent with the effective
/// slot params, mirroring agave `Bank::assert_bank_matches_slot_params`
/// (runtime/src/bank.rs:4860-4890). bm checks the three timing fields the
/// manifest carries; agave's rent-collector and entry-bytes-budget fields have
/// no bm counterpart (bm collects no rent and replays finalized blocks).
pub fn check_matches_slot_params(
    archive: &SlotParamsArchive,
    slot: Slot,
    ns_per_slot: u128,
    slots_per_year: f64,
    hashes_per_tick: Option<u64>,
) -> Result<(), String> {
    let params = archive.params_at_slot(slot);
    if params.ns_per_slot() != ns_per_slot {
        return Err(format!(
            "snapshot slot-time ns_per_slot mismatch: seed {ns_per_slot} vs effective {} at \
             slot {slot}",
            params.ns_per_slot()
        ));
    }
    if params.slots_per_year().to_bits() != slots_per_year.to_bits() {
        return Err(format!(
            "snapshot slot-time slots_per_year mismatch: seed {slots_per_year} vs effective {} \
             at slot {slot}",
            params.slots_per_year()
        ));
    }
    // agave skips the hashes_per_tick check when the restored field is `None`
    // (and under Alpenglow, which bm refuses at construction before this runs).
    if let (Some(seed_hashes), Some(params_hashes)) = (hashes_per_tick, params.hashes_per_tick())
        && seed_hashes != params_hashes
    {
        return Err(format!(
            "snapshot slot-time hashes_per_tick mismatch: seed {seed_hashes} vs effective \
             {params_hashes} at slot {slot}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// mainnet-shaped schedule: 432_000 slots per epoch, no warmup.
    fn mainnet_schedule() -> EpochSchedule {
        EpochSchedule::custom(432_000, 432_000, false)
    }

    /// The real mainnet activation: gate active with `activated_at` at slot
    /// `440208000` (first slot of epoch 1019).
    fn mainnet_350ms_feature_set() -> FeatureSet {
        let mut feature_set = FeatureSet::default();
        feature_set.activate(&feature_set::reduce_slot_time_to_350ms::ID, 440_208_000);
        feature_set
    }

    #[test]
    fn test_cost_limits_scaling_matches_simd_0525() {
        for (params, expected_account_limit, expected_block_limit) in [
            (LEGACY_SLOT_PARAMS, 40_000_000, 100_000_000),
            (SLOT_PARAMS_350MS, 35_000_000, 87_500_000),
            (SLOT_PARAMS_300MS, 30_000_000, 75_000_000),
            (SLOT_PARAMS_250MS, 25_000_000, 62_500_000),
            (SLOT_PARAMS_200MS, 20_000_000, 50_000_000),
        ] {
            let data_size_limit = params.cost_limits(false).allocated_data_size;
            assert_eq!(
                params.cost_limits(true),
                CostTrackerLimits::new(
                    expected_account_limit,
                    expected_block_limit,
                    data_size_limit
                )
            );
        }
    }

    /// The gate activating at the first slot of epoch 1019 (`440208000`) is
    /// effective from the first slot of epoch 1020 (`440640000`), so the whole
    /// of epoch 1019 — including the retained D1 snapshot slot `440252343` —
    /// still runs legacy params.
    #[test]
    fn mainnet_350ms_is_effective_at_epoch_1020_start() {
        let schedule = mainnet_schedule();
        assert_eq!(
            SlotParamsArchive::feature_effective_slot(&schedule, 440_208_000),
            440_640_000
        );

        let archive =
            SlotParamsArchive::new(&mainnet_350ms_feature_set(), &schedule, LEGACY_SLOT_PARAMS);
        assert_eq!(archive.param_transitions().count(), 2);
        assert_eq!(
            archive.params_at_slot(440_639_999),
            LEGACY_SLOT_PARAMS,
            "epoch 1019 remains legacy"
        );
        assert_eq!(
            archive.params_at_slot(440_640_000),
            SLOT_PARAMS_350MS,
            "epoch 1020 starts the 350ms regime"
        );
    }

    #[test]
    fn slot_range_duration_nanos_is_piecewise_across_the_transition() {
        let archive = SlotParamsArchive::new(
            &mainnet_350ms_feature_set(),
            &mainnet_schedule(),
            LEGACY_SLOT_PARAMS,
        );
        // 432_000 legacy slots + 432_000 reduced slots.
        let expected = 432_000 * 400_000_000u128 + 432_000 * 350_000_000u128;
        assert_eq!(
            archive.slot_range_duration_nanos(440_208_000, 440_640_000 + 432_000 - 1),
            expected
        );
        // Inverted and empty ranges are zero.
        assert_eq!(archive.slot_range_duration_nanos(10, 9), 0);
        assert_eq!(archive.slot_range_duration_nanos(5, 5), 400_000_000);
    }

    #[test]
    fn slot_range_duration_in_years_is_piecewise_across_the_transition() {
        let archive = SlotParamsArchive::new(
            &mainnet_350ms_feature_set(),
            &mainnet_schedule(),
            LEGACY_SLOT_PARAMS,
        );
        let expected = 432_000.0 / LEGACY_SLOT_PARAMS.slots_per_year()
            + 432_000.0 / SLOT_PARAMS_350MS.slots_per_year();
        let actual = archive.slot_range_duration_in_years(440_208_000, 440_208_000 + 864_000);
        assert!(
            (actual - expected).abs() < 1e-15,
            "actual {actual} expected {expected}"
        );
        // Legacy-only range keeps the single-regime ratio.
        let legacy = 100.0 / LEGACY_SLOT_PARAMS.slots_per_year();
        let actual_legacy = archive.slot_range_duration_in_years(100, 200);
        assert!((actual_legacy - legacy).abs() < 1e-15);
        assert_eq!(archive.slot_range_duration_in_years(7, 7), 0.0);
    }

    /// Out-of-order activation (300ms effective before 350ms): the later,
    /// LONGER 350ms transition is redundant and dropped, so slot duration
    /// never increases as slots advance (upstream rev-walk normalization).
    #[test]
    fn out_of_order_activation_normalizes_to_shortest_effective() {
        let schedule = mainnet_schedule();
        let mut feature_set = FeatureSet::default();
        feature_set.activate(&feature_set::reduce_slot_time_to_350ms::ID, 100);
        feature_set.activate(&feature_set::reduce_slot_time_to_300ms::ID, 50);
        let archive = SlotParamsArchive::new(&feature_set, &schedule, LEGACY_SLOT_PARAMS);
        assert_eq!(
            archive
                .param_transitions()
                .map(|(slot, params)| (slot, params.ns_per_slot()))
                .collect::<Vec<_>>(),
            vec![
                (0, 400_000_000),
                (
                    SlotParamsArchive::feature_effective_slot(&schedule, 50),
                    300_000_000
                )
            ]
        );
    }

    /// A snapshot inside epoch 1019 (reduction activated but NOT yet
    /// effective) uses the restored manifest timing as the baseline, and the
    /// seed values must match the effective (legacy) params at that slot.
    #[test]
    fn snapshot_before_effective_uses_restored_baseline() {
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        let snapshot_slot = 440_252_343;

        let archive = archive_for_snapshot(
            &feature_set,
            &schedule,
            snapshot_slot,
            SlotParams::genesis_baseline(
                LEGACY_SLOT_PARAMS.ns_per_slot(),
                LEGACY_SLOT_PARAMS.slots_per_year(),
                LEGACY_SLOT_PARAMS.hashes_per_tick(),
                LEGACY_SLOT_PARAMS.partitioned_epoch_rewards_stake_account_stores_per_block(),
            ),
        );
        assert_eq!(archive.baseline_params(), LEGACY_SLOT_PARAMS);
        assert!(
            check_matches_slot_params(
                &archive,
                snapshot_slot,
                LEGACY_SLOT_PARAMS.ns_per_slot(),
                LEGACY_SLOT_PARAMS.slots_per_year(),
                LEGACY_SLOT_PARAMS.hashes_per_tick(),
            )
            .is_ok()
        );
    }

    /// A snapshot after epoch 1020 starts (reduction effective) uses the
    /// genesis/legacy slot-0 baseline; the restored seed then carries the
    /// REDUCED values, which must equal the effective table at that slot.
    #[test]
    fn snapshot_after_effective_uses_legacy_baseline_and_reduced_seed() {
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        let snapshot_slot = 440_640_000 + 12_345;

        let archive = archive_for_snapshot(
            &feature_set,
            &schedule,
            snapshot_slot,
            SlotParams::genesis_baseline(
                SLOT_PARAMS_350MS.ns_per_slot(),
                SLOT_PARAMS_350MS.slots_per_year(),
                SLOT_PARAMS_350MS.hashes_per_tick(),
                SLOT_PARAMS_350MS.partitioned_epoch_rewards_stake_account_stores_per_block(),
            ),
        );
        // Slot 0 stays legacy so pre-transition lookups remain correct.
        assert_eq!(archive.params_at_slot(0), LEGACY_SLOT_PARAMS);
        assert!(
            check_matches_slot_params(
                &archive,
                snapshot_slot,
                SLOT_PARAMS_350MS.ns_per_slot(),
                SLOT_PARAMS_350MS.slots_per_year(),
                SLOT_PARAMS_350MS.hashes_per_tick(),
            )
            .is_ok()
        );
    }

    /// Schema-v10 checkpoints retain the original manifest rather than current
    /// derived bank timing. Resume therefore rebuilds current timing from the
    /// durable feature accounts and must not treat the stale manifest fields as
    /// the checkpoint bank's fields.
    #[test]
    fn resume_after_effective_derives_reduced_timing_from_archive() {
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        let resume_slot = 440_640_000 + 12_345;
        let archive =
            archive_for_snapshot(&feature_set, &schedule, resume_slot, LEGACY_SLOT_PARAMS);

        assert_eq!(archive.params_at_slot(0), LEGACY_SLOT_PARAMS);
        assert_eq!(archive.params_at_slot(resume_slot), SLOT_PARAMS_350MS);
    }

    /// An inconsistent seed (legacy timing restored at a slot where the
    /// reduction is effective) fails closed.
    #[test]
    fn inconsistent_seed_fails_closed() {
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        let snapshot_slot = 440_640_000 + 1;
        let archive = archive_for_snapshot(
            &feature_set,
            &schedule,
            snapshot_slot,
            SlotParams::genesis_baseline(
                LEGACY_SLOT_PARAMS.ns_per_slot(),
                LEGACY_SLOT_PARAMS.slots_per_year(),
                LEGACY_SLOT_PARAMS.hashes_per_tick(),
                LEGACY_SLOT_PARAMS.partitioned_epoch_rewards_stake_account_stores_per_block(),
            ),
        );
        let err = check_matches_slot_params(
            &archive,
            snapshot_slot,
            LEGACY_SLOT_PARAMS.ns_per_slot(),
            LEGACY_SLOT_PARAMS.slots_per_year(),
            LEGACY_SLOT_PARAMS.hashes_per_tick(),
        )
        .expect_err("inconsistent seed must fail");
        assert!(err.contains("ns_per_slot mismatch"), "{err}");
    }

    /// `any_slot_time_reduction_effective` is false during the activation
    /// epoch (1019) and true from the effective epoch (1020) — exactly the
    /// upstream activation-vs-effectiveness split.
    #[test]
    fn effectiveness_lags_activation_by_one_epoch() {
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        assert!(!SlotParamsArchive::any_slot_time_reduction_effective(
            &schedule,
            440_252_343,
            &feature_set,
            LEGACY_SLOT_PARAMS.ns_per_slot()
        ));
        assert!(SlotParamsArchive::any_slot_time_reduction_effective(
            &schedule,
            440_640_000,
            &feature_set,
            LEGACY_SLOT_PARAMS.ns_per_slot()
        ));
    }
}
