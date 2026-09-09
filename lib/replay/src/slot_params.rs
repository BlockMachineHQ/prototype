//! Pinned Agave slot parameters and archive, with bm's Bank-free snapshot and
//! year-duration adapters. The retained tests exercise the imported algorithms.

use agave_feature_set::FeatureSet;
use solana_clock::Slot;
use solana_epoch_schedule::EpochSchedule;
pub use solana_runtime::slot_params::{
    DEFAULT_MAX_ENTRY_BYTES_PER_SLOT, LEGACY_HASHES_PER_TICK, LEGACY_SLOT_PARAMS, SlotParams,
    SlotParamsArchive, slot_time_feature_gates, slot_time_feature_ids,
};

/// Returns the wall-clock duration in years for `[start_slot, end_slot)`.
///
/// Port of Agave `Bank::slot_range_duration_in_years`, using the imported
/// archive because bm has no Bank. Preserve the piecewise floating-point order.
pub fn slot_range_duration_in_years(
    archive: &SlotParamsArchive,
    start_slot: Slot,
    end_slot: Slot,
) -> f64 {
    if start_slot >= end_slot {
        return 0.0;
    }

    let mut cursor = start_slot;
    let mut params = archive.baseline_params();
    let mut duration = 0.0;

    for (effective_slot, effective_params) in archive.param_transitions() {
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
    use agave_feature_set as feature_set;
    use solana_cost_model::cost_tracker::CostTrackerLimits;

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
        let [
            (_, params_350ms),
            (_, params_300ms),
            (_, params_250ms),
            (_, params_200ms),
        ] = slot_time_feature_gates();
        for (params, expected_account_limit, expected_block_limit) in [
            (LEGACY_SLOT_PARAMS, 40_000_000, 100_000_000),
            (params_350ms, 35_000_000, 87_500_000),
            (params_300ms, 30_000_000, 75_000_000),
            (params_250ms, 25_000_000, 62_500_000),
            (params_200ms, 20_000_000, 50_000_000),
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
            slot_time_feature_gates()[0].1,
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
            + 432_000.0 / slot_time_feature_gates()[0].1.slots_per_year();
        let actual = slot_range_duration_in_years(&archive, 440_208_000, 440_208_000 + 864_000);
        assert!(
            (actual - expected).abs() < 1e-15,
            "actual {actual} expected {expected}"
        );
        // Legacy-only range keeps the single-regime ratio.
        let legacy = 100.0 / LEGACY_SLOT_PARAMS.slots_per_year();
        let actual_legacy = slot_range_duration_in_years(&archive, 100, 200);
        assert!((actual_legacy - legacy).abs() < 1e-15);
        assert_eq!(slot_range_duration_in_years(&archive, 7, 7), 0.0);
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
        let params_350ms = slot_time_feature_gates()[0].1;
        let schedule = mainnet_schedule();
        let feature_set = mainnet_350ms_feature_set();
        let snapshot_slot = 440_640_000 + 12_345;

        let archive = archive_for_snapshot(
            &feature_set,
            &schedule,
            snapshot_slot,
            SlotParams::genesis_baseline(
                params_350ms.ns_per_slot(),
                params_350ms.slots_per_year(),
                params_350ms.hashes_per_tick(),
                params_350ms.partitioned_epoch_rewards_stake_account_stores_per_block(),
            ),
        );
        // Slot 0 stays legacy so pre-transition lookups remain correct.
        assert_eq!(archive.params_at_slot(0), LEGACY_SLOT_PARAMS);
        assert!(
            check_matches_slot_params(
                &archive,
                snapshot_slot,
                params_350ms.ns_per_slot(),
                params_350ms.slots_per_year(),
                params_350ms.hashes_per_tick(),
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
        assert_eq!(
            archive.params_at_slot(resume_slot),
            slot_time_feature_gates()[0].1
        );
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
