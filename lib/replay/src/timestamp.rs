//! Pinned Agave stake-weighted timestamp estimate for the Clock sysvar.
//! Source: `calculate_stake_weighted_timestamp` in runtime/src/stake_weighted_timestamp.rs
//! at the Cargo.toml pin. The retained tests exercise the imported implementation.

pub use solana_runtime::stake_weighted_timestamp::{
    MAX_ALLOWABLE_DRIFT_PERCENTAGE_FAST, MAX_ALLOWABLE_DRIFT_PERCENTAGE_SLOW_V2, MaxAllowableDrift,
    calculate_stake_weighted_timestamp,
};

#[cfg(test)]
mod tests {
    // agave runtime/src/stake_weighted_timestamp.rs tests, ported (T = () since
    // the account payload is unused by the function — only the stake matters).
    use super::*;
    use solana_clock::{Slot, UnixTimestamp};
    use solana_pubkey::Pubkey;
    use std::{collections::HashMap, time::Duration};

    const LAMPORTS_PER_SOL: u64 = 1_000_000_000;

    fn stakes(entries: &[(Pubkey, u64)]) -> HashMap<Pubkey, (u64, ())> {
        entries.iter().map(|(pk, s)| (*pk, (*s, ()))).collect()
    }

    fn constant_elapsed_slot_duration(slot_duration: Duration) -> impl Fn(Slot, Slot) -> Duration {
        move |from_slot, to_slot| {
            slot_duration.saturating_mul(to_slot.saturating_sub(from_slot) as u32)
        }
    }

    #[test]
    fn test_calculate_stake_weighted_timestamp_uses_median() {
        let recent_timestamp: UnixTimestamp = 1_578_909_061;
        let slot = 5;
        let slot_duration = Duration::from_millis(400);
        let pubkey0 = Pubkey::new_unique();
        let pubkey1 = Pubkey::new_unique();
        let pubkey2 = Pubkey::new_unique();
        let pubkey3 = Pubkey::new_unique();
        let pubkey4 = Pubkey::new_unique();
        let max_allowable_drift = MaxAllowableDrift { fast: 25, slow: 25 };

        let stakes_map = stakes(&[
            (pubkey0, LAMPORTS_PER_SOL),
            (pubkey1, LAMPORTS_PER_SOL),
            (pubkey2, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey3, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey4, 1_000_000 * LAMPORTS_PER_SOL),
        ]);
        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> = [
            (pubkey0, (5, 0)),
            (pubkey1, (5, recent_timestamp)),
            (pubkey2, (5, recent_timestamp)),
            (pubkey3, (5, recent_timestamp)),
            (pubkey4, (5, recent_timestamp)),
        ]
        .into_iter()
        .collect();
        let bounded = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            constant_elapsed_slot_duration(slot_duration),
            None,
            max_allowable_drift,
        )
        .unwrap();
        assert_eq!(bounded, recent_timestamp);

        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> = [
            (pubkey0, (5, recent_timestamp)),
            (pubkey1, (5, i64::MAX)),
            (pubkey2, (5, recent_timestamp)),
            (pubkey3, (5, recent_timestamp)),
            (pubkey4, (5, recent_timestamp)),
        ]
        .into_iter()
        .collect();
        let bounded = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            constant_elapsed_slot_duration(slot_duration),
            None,
            max_allowable_drift,
        )
        .unwrap();
        assert_eq!(bounded, recent_timestamp);
    }

    #[test]
    fn test_calculate_stake_weighted_timestamp_poh() {
        let epoch_start_timestamp: UnixTimestamp = 1_578_909_061;
        let slot: Slot = 20;
        let slot_duration = Duration::from_millis(400);
        let poh_offset = slot_duration.saturating_mul(slot as u32).as_secs();
        let max_allowable_drift_percentage = 25;
        let max_allowable_drift = MaxAllowableDrift {
            fast: max_allowable_drift_percentage,
            slow: max_allowable_drift_percentage,
        };
        let acceptable_delta = (max_allowable_drift_percentage * poh_offset as u32 / 100) as i64;
        let poh_estimate = epoch_start_timestamp + poh_offset as i64;
        let pubkey0 = Pubkey::new_unique();
        let pubkey1 = Pubkey::new_unique();
        let pubkey2 = Pubkey::new_unique();
        let stakes_map = stakes(&[
            (pubkey0, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey1, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey2, 1_000_000 * LAMPORTS_PER_SOL),
        ]);

        // stake-weighted median too high → bounded to poh + acceptable_delta
        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> = [
            (pubkey0, (slot, poh_estimate + acceptable_delta + 1)),
            (pubkey1, (slot, poh_estimate + acceptable_delta + 1)),
            (pubkey2, (slot, poh_estimate + acceptable_delta + 1)),
        ]
        .into_iter()
        .collect();
        let bounded = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            constant_elapsed_slot_duration(slot_duration),
            Some((0, epoch_start_timestamp)),
            max_allowable_drift,
        )
        .unwrap();
        assert_eq!(bounded, poh_estimate + acceptable_delta);

        // stake-weighted median too low → bounded to poh - acceptable_delta
        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> = [
            (pubkey0, (slot, poh_estimate - acceptable_delta - 1)),
            (pubkey1, (slot, poh_estimate - acceptable_delta - 1)),
            (pubkey2, (slot, poh_estimate - acceptable_delta - 1)),
        ]
        .into_iter()
        .collect();
        let bounded = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            constant_elapsed_slot_duration(slot_duration),
            Some((0, epoch_start_timestamp)),
            max_allowable_drift,
        )
        .unwrap();
        assert_eq!(bounded, poh_estimate - acceptable_delta);
    }

    #[test]
    fn test_calculate_stake_weighted_timestamp_early_fix() {
        let epoch_start_timestamp: UnixTimestamp = 1_578_909_061;
        let slot: Slot = 20;
        let slot_duration = Duration::from_millis(400);
        let poh_offset = slot_duration.saturating_mul(slot as u32).as_secs();
        let max_allowable_drift_percentage = 50;
        let max_allowable_drift = MaxAllowableDrift {
            fast: max_allowable_drift_percentage,
            slow: max_allowable_drift_percentage,
        };
        let acceptable_delta = (max_allowable_drift_percentage * poh_offset as u32 / 100) as i64;
        let poh_estimate = epoch_start_timestamp + poh_offset as i64;
        let pubkey0 = Pubkey::new_unique();
        let pubkey1 = Pubkey::new_unique();
        let pubkey2 = Pubkey::new_unique();
        let stakes_map = stakes(&[
            (pubkey0, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey1, 1_000_000 * LAMPORTS_PER_SOL),
            (pubkey2, 1_000_000 * LAMPORTS_PER_SOL),
        ]);
        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> = [
            (pubkey0, (slot, poh_estimate - acceptable_delta - 20)),
            (pubkey1, (slot, poh_estimate - acceptable_delta - 20)),
            (pubkey2, (slot, poh_estimate - acceptable_delta - 20)),
        ]
        .into_iter()
        .collect();
        // 4.2.1 made the u64 cast fix unconditional: without it, casting
        // underflow inflates the estimate.
        let fixed = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            constant_elapsed_slot_duration(slot_duration),
            Some((0, epoch_start_timestamp)),
            max_allowable_drift,
        )
        .unwrap();
        assert_eq!(fixed, poh_estimate - acceptable_delta);
    }

    /// The 4.2.1 closure form makes a regime transition inside the measured
    /// range visible to the drift anchor: with slots 0..=9 at 400 ms and
    /// 10..=19 at 200 ms, `(0, 19)` covers slots 1..=19 → 5.6 s, not the
    /// constant-duration 7.6 s.
    #[test]
    fn elapsed_slot_duration_integrates_piecewise() {
        let epoch_start_timestamp: UnixTimestamp = 1_578_909_061;
        let slot: Slot = 20;
        let elapsed_slot_duration = |from_slot: Slot, to_slot: Slot| {
            if from_slot >= to_slot {
                return Duration::ZERO;
            }
            let mut nanos = 0u128;
            for s in (from_slot + 1)..=to_slot {
                nanos += if s < 10 { 400_000_000 } else { 200_000_000 };
            }
            Duration::from_nanos_u128(nanos)
        };
        assert_eq!(elapsed_slot_duration(0, 19).as_secs(), 5);
        assert_eq!(elapsed_slot_duration(19, 20), Duration::from_millis(200));

        // Slots 1..=20 → 5.8 s → PoH estimate of +5 s.
        let poh_estimate = epoch_start_timestamp + 5;
        let pubkey0 = Pubkey::new_unique();
        let stakes_map = stakes(&[(pubkey0, LAMPORTS_PER_SOL)]);
        let unique_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)> =
            [(pubkey0, (slot, poh_estimate))].into_iter().collect();
        let estimate = calculate_stake_weighted_timestamp(
            &unique_timestamps,
            &stakes_map,
            slot,
            elapsed_slot_duration,
            Some((0, epoch_start_timestamp)),
            MaxAllowableDrift {
                fast: 25,
                slow: 150,
            },
        )
        .unwrap();
        assert_eq!(estimate, poh_estimate);
    }
}
