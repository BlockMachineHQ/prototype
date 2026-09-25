//! Ordinary repair timing adapted from Agave 81df517003e157faf79b712424ba2c58550f4fd6,
//! core/src/repair/repair_service.rs::{SlotRepairFecTimes, RepairEligibility}.
//! The native methods are private/crate-private. Keep its 250 ms, first-observed
//! FEC semantics; BM adds generation identity because window versions can change.
//! Planning supplies actual received-data metadata, never the requested gap end.

use std::collections::HashMap;

use solana_clock::Slot;
use solana_ledger::shred::DATA_SHREDS_PER_FEC_BLOCK;

use crate::window::RepairTarget;

const FEC_REPAIR_DELAY_MS: u64 = 250;
const MIN_FEC_SET_OBSERVATION_CAPACITY: usize = 32;

#[derive(Default)]
pub(crate) struct RepairEligibility {
    slots: HashMap<Slot, SlotFecTimes>,
}

struct SlotFecTimes {
    generation: u64,
    first_observed_at_ms: Vec<u64>,
}

impl RepairEligibility {
    /// Filter owned targets after releasing the window mutex. Missing-index
    /// limits have already been applied, as in native generate_repairs_for_slot.
    pub(crate) fn filter(&mut self, root: Slot, targets: &mut [RepairTarget], now_ms: u64) {
        self.slots.retain(|slot, _| *slot >= root);
        for target in targets {
            let Some(observation) = target.observation else {
                // Unknown slots must be discoverable immediately. Explicit
                // duplicate repair has a separate generation-qualified contract.
                continue;
            };
            if target.slot < root {
                target.missing.clear();
                target.highest_request_index = None;
                continue;
            }
            // A replacement version must not inherit the previous version's age.
            if self
                .slots
                .get(&target.slot)
                .is_some_and(|state| state.generation != observation.generation)
            {
                self.slots.remove(&target.slot);
            }
            if let Some(last_received) = observation.received.checked_sub(1) {
                let count = last_received as usize / DATA_SHREDS_PER_FEC_BLOCK + 1;
                let state = self
                    .slots
                    .entry(target.slot)
                    .or_insert_with(|| SlotFecTimes {
                        generation: observation.generation,
                        first_observed_at_ms: Vec::with_capacity(
                            count.max(MIN_FEC_SET_OBSERVATION_CAPACITY),
                        ),
                    });
                if state.first_observed_at_ms.len() < count {
                    // A later FEC timestamps every previously unseen earlier FEC.
                    // More packets in an observed FEC do not reset its timer.
                    state.first_observed_at_ms.resize(count, now_ms);
                }
            }
            let times = self.slots.get(&target.slot);
            let elapsed = |first: &u64| now_ms.saturating_sub(*first) >= FEC_REPAIR_DELAY_MS;
            target.missing.retain(|index| {
                times
                    .and_then(|state| {
                        state
                            .first_observed_at_ms
                            .get(*index as usize / DATA_SHREDS_PER_FEC_BLOCK)
                    })
                    .is_some_and(elapsed)
            });
            let highest_eligible = observation.last_index.is_none()
                && (observation.received == 0
                    || times
                        .and_then(|state| state.first_observed_at_ms.last())
                        .is_some_and(elapsed));
            if !highest_eligible {
                target.highest_request_index = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::window::RepairObservation;

    fn target(received: u64) -> RepairTarget {
        RepairTarget {
            slot: 20,
            version: None,
            duplicate: None,
            highest_request_index: Some(received),
            missing: vec![0, 31, 32, 63, 64, 95, 96],
            observation: Some(RepairObservation {
                generation: 1,
                received,
                last_index: None,
            }),
        }
    }

    #[test]
    fn repair_grace_boundary_infers_earlier_fecs_without_refreshing_them() {
        let mut eligibility = RepairEligibility::default();
        let mut first = [target(65)];
        eligibility.filter(19, &mut first, 1000);
        assert!(first[0].missing.is_empty());
        assert_eq!(first[0].highest_request_index, None);
        let mut before = [target(66)];
        eligibility.filter(19, &mut before, 1249);
        assert!(before[0].missing.is_empty());
        let mut at = [target(67)];
        eligibility.filter(19, &mut at, 1250);
        assert_eq!(at[0].missing, [0, 31, 32, 63, 64, 95]);
        assert_eq!(at[0].highest_request_index, Some(67));

        // A new FEC only delays its own gaps and normal highest probing.
        let mut later = [target(97)];
        eligibility.filter(19, &mut later, 1300);
        assert_eq!(later[0].missing, [0, 31, 32, 63, 64, 95]);
        assert_eq!(later[0].highest_request_index, None);
        let mut elapsed = [target(97)];
        eligibility.filter(19, &mut elapsed, 1550);
        assert_eq!(elapsed[0].missing, [0, 31, 32, 63, 64, 95, 96]);
        assert_eq!(elapsed[0].highest_request_index, Some(97));
    }

    #[test]
    fn repair_grace_preserves_discovery_and_known_last_index_rules() {
        let mut eligibility = RepairEligibility::default();
        let mut empty = [target(0)];
        eligibility.filter(19, &mut empty, 1000);
        assert!(empty[0].missing.is_empty());
        assert_eq!(empty[0].highest_request_index, Some(0));
        let mut discovery = [target(65)];
        discovery[0].observation = None;
        let original = discovery[0].missing.clone();
        eligibility.filter(19, &mut discovery, 1000);
        assert_eq!(discovery[0].missing, original);
        assert_eq!(discovery[0].highest_request_index, Some(65));

        let mut known = target(65);
        known.observation.as_mut().unwrap().last_index = Some(64);
        eligibility.filter(19, std::slice::from_mut(&mut known.clone()), 1000);
        eligibility.filter(19, std::slice::from_mut(&mut known), 1250);
        assert!(!known.missing.is_empty());
        assert_eq!(known.highest_request_index, None);
    }

    #[test]
    fn repair_grace_restarts_for_replacement_and_prunes_below_root() {
        let mut eligibility = RepairEligibility::default();
        eligibility.filter(19, &mut [target(65)], 1000);
        let mut replacement = target(65);
        replacement.observation.as_mut().unwrap().generation = 2;
        let mut fresh = [replacement.clone()];
        eligibility.filter(19, &mut fresh, 1500);
        assert!(fresh[0].missing.is_empty());
        eligibility.filter(19, &mut [replacement.clone()], 1400); // backward wall clock
        let mut aged = [replacement];
        eligibility.filter(20, &mut aged, 1750);
        assert!(!aged[0].missing.is_empty());
        assert_eq!(eligibility.slots.len(), 1); // Native retains state at root.
        eligibility.filter(21, &mut [], 1800);
        assert!(eligibility.slots.is_empty());
    }
}
