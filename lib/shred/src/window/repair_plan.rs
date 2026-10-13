//! Owned repair work: only capture touches the window; gap enumeration does not.

use super::{HeadShare, RepairObservation, RepairTarget, RepairVersion, WindowInner};
use solana_clock::Slot;
use solana_ledger::shred::{DATA_SHREDS_PER_FEC_BLOCK, layout};
use std::collections::BTreeSet;

pub(super) struct RepairCandidate {
    target: RepairTarget,
    ranges: Vec<RepairRange>,
}

struct RepairRange {
    start: u32,
    end: u32,
    received: Vec<u32>,
    limit: usize,
}

impl RepairRange {
    fn capture(received: &BTreeSet<u32>, start: u32, end: u32, limit: usize) -> Self {
        Self {
            start,
            end,
            received: if start <= end && limit != 0 {
                received.range(start..=end).copied().collect()
            } else {
                Vec::new()
            },
            limit,
        }
    }

    fn missing(mut self) -> Vec<u32> {
        // Shared-head indexes can be appended after the sibling's own indexes.
        self.received.sort_unstable();
        self.received.dedup();
        let mut missing = Vec::new();
        let mut next = u64::from(self.start);
        let end = u64::from(self.end) + 1;
        for index in self.received {
            let index = u64::from(index);
            missing.extend(
                (next..index.min(end))
                    .take(self.limit - missing.len())
                    .map(|i| i as u32),
            );
            if missing.len() == self.limit {
                return missing;
            }
            next = next.max(index + 1);
        }
        missing.extend(
            (next..end)
                .take(self.limit - missing.len())
                .map(|i| i as u32),
        );
        missing
    }
}

impl RepairCandidate {
    #[cfg(test)]
    pub(super) fn index_capacity_bytes(&self) -> usize {
        self.ranges
            .iter()
            .map(|range| range.received.capacity() * size_of::<u32>())
            .sum()
    }

    pub(super) fn finish(mut self, max_missing: usize) -> RepairTarget {
        if max_missing == 0 {
            return self.target;
        }
        if self.ranges.len() == 1 {
            self.target.missing = self.ranges.pop().unwrap().missing();
            self.target.missing.truncate(max_missing);
            return self.target;
        }
        let mut seen = BTreeSet::new();
        for range in self.ranges {
            for index in range.missing() {
                if seen.insert(index) {
                    self.target.missing.push(index);
                    if self.target.missing.len() == max_missing {
                        return self.target;
                    }
                }
            }
        }
        self.target
    }
}

impl WindowInner {
    pub(super) fn capture_repair_candidate(
        &self,
        slot: Slot,
        max_missing: usize,
    ) -> Option<RepairCandidate> {
        let selection = self.repair_selection.as_ref();
        let mut target = RepairTarget {
            slot,
            version: None,
            duplicate: None,
            highest_request_index: Some(0),
            missing: Vec::new(),
            observation: None,
        };
        let mut ranges = Vec::new();
        if let Some(&duplicate) = self.duplicate_repairs.get(&slot) {
            if !self.duplicate_is_current(duplicate) {
                return None;
            }
            target.duplicate = Some(duplicate);
            if let Some(meta) = self.slots.get(&slot) {
                if !meta.is_complete() {
                    let end = meta.last_index.or_else(|| {
                        meta.set_roots
                            .last_key_value()
                            .map(|(fec, _)| fec + DATA_SHREDS_PER_FEC_BLOCK as u32 - 1)
                    });
                    if let Some(end) = end {
                        ranges.push(RepairRange::capture(
                            &meta.received,
                            meta.consumed,
                            end,
                            max_missing,
                        ));
                    }
                }
                for sibling in &meta.siblings {
                    let version = RepairVersion {
                        version_tag: sibling.root,
                        generation: sibling.generation,
                    };
                    if sibling.completed
                        || selection.is_some_and(|s| s.invalid_versions.contains(&(slot, version)))
                    {
                        continue;
                    }
                    let end = sibling.last_index.or_else(|| {
                        sibling
                            .set_roots
                            .last_key_value()
                            .map(|(fec, _)| fec + DATA_SHREDS_PER_FEC_BLOCK as u32 - 1)
                    });
                    if let Some(end) = end {
                        ranges.push(RepairRange::capture(
                            &sibling.received,
                            sibling.first_index,
                            end,
                            max_missing,
                        ));
                        let shared_head = meta.consumed >= sibling.first_index
                            && sibling
                                .first_index
                                .checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)
                                .and_then(|prev| meta.set_roots.get(&prev))
                                .is_some_and(|root| {
                                    sibling.chained_roots.get(&sibling.first_index) == Some(root)
                                });
                        if !shared_head && sibling.first_index > 0 {
                            ranges.push(RepairRange {
                                start: sibling
                                    .first_index
                                    .saturating_sub(DATA_SHREDS_PER_FEC_BLOCK as u32),
                                end: sibling.first_index - 1,
                                received: Vec::new(),
                                limit: DATA_SHREDS_PER_FEC_BLOCK,
                            });
                        }
                    }
                }
            }
            return Some(RepairCandidate { target, ranges });
        }
        let Some(meta) = self.slots.get(&slot) else {
            return Some(RepairCandidate { target, ranges });
        };
        let selected = selection.and_then(|s| s.versions.get(&slot)).copied();
        if selected.is_some_and(|v| self.repair_version(slot, v.version_tag) != Some(v)) {
            return None;
        }
        let tag = selected
            .map(|v| v.version_tag)
            .or_else(|| meta.set_roots.get(&0).copied());
        if tag.is_some_and(|tag| {
            self.repair_version(slot, tag)
                .is_some_and(|v| selection.is_some_and(|s| s.invalid_versions.contains(&(slot, v))))
        }) {
            return None;
        }
        if let Some(tag) = tag
            && meta.set_roots.get(&0) != Some(&tag)
        {
            let sibling = meta.siblings.iter().find(|s| s.root == tag)?;
            if sibling.completed {
                return None;
            }
            let version = RepairVersion {
                version_tag: tag,
                generation: sibling.generation,
            };
            let discovered = meta
                .repair_fragments
                .iter()
                .filter(|f| f.version == version)
                .filter_map(|f| layout::get_index(&f.payload))
                .max();
            let received = sibling
                .received
                .last()
                .copied()
                .into_iter()
                .chain(discovered)
                .max();
            let end = sibling.last_index.unwrap_or_else(|| received.unwrap_or(0));
            let mut range = RepairRange::capture(&sibling.received, 0, end, max_missing);
            if max_missing != 0 && sibling.head == HeadShare::Verified {
                range.received.extend(
                    meta.received
                        .range(..sibling.first_index)
                        .copied()
                        .filter(|i| *i <= end),
                );
            }
            ranges.push(range);
            target.version = Some(version);
            target.observation = Some(RepairObservation {
                generation: sibling.generation,
                received: received.map_or(0, |index| u64::from(index) + 1),
                last_index: sibling.last_index,
            });
            target.highest_request_index = sibling
                .last_index
                .is_none()
                .then(|| sibling.received.last().map_or(0, |i| *i as u64 + 1));
        } else {
            if meta.is_complete() {
                return None;
            }
            let version = tag.map(|version_tag| RepairVersion {
                version_tag,
                generation: meta.generation,
            });
            let discovered = meta
                .repair_fragments
                .iter()
                .filter(|f| Some(f.version) == version)
                .filter_map(|f| layout::get_index(&f.payload))
                .max();
            if let Some(end) = meta.last_index.or_else(|| {
                meta.received
                    .last()
                    .copied()
                    .into_iter()
                    .chain(discovered)
                    .max()
            }) {
                ranges.push(RepairRange::capture(
                    &meta.received,
                    meta.consumed,
                    end,
                    max_missing,
                ));
            }
            target.version = version;
            target.highest_request_index =
                meta.last_index.is_none().then_some(meta.received_height);
            target.observation = Some(RepairObservation {
                generation: meta.generation,
                received: meta
                    .received_height
                    .max(discovered.map_or(0, |index| u64::from(index) + 1)),
                last_index: meta.last_index,
            });
        }
        Some(RepairCandidate { target, ranges })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gap_walk_matches_index_predicate_including_shared_head_and_zero_budget() {
        for mask in 0..256u32 {
            let received: BTreeSet<u32> = (0..8).filter(|i| mask & (1 << i) != 0).collect();
            for start in 0..=8 {
                for limit in [0, 1, 3, 8, 128] {
                    let expected: Vec<_> = (start..=7)
                        .filter(|i| !received.contains(i))
                        .take(limit)
                        .collect();
                    assert_eq!(
                        RepairRange::capture(&received, start, 7, limit).missing(),
                        expected
                    );
                }
            }
        }
        // Appended shared-head indexes overlap and precede the owned tail.
        let range = RepairRange {
            start: 0,
            end: 7,
            received: vec![4, 6, 0, 1, 4],
            limit: 128,
        };
        assert_eq!(range.missing(), vec![2, 3, 5, 7]);
        let range = RepairRange {
            start: u32::MAX - 1,
            end: u32::MAX,
            received: vec![u32::MAX],
            limit: 128,
        };
        assert_eq!(range.missing(), vec![u32::MAX - 1]);
    }

    #[test]
    fn duplicate_ranges_keep_priority_deduplicate_and_apply_final_cap() {
        for limit in [0, 1, 3, 128] {
            let candidate = RepairCandidate {
                target: RepairTarget {
                    slot: 20,
                    version: None,
                    duplicate: None,
                    highest_request_index: Some(0),
                    missing: Vec::new(),
                    observation: None,
                },
                ranges: vec![
                    RepairRange {
                        start: 4,
                        end: 7,
                        received: vec![5],
                        limit,
                    },
                    RepairRange {
                        start: 0,
                        end: 7,
                        received: vec![1, 2, 3],
                        limit,
                    },
                    RepairRange {
                        start: 0,
                        end: 3,
                        received: Vec::new(),
                        limit: 32,
                    },
                ],
            };
            let mut seen = BTreeSet::new();
            let expected: Vec<_> = [4, 6, 7]
                .into_iter()
                .take(limit)
                .chain([0, 4, 5, 6, 7].into_iter().take(limit))
                .chain(0..4)
                .filter(|i| seen.insert(*i))
                .take(limit)
                .collect();
            assert_eq!(candidate.finish(limit).missing, expected);
        }
    }
}
