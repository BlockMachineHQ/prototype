//! Exact original-shred admission to Agave's original Blockstore column.
//!
//! The caller must serialize ALL ledger mutation with admission and replay.
//! `&mut Blockstore` prevents safe overlapping borrows here; do not mutate via
//! separately retained native handles. Admit parents before children. Existing
//! slot metadata (even an empty child-created placeholder) is refused, including
//! byte-identical retries. Same-slot replacement requires an explicit external
//! retirement/purge decision; this adapter never purges or repairs a ledger.

use std::borrow::Cow;

use bm_shred::window::{CompletedSlotVersion, OriginalSlotShreds};
use rayon::prelude::*;
use solana_ledger::{
    blockstore::{Blockstore, BlockstoreError},
    shred::{DATA_SHREDS_PER_FEC_BLOCK, MAX_DATA_SHREDS_PER_SLOT, Shred},
};
use solana_pubkey::Pubkey;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IngressError {
    #[error("native ingress is terminal after an interrupted or failed ledger admission")]
    Interrupted,
    #[error("original shred export exceeds admission budget")]
    Capacity,
    #[error("original shred identity or leader authentication failed")]
    Identity,
    #[error("slot {0} already has ledger contents or state; explicit retirement is required")]
    Occupied(u64),
    #[error("native insertion did not preserve the complete exact original slot")]
    Incomplete,
    #[error(transparent)]
    Ledger(#[from] BlockstoreError),
}

/// Preflight errors do not mutate the ledger. Once insertion starts, any error
/// or unwind leaves this adapter terminal: no replay publication, automatic
/// retry, rollback or reuse. Success means native metadata AND every stored
/// original byte have been checked, not that entries have passed native replay.
pub struct Ingress {
    max_bytes: usize,
    interrupted: bool,
}

impl Ingress {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            interrupted: false,
        }
    }

    pub fn admit(
        &mut self,
        ledger: &Blockstore,
        export: &OriginalSlotShreds,
        expected: CompletedSlotVersion,
        leader: &Pubkey,
        shred_version: u16,
        verify_pool: Option<&rayon::ThreadPool>,
    ) -> Result<CompletedSlotVersion, IngressError> {
        if self.interrupted {
            return Err(IngressError::Interrupted);
        }
        let shreds = &export.shreds;
        let bytes = shreds
            .iter()
            .try_fold(0usize, |n, s| n.checked_add(s.payload().len()));
        if shreds.len() > MAX_DATA_SHREDS_PER_SLOT || bytes.is_none_or(|n| n > self.max_bytes) {
            return Err(IngressError::Capacity);
        }
        if export.identity != expected || shreds.is_empty() || expected.parent_slot >= expected.slot
        {
            return Err(IngressError::Identity);
        }
        // Leader signature verification dominates admission cost on the
        // coordinator thread; run it across the caller's verification pool
        // (single-shred slots stay inline) and keep the structural merkle
        // chain checks sequential below.
        let signatures_ok =
            |shreds: &[Shred]| -> bool { shreds.iter().all(|shred| shred.verify(leader)) };
        let signatures_ok = if shreds.len() >= 8 {
            match verify_pool {
                Some(pool) => pool.install(|| {
                    shreds
                        .par_chunks(16)
                        .all(|chunk| chunk.iter().all(|shred| shred.verify(leader)))
                }),
                None => signatures_ok(shreds),
            }
        } else {
            signatures_ok(shreds)
        };
        if !signatures_ok {
            return Err(IngressError::Identity);
        }
        let mut previous = None;
        let mut tag_seen = false;
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        for (index, shred) in shreds.iter().enumerate() {
            if !shred.is_data()
                || shred.slot() != expected.slot
                || shred.index() as usize != index
                || shred.version() != shred_version
                || shred.parent().ok() != Some(expected.parent_slot)
                || shred.last_in_slot() != (index + 1 == shreds.len())
            {
                return Err(IngressError::Identity);
            }
            let root = shred.merkle_root().map_err(|_| IngressError::Identity)?;
            let chain = shred
                .chained_merkle_root()
                .map_err(|_| IngressError::Identity)?;
            let fec = shred.fec_set_index();
            if fec != (index as u32 / width) * width {
                return Err(IngressError::Identity);
            }
            match previous {
                None if chain != expected.parent_block_id => {
                    return Err(IngressError::Identity);
                }
                Some((base, prior_root, prior_chain)) if base == fec => {
                    if root != prior_root || chain != prior_chain {
                        return Err(IngressError::Identity);
                    }
                }
                Some((_, prior_root, _)) if chain != prior_root => {
                    return Err(IngressError::Identity);
                }
                _ => {}
            }
            tag_seen |= root == expected.version_tag;
            previous = Some((fec, root, chain));
        }
        if !tag_seen
            || !shreds.len().is_multiple_of(width as usize)
            || shreds.last().and_then(|s| s.merkle_root().ok()) != Some(expected.block_id)
        {
            return Err(IngressError::Identity);
        }
        let slot = expected.slot;
        if ledger.meta(slot)?.is_some()
            || ledger.get_index(slot)?.is_some()
            || ledger.get_bank_hash(slot).is_some()
            || ledger.has_duplicate_shreds_in_slot(slot)
            || ledger.is_dead(slot)
            || ledger.is_root(slot)
            || ledger.slot_data_iterator(slot, 0)?.next().is_some()
            || ledger.slot_coding_iterator(slot, 0)?.next().is_some()
        {
            return Err(IngressError::Occupied(slot));
        }

        self.interrupted = true;
        // Production broadcast insertion API, no recovery needed: the window
        // supplies ALL data. Keep native untrusted structural checks enabled.
        ledger.insert_cow_shreds(shreds.iter().map(Cow::Borrowed), None, false)?;
        let meta = ledger.meta(slot)?.ok_or(IngressError::Incomplete)?;
        if !meta.is_full()
            || meta.parent_slot != Some(expected.parent_slot)
            || meta.last_index != Some(shreds.len() as u64 - 1)
            || ledger.is_dead(slot)
            || ledger.get_parent_chained_block_id(slot)? != expected.parent_block_id
            || ledger.get_last_shred_merkle_root(slot)? != Some(expected.block_id)
        {
            return Err(IngressError::Incomplete);
        }
        let mut stored = ledger.slot_data_iterator(slot, 0)?;
        for shred in shreds {
            let Some(((stored_slot, index), bytes)) = stored.next() else {
                return Err(IngressError::Incomplete);
            };
            if stored_slot != slot
                || index != u64::from(shred.index())
                || bytes.as_ref() != shred.payload().as_ref()
            {
                return Err(IngressError::Incomplete);
            }
        }
        if stored.next().is_some() {
            return Err(IngressError::Incomplete);
        }
        self.interrupted = false;
        Ok(expected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::window::{ShredWindow, WindowConfig};
    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_signer::Signer;

    #[test]
    fn shared_prefix_sibling_is_admitted_exactly_and_conflicting_primary_refused() {
        let dir = tempfile::tempdir().unwrap();
        let leader = Keypair::new();
        let head_entries = create_ticks(8, 1, Hash::new_unique());
        let a_entries = create_ticks(8, 1, head_entries.last().unwrap().hash);
        let b_entries = create_ticks(16, 1, head_entries.last().unwrap().hash);
        let shredder = Shredder::new(20, 19, 0, 42).unwrap();
        let make = |entries: &[_], last, chain, index| {
            shredder
                .entries_to_merkle_shreds_for_tests(
                    &leader,
                    entries,
                    last,
                    chain,
                    index,
                    index,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                )
                .0
        };
        let head = make(&head_entries, false, Hash::new_unique(), 0);
        let chain = head.last().unwrap().merkle_root().unwrap();
        let a = make(&a_entries, true, chain, head.len() as u32);
        let b = make(&b_entries, true, chain, head.len() as u32);
        let window = ShredWindow::open(
            dir.path().join("input"),
            WindowConfig {
                ram_slots: 0,
                ram_bytes: 1,
            },
            19,
        )
        .unwrap();
        for shred in head.iter().chain(&a).chain(&b) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let primary = window
            .export_slot_version(20, head[0].merkle_root().unwrap(), 1_000_000)
            .unwrap()
            .unwrap();
        let sibling = window
            .export_slot_version(20, b[0].merkle_root().unwrap(), 1_000_000)
            .unwrap()
            .unwrap();
        let ledger = Blockstore::open(&dir.path().join("ledger")).unwrap();
        let mut ingress = Ingress::new(1_000_000);
        ingress
            .admit(
                &ledger,
                &sibling,
                sibling.identity,
                &leader.pubkey(),
                42,
                None,
            )
            .unwrap();
        assert_eq!(
            ledger.get_slot_entries(20, 0).unwrap(),
            head_entries
                .into_iter()
                .chain(b_entries)
                .collect::<Vec<_>>()
        );
        for shred in head.iter().chain(&b) {
            assert_eq!(
                ledger
                    .get_data_shred(20, shred.index() as u64)
                    .unwrap()
                    .unwrap(),
                shred.payload().as_ref()
            );
        }
        assert!(matches!(
            ingress.admit(
                &ledger,
                &primary,
                primary.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Occupied(20))
        ));
    }

    #[test]
    fn real_originals_reach_agave_ledger_and_retries_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let leader = Keypair::new();
        let entries = create_ticks(8, 1, Hash::new_unique());
        let (data, coding) = Shredder::new(2, 1, 0, 42)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &leader,
                &entries,
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let window = ShredWindow::open(
            dir.path().join("window-input"),
            WindowConfig {
                ram_slots: 10,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        // Force recovery of original index zero before native admission.
        for shred in data.iter().skip(1).chain(&coding) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let export = window
            .export_slot_version(2, data[0].merkle_root().unwrap(), 1_000_000)
            .unwrap()
            .unwrap();
        let ledger = Blockstore::open(&dir.path().join("ledger")).unwrap();
        let mut ingress = Ingress::new(1_000_000);
        assert!(matches!(
            Ingress::new(1).admit(
                &ledger,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Capacity)
        ));
        let mut wrong = export.identity;
        wrong.parent_block_id = Hash::new_unique();
        assert!(matches!(
            ingress.admit(&ledger, &export, wrong, &leader.pubkey(), 42, None),
            Err(IngressError::Identity)
        ));
        assert!(matches!(
            ingress.admit(
                &ledger,
                &export,
                export.identity,
                &leader.pubkey(),
                43,
                None
            ),
            Err(IngressError::Identity)
        ));
        assert!(matches!(
            ingress.admit(
                &ledger,
                &export,
                export.identity,
                &Pubkey::new_unique(),
                42,
                None
            ),
            Err(IngressError::Identity)
        ));
        assert!(ledger.meta(2).unwrap().is_none());
        let partial = Blockstore::open(&dir.path().join("partial")).unwrap();
        partial
            .insert_cow_shreds([Cow::Borrowed(&data[0])], None, false)
            .unwrap();
        assert!(matches!(
            ingress.admit(
                &partial,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Occupied(2))
        ));
        assert!(!partial.meta(2).unwrap().unwrap().is_full());

        // Native insertion can return success while rejecting all shreds below
        // its root. The adapter must detect that and stay terminal.
        let advanced = Blockstore::open(&dir.path().join("advanced")).unwrap();
        advanced.set_roots([3].iter()).unwrap();
        let mut failed = Ingress::new(1_000_000);
        assert!(matches!(
            failed.admit(
                &advanced,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Incomplete)
        ));
        assert!(matches!(
            failed.admit(
                &advanced,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Interrupted)
        ));
        ingress
            .admit(
                &ledger,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None,
            )
            .unwrap();
        assert_eq!(ledger.get_slot_entries(2, 0).unwrap(), entries);
        for shred in &data {
            assert_eq!(
                ledger
                    .get_data_shred(2, shred.index() as u64)
                    .unwrap()
                    .unwrap(),
                shred.payload().as_ref()
            );
        }
        assert!(matches!(
            ingress.admit(
                &ledger,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Occupied(2))
        ));
        drop(ledger);
        let ledger = Blockstore::open(&dir.path().join("ledger")).unwrap();
        assert!(matches!(
            Ingress::new(1_000_000).admit(
                &ledger,
                &export,
                export.identity,
                &leader.pubkey(),
                42,
                None
            ),
            Err(IngressError::Occupied(2))
        ));
    }
}
