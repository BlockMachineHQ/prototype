//! Feed-owned executed ancestry. Slot-number distance is never ancestry.
//!
//! Bank-local roots are captured before rollback in shadow::BankVoteLockouts;
//! only a selected frozen bank may submit them to CommitmentTracker. Root
//! adjudication binds that source to protocol ancestry before retiring either
//! serving or execution ownership. Reexecution uses the driver's reversible
//! status attempt, never subtree deletion. Bootstrap parents need no invented
//! shred metadata, and retained readers keep their own charged immutable pins.

use std::collections::BTreeMap;
use std::sync::Arc;

use bm_bridge::BankSnapshot;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::driver::RetainedExecution;
use crate::overlay::{OverlayError, OverlayStore, RetainedCharge};

pub(crate) type BankKey = (Slot, Hash);

pub(crate) struct FrozenBank {
    pub parent: BankKey,
    pub parent_id: Option<crate::status_cache::StatusBankId>,
    pub execution: Option<Arc<RetainedExecution>>,
    pub state: Option<Arc<crate::driver::FrozenBank>>,
    pub snapshot: Option<Arc<BankSnapshot>>,
    pub selection_charge: Option<RetainedCharge>,
    _charge: RetainedCharge,
}

#[derive(Default)]
pub(crate) struct FrozenBanks {
    pub banks: BTreeMap<BankKey, FrozenBank>,
    pub canonical: BTreeMap<Slot, BankKey>,
    pub root: Option<BankKey>,
    pub root_id: Option<crate::status_cache::StatusBankId>,
    pub retired_versions: Vec<(crate::status_cache::StatusBankId, Option<Hash>)>,
    gossip: BTreeMap<(Slot, Hash, Pubkey), RetainedCharge>,
    pub gossip_capacity_dropped: u64,
}

impl FrozenBanks {
    /// The vendored parking vector does not deduplicate repeat observations.
    /// Bound and charge unique input before handing it to the pinned selector.
    pub fn admit_gossip(
        &mut self,
        voter: Pubkey,
        slot: Slot,
        hash: Hash,
        store: &OverlayStore,
    ) -> bool {
        let key = (slot, hash, voter);
        if self.gossip.contains_key(&key) {
            return false;
        }
        if self.gossip.len() >= 1 << 19 {
            self.gossip_capacity_dropped += 1;
            return false;
        }
        match store.reserve_retained_bytes(512) {
            Ok(charge) => {
                self.gossip.insert(key, charge);
                true
            }
            Err(_) => {
                self.gossip_capacity_dropped += 1;
                false
            }
        }
    }

    pub fn record(
        &mut self,
        key: BankKey,
        parent: BankKey,
        canonical: bool,
        store: &OverlayStore,
    ) -> Result<(), OverlayError> {
        assert!(key.0 > parent.0, "executed parent must precede bank");
        if let Some(bank) = self.banks.get(&key) {
            assert_eq!(bank.parent, parent, "executed bank parent changed");
        } else {
            assert!(self.banks.len() < crate::observer::MAX_OBSERVER_BANKS);
            self.banks.insert(
                key,
                FrozenBank {
                    parent,
                    parent_id: None,
                    execution: None,
                    state: None,
                    snapshot: None,
                    selection_charge: None,
                    _charge: store.reserve_retained_bytes(4096)?,
                },
            );
        }
        if canonical {
            if let Some(prior) = self.canonical.insert(key.0, key) {
                assert_eq!(prior, key, "canonical bank identity changed");
            }
            self.root.get_or_insert(parent);
        }
        Ok(())
    }

    pub fn contains_ancestor(&self, mut bank: BankKey, ancestor: BankKey) -> bool {
        while bank != ancestor {
            let Some(record) = self.banks.get(&bank) else {
                return false;
            };
            let parent_id = self
                .banks
                .get(&record.parent)
                .and_then(|parent| parent.state.as_ref())
                .map(|parent| parent.id)
                .or_else(|| {
                    self.root
                        .filter(|root| *root == record.parent)
                        .and(self.root_id)
                });
            if record.parent_id.is_none() || record.parent_id != parent_id {
                return false;
            }
            bank = record.parent;
        }
        true
    }

    /// Complete actual path, oldest first. Missing evidence refuses application.
    pub fn path(&self, mut bank: BankKey, root: BankKey) -> Option<Vec<BankKey>> {
        let mut path = Vec::new();
        if !self.contains_ancestor(bank, root) {
            return None;
        }
        while bank != root {
            let record = self.banks.get(&bank)?;
            path.push(bank);
            bank = record.parent;
        }
        path.reverse();
        Some(path)
    }

    /// Pinned optimistic-bank resolution is slot-keyed. Prefer the actual
    /// canonical bank; unresolved concurrent versions do not pick a hash winner.
    pub fn at_slot(&self, slot: Slot) -> Option<BankKey> {
        self.canonical.get(&slot).copied().or_else(|| {
            let mut versions = self
                .banks
                .range((slot, Hash::default())..)
                .take_while(|(key, _)| key.0 == slot)
                .map(|(key, _)| *key);
            let first = versions.next()?;
            versions.next().is_none().then_some(first)
        })
    }

    pub fn retire(&mut self, root: BankKey) {
        let retained: Vec<_> = self
            .banks
            .keys()
            .copied()
            .filter(|key| *key != root && !self.contains_ancestor(*key, root))
            .collect();
        for key in retained {
            if let Some(bank) = self.banks.remove(&key)
                && let Some(state) = bank.state
            {
                self.retired_versions.push((
                    state.id,
                    bank.execution
                        .as_ref()
                        .map(|execution| execution.metadata.version_tag),
                ));
            }
        }
        self.canonical.retain(|slot, _| *slot >= root.0);
        self.gossip.retain(|(slot, _, _), _| *slot >= root.0);
        self.root = Some(root);
        self.root_id = self
            .banks
            .get(&root)
            .and_then(|bank| bank.state.as_ref())
            .map(|bank| bank.id);
    }
}
