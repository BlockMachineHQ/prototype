use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
};

use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::ports::{
    AccountReader, AccountUpdate, ReplayState, ReplayStateError, ReplayStateUpdate,
    VersionedAccount,
};

/// Private account state for the child currently being evaluated.
///
/// Complete zero-lamport values remain here for finalization and net-delta
/// formation. Account loads preserve AccountsDb semantics by treating them as
/// absent until a later same-slot write recreates the account.
pub(crate) struct CurrentSlotState<S: ReplayState> {
    parent: Arc<S>,
    lineage: Mutex<Option<(Slot, Slot)>>,
    accounts: RwLock<BTreeMap<Pubkey, VersionedAccount>>,
    stake_updates: Mutex<Vec<(Pubkey, AccountSharedData)>>,
}

impl<S: ReplayState> CurrentSlotState<S> {
    pub(crate) fn new(parent: Arc<S>) -> Self {
        Self {
            parent,
            lineage: Mutex::new(None),
            accounts: RwLock::new(BTreeMap::new()),
            stake_updates: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn begin(&self, parent_slot: Slot, slot: Slot) {
        assert!(slot > parent_slot, "child slot must follow its parent");
        *self.lineage.lock().unwrap() = Some((parent_slot, slot));
        self.accounts.write().unwrap().clear();
        self.stake_updates.lock().unwrap().clear();
    }

    pub(crate) fn get(
        &self,
        pubkey: &Pubkey,
    ) -> Result<Option<VersionedAccount>, ReplayStateError> {
        if let Some(versioned) = self.accounts.read().unwrap().get(pubkey).cloned() {
            return Ok((versioned.account.lamports() != 0).then_some(versioned));
        }
        self.parent.load_account(pubkey)
    }

    pub(crate) fn stage(&self, slot: Slot, writes: Vec<(Pubkey, AccountSharedData)>) {
        let lineage = *self.lineage.lock().unwrap();
        assert_eq!(lineage.map(|(_, child)| child), Some(slot));
        let mut accounts = self.accounts.write().unwrap();
        for (pubkey, account) in writes {
            accounts.insert(
                pubkey,
                VersionedAccount {
                    account,
                    modified_slot: slot,
                },
            );
        }
    }

    pub(crate) fn update(&self) -> ReplayStateUpdate {
        let (parent_slot, slot) = self
            .lineage
            .lock()
            .unwrap()
            .expect("current-slot lineage must be active");
        let accounts = self
            .accounts
            .read()
            .unwrap()
            .iter()
            .map(|(pubkey, versioned)| AccountUpdate {
                pubkey: *pubkey,
                account: versioned.account.clone(),
            })
            .collect();
        ReplayStateUpdate::new(parent_slot, slot, accounts)
            .expect("current-slot state is canonical and has valid lineage")
    }

    pub(crate) fn stage_stake_updates(
        &self,
        updates: impl IntoIterator<Item = (Pubkey, AccountSharedData)>,
    ) {
        self.stake_updates.lock().unwrap().extend(updates);
    }

    pub(crate) fn take_stake_updates(&self) -> Vec<(Pubkey, AccountSharedData)> {
        std::mem::take(&mut *self.stake_updates.lock().unwrap())
    }

    pub(crate) fn abort(&self) {
        *self
            .lineage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.accounts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.stake_updates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}

impl<S: ReplayState> AccountReader for CurrentSlotState<S> {
    fn load_account(&self, pubkey: &Pubkey) -> Result<Option<VersionedAccount>, ReplayStateError> {
        self.get(pubkey)
    }
}

#[cfg(test)]
mod tests {
    use solana_account::WritableAccount;

    use super::*;
    use crate::MemoryReplayState;

    fn account(lamports: u64, owner: &Pubkey, data: &[u8]) -> AccountSharedData {
        let mut account = AccountSharedData::new(lamports, data.len(), owner);
        account.set_data_from_slice(data);
        account
    }

    #[test]
    fn overlay_reads_its_own_create_delete_recreate_and_keeps_complete_poststate() {
        let existing = Pubkey::new_unique();
        let created = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        let parent = Arc::new(MemoryReplayState::new(
            3,
            [(
                existing,
                VersionedAccount {
                    account: account(7, &owner, b"parent"),
                    modified_slot: 3,
                },
            )],
        ));
        let state = CurrentSlotState::new(parent.clone());
        state.begin(3, 5);

        state.stage(5, vec![(created, account(4, &owner, b"created"))]);
        assert_eq!(state.get(&created).unwrap().unwrap().modified_slot, 5);

        let mut deleted = account(0, &owner, b"complete-zero-lamport-poststate");
        deleted.set_executable(true);
        state.stage(5, vec![(created, deleted.clone())]);
        assert!(state.get(&created).unwrap().is_none());
        let deleted_update = state.update();
        assert_eq!(deleted_update.accounts().len(), 1);
        assert_eq!(deleted_update.accounts()[0].account, deleted);

        let recreated = account(9, &owner, b"recreated");
        state.stage(5, vec![(created, recreated.clone())]);
        assert_eq!(state.get(&created).unwrap().unwrap().account, recreated);
        assert!(
            parent.load_account(&created).unwrap().is_none(),
            "private child writes must not leak to the parent overlay"
        );
        let update = state.update();
        assert_eq!(update.parent_slot(), 3);
        assert_eq!(update.slot(), 5);
        assert_eq!(update.accounts().len(), 1);
        assert_eq!(update.accounts()[0].pubkey, created);
        assert_eq!(update.accounts()[0].account, recreated);
    }
}
