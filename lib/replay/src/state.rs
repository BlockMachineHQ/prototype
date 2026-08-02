use std::{
    collections::{BTreeMap, HashSet},
    fmt::{Display, Formatter},
    sync::{
        RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use solana_account::ReadableAccount;
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::ports::{
    AccountReader, ReplayState, ReplayStateError, ReplayStateUpdate, VersionedAccount,
};

#[derive(Debug, Eq, PartialEq)]
pub enum MemoryReplayStateError {
    WrongParent { frontier: Slot, update_parent: Slot },
}

impl Display for MemoryReplayStateError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongParent {
                frontier,
                update_parent,
            } => write!(
                formatter,
                "state update parent {update_parent} does not match frontier {frontier}"
            ),
        }
    }
}

impl std::error::Error for MemoryReplayStateError {}

#[derive(Default)]
struct MemoryStateInner {
    frontier: Slot,
    accounts: BTreeMap<Pubkey, VersionedAccount>,
}

/// Exact, synchronous replay state for contract tests and component benchmarks.
pub struct MemoryReplayState {
    inner: RwLock<MemoryStateInner>,
    fail_next_apply: AtomicBool,
}

impl MemoryReplayState {
    pub fn new(
        frontier: Slot,
        accounts: impl IntoIterator<Item = (Pubkey, VersionedAccount)>,
    ) -> Self {
        Self {
            inner: RwLock::new(MemoryStateInner {
                frontier,
                accounts: accounts.into_iter().collect(),
            }),
            fail_next_apply: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_next_apply(&self) {
        self.fail_next_apply.store(true, Ordering::Release);
    }
}

impl AccountReader for MemoryReplayState {
    fn load_account(&self, pubkey: &Pubkey) -> Result<Option<VersionedAccount>, ReplayStateError> {
        Ok(self.inner.read().unwrap().accounts.get(pubkey).cloned())
    }
}

impl ReplayState for MemoryReplayState {
    fn frontier(&self) -> Slot {
        self.inner.read().unwrap().frontier
    }

    fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> Result<Vec<(Pubkey, VersionedAccount)>, ReplayStateError> {
        let owners: HashSet<_> = owners.iter().copied().collect();
        Ok(self
            .inner
            .read()
            .unwrap()
            .accounts
            .iter()
            .filter(|(_, account)| owners.contains(account.account.owner()))
            .map(|(pubkey, account)| (*pubkey, account.clone()))
            .collect())
    }

    fn apply_block(&self, update: &ReplayStateUpdate) -> Result<(), ReplayStateError> {
        if self.fail_next_apply.swap(false, Ordering::AcqRel) {
            return Err(ReplayStateError::Invariant(
                "injected memory replay-state apply failure".into(),
            ));
        }
        let mut inner = self.inner.write().unwrap();
        if inner.frontier != update.parent_slot() {
            return Err(ReplayStateError::WrongParent {
                frontier: inner.frontier,
                update_parent: update.parent_slot(),
            });
        }

        let mut next = inner.accounts.clone();
        let slot = update.slot();
        for account_update in update.accounts() {
            if account_update.account.lamports() == 0 {
                next.remove(&account_update.pubkey);
            } else {
                next.insert(
                    account_update.pubkey,
                    VersionedAccount {
                        account: account_update.account.clone(),
                        modified_slot: slot,
                    },
                );
            }
        }
        inner.accounts = next;
        inner.frontier = update.slot();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use solana_account::AccountSharedData;

    use super::*;
    use crate::ports::AccountUpdate;

    fn key(byte: u8) -> Pubkey {
        Pubkey::from([byte; 32])
    }

    fn account(lamports: u64, owner: Pubkey, data: &[u8]) -> AccountSharedData {
        let mut account = AccountSharedData::new(lamports, data.len(), &owner);
        account.set_data_from_slice(data);
        account
    }

    #[test]
    fn memory_state_contract_is_atomic_versioned_and_owner_coherent() {
        let owner_a = key(1);
        let owner_b = key(2);
        let existing = key(10);
        let deleted = key(11);
        let created = key(12);
        let state = MemoryReplayState::new(
            7,
            [
                (
                    existing,
                    VersionedAccount {
                        account: account(5, owner_a, b"old"),
                        modified_slot: 3,
                    },
                ),
                (
                    deleted,
                    VersionedAccount {
                        account: account(6, owner_a, b"delete-me"),
                        modified_slot: 4,
                    },
                ),
            ],
        );
        let update = ReplayStateUpdate::new(
            7,
            9,
            vec![
                AccountUpdate {
                    pubkey: existing,
                    account: account(8, owner_b, b"new"),
                },
                AccountUpdate {
                    pubkey: deleted,
                    account: account(0, owner_b, b"complete tombstone"),
                },
                AccountUpdate {
                    pubkey: created,
                    account: account(1, owner_a, b"created"),
                },
            ],
        )
        .unwrap();
        state.apply_block(&update).unwrap();

        assert_eq!(state.frontier(), 9);
        assert_eq!(state.load_account(&deleted).unwrap(), None);
        assert_eq!(
            state
                .load_account(&existing)
                .unwrap()
                .unwrap()
                .modified_slot,
            9
        );
        assert_eq!(
            state
                .accounts_by_owner(&[owner_a])
                .unwrap()
                .into_iter()
                .map(|(pubkey, _)| pubkey)
                .collect::<Vec<_>>(),
            vec![created]
        );

        let before = state.load_account(&existing).unwrap();
        let wrong = ReplayStateUpdate::new(
            8,
            10,
            vec![AccountUpdate {
                pubkey: existing,
                account: account(99, owner_a, b"must-not-apply"),
            }],
        )
        .unwrap();
        assert!(matches!(
            state.apply_block(&wrong).unwrap_err(),
            ReplayStateError::WrongParent {
                frontier: 9,
                update_parent: 8,
            }
        ));
        assert_eq!(state.frontier(), 9);
        assert_eq!(state.load_account(&existing).unwrap(), before);
    }
}
