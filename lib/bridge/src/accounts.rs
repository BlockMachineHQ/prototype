//! Committed-account query surface.
//!
//! The substrate installs one [`AccountReader`] at startup (before the plugins
//! spawn), backed by the committed account store. Plugins call
//! [`crate::Bridge::account`] at request cadence. A separate
//! [`ProgramAccountReader`] exposes configured indexed-owner traversal. Values
//! crossing either surface are owned — no mmap guard, substrate lock, or live
//! reference into replay state crosses the bridge.
//!
//! Recency semantics: reads reflect the last **flushed** slot, which lags
//! the committed frontier by the overlay's seal→flush backlog. The lag is
//! normally about a slot in flight, but the backlog queue can span multiple
//! slots when replay stages writes faster than the flush worker drains
//! (monitored by `bm_overlay_flush_backlog`). The field set mirrors what
//! bm's store persists for an account; anything the store does not keep is
//! not invented here.

use std::time::Duration;

/// An owned committed-account snapshot served across the bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BridgeAccount {
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: Vec<u8>,
}

/// A committed-account read failed at the underlying store.
///
/// Distinct from account absence: `Ok(None)` is a valid committed state,
/// while this error is surfaced to query clients instead of being conflated
/// with a nonexistent account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccountReadError {
    /// The store read itself failed (I/O, decode, ...). Carries the
    /// operator-facing failure text.
    Store(String),
}

impl AccountReadError {
    /// Operator-facing failure text.
    pub fn reason(&self) -> &str {
        match self {
            AccountReadError::Store(reason) => reason,
        }
    }
}

/// Read-only committed-account source, installed once by the substrate at
/// startup.
///
/// Containment contract: implementations run on plugin threads inside request
/// handlers — they must be lock-cheap (store-internal shard locks at worst,
/// the same locks SVM loads take) and must never take driver, overlay, or
/// fork-choice locks.
pub trait AccountReader: Send + Sync {
    /// The committed account at `pubkey`: `Ok(None)` when absent/deleted,
    /// `Err` when the underlying store read failed. Implementations must
    /// not conflate the two.
    fn get(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgramAccountFilter {
    DataSize(u64),
    Memcmp { offset: u64, bytes: Vec<u8> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramAccountDataSlice {
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BridgeProgramAccount {
    pub pubkey: [u8; 32],
    pub modification_slot: u64,
    pub account: BridgeAccount,
    /// Full account data length before `dataSlice` projection.
    pub space: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramAccountVisitResult {
    pub accounts_visited: u64,
    pub completed: bool,
    pub completed_store_slot: u64,
    pub last_commit_age: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgramAccountFreshness {
    pub completed_store_slot: u64,
    pub last_commit_age: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgramAccountReadError {
    Unavailable,
    UnindexedOwner { owner: [u8; 32] },
    InvalidFilter(String),
    Store(String),
}

impl ProgramAccountReadError {
    pub fn reason(&self) -> &str {
        match self {
            ProgramAccountReadError::Unavailable => "program-account reader is not installed",
            ProgramAccountReadError::UnindexedOwner { .. } => {
                "program owner is not in the configured GPA index set"
            }
            ProgramAccountReadError::InvalidFilter(reason)
            | ProgramAccountReadError::Store(reason) => reason,
        }
    }
}

/// Indexed, callback-based program-account source. Implementations must invoke
/// the visitor without holding bridge or store locks.
pub trait ProgramAccountReader: Send + Sync {
    fn freshness(&self) -> ProgramAccountFreshness;

    fn visit(
        &self,
        owner: &[u8; 32],
        filters: &[ProgramAccountFilter],
        data_slice: Option<ProgramAccountDataSlice>,
        max_result_bytes: Option<usize>,
        should_continue: &mut dyn FnMut() -> bool,
        visitor: &mut dyn FnMut(BridgeProgramAccount) -> bool,
    ) -> Result<ProgramAccountVisitResult, ProgramAccountReadError>;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::Bridge;

    struct Fake {
        lamports: u64,
    }

    impl AccountReader for Fake {
        fn get(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Ok((pubkey[0] != 0).then(|| BridgeAccount {
                lamports: self.lamports,
                rent_epoch: 0,
                owner: [7; 32],
                executable: false,
                data: vec![1, 2, 3],
            }))
        }
    }

    #[test]
    fn account_reads_go_through_the_installed_reader() {
        let bridge = Bridge::new();
        assert!(
            bridge.account(&[9; 32]).unwrap().is_none(),
            "no reader installed -> fail closed"
        );

        assert!(
            bridge
                .install_accounts(Arc::new(Fake { lamports: 42 }))
                .is_ok(),
            "first install succeeds"
        );
        let account = bridge
            .account(&[9; 32])
            .expect("installed reader serves")
            .expect("account present");
        assert_eq!(account.lamports, 42);
        assert_eq!(account.owner, [7; 32]);
        assert!(bridge.account(&[0; 32]).unwrap().is_none());

        // Second install is refused: the reader is startup wiring, not
        // runtime-mutable state.
        assert!(
            bridge
                .install_accounts(Arc::new(Fake { lamports: 1 }))
                .is_err()
        );
        let unchanged = bridge
            .account(&[9; 32])
            .expect("unchanged")
            .expect("account present");
        assert_eq!(unchanged.lamports, 42);
    }

    struct Failing;

    impl AccountReader for Failing {
        fn get(&self, _pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Err(AccountReadError::Store("corrupt slab".to_owned()))
        }
    }

    #[test]
    fn store_read_failures_propagate_as_errors_not_absence() {
        let bridge = Bridge::new();
        assert!(bridge.install_accounts(Arc::new(Failing)).is_ok());
        match bridge.account(&[1; 32]) {
            Err(error) => assert_eq!(error.reason(), "corrupt slab"),
            Ok(account) => panic!("expected store error, got {account:?}"),
        }
    }
}
