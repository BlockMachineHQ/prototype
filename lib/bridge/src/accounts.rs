//! Committed-account query surface.
//!
//! The substrate installs one [`AccountReader`] at startup (before the plugins
//! spawn), backed by the committed account store. Plugins call
//! [`crate::Bridge::account`] at request cadence. The snapshot is an owned
//! copy ([`BridgeAccount`]) — no mmap guard, no substrate lock, and no live
//! reference into replay state crosses the bridge.
//!
//! Recency semantics: reads reflect the last **flushed** slot, which lags
//! the committed frontier by the overlay's seal→flush backlog. The lag is
//! normally about a slot in flight, but the backlog queue can span multiple
//! slots when replay stages writes faster than the flush worker drains
//! (monitored by `bm_overlay_flush_backlog`). The field set mirrors what
//! bm's store persists for an account; anything the store does not keep is
//! not invented here.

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
