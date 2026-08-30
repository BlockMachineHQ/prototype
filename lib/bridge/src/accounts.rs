//! Committed-account query surface.
//!
//! The substrate installs one [`AccountReader`] at startup (before the plugins
//! spawn), backed by the committed account store. Plugins call
//! [`crate::Bridge::account`] at request cadence. The snapshot is an owned
//! copy ([`BridgeAccount`]) — no mmap guard, no substrate lock, and no live
//! reference into replay state crosses the bridge.
//!
//! Recency semantics: reads reflect the last **flushed** slot, which lags the
//! committed frontier by the overlay's seal→flush pipeline (bounded to a slot
//! in flight). The field set mirrors what bm's store persists for an account;
//! anything the store does not keep is not invented here.

/// An owned committed-account snapshot served across the bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BridgeAccount {
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: Vec<u8>,
}

/// Read-only committed-account source, installed once by the substrate at
/// startup.
///
/// Containment contract: implementations run on plugin threads inside request
/// handlers — they must be lock-cheap (store-internal shard locks at worst,
/// the same locks SVM loads take) and must never take driver, overlay, or
/// fork-choice locks.
pub trait AccountReader: Send + Sync {
    /// The committed account at `pubkey`, or `None` when absent/deleted.
    fn get(&self, pubkey: &[u8; 32]) -> Option<BridgeAccount>;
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
        fn get(&self, pubkey: &[u8; 32]) -> Option<BridgeAccount> {
            (pubkey[0] != 0).then(|| BridgeAccount {
                lamports: self.lamports,
                rent_epoch: 0,
                owner: [7; 32],
                executable: false,
                data: vec![1, 2, 3],
            })
        }
    }

    #[test]
    fn account_reads_go_through_the_installed_reader() {
        let bridge = Bridge::new();
        assert!(
            bridge.account(&[9; 32]).is_none(),
            "no reader installed -> fail closed"
        );

        assert!(
            bridge
                .install_accounts(Arc::new(Fake { lamports: 42 }))
                .is_ok(),
            "first install succeeds"
        );
        let account = bridge.account(&[9; 32]).expect("installed reader serves");
        assert_eq!(account.lamports, 42);
        assert_eq!(account.owner, [7; 32]);
        assert!(bridge.account(&[0; 32]).is_none());

        // Second install is refused: the reader is startup wiring, not
        // runtime-mutable state.
        assert!(
            bridge
                .install_accounts(Arc::new(Fake { lamports: 1 }))
                .is_err()
        );
        assert_eq!(bridge.account(&[9; 32]).expect("unchanged").lamports, 42);
    }
}
