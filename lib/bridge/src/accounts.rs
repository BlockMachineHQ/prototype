//! Owned account values and read errors for immutable bank queries.
//!
//! RPC/stream account/context queries use [`crate::BankSnapshot`] and its
//! [`crate::BankAccountReader`] contract. An owned `BridgeAccount`
//! alone is not a commitment-consistent snapshot.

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
