//! Typed sysvar accessors over [`AccountStore`] (MS3, partial).
//!
//! The snapshot loader writes sysvar accounts into the store at their
//! well-known pubkeys like any other account. This module reads them out and
//! deserializes into typed forms.
//!
//! v0 minimal: only [`Clock`] is exposed. The replay loop will need
//! [`EpochSchedule`], [`Rent`], [`SlotHashes`], [`StakeHistory`] when the SVM
//! driver lands (MS4) — add accessors here as that work needs them, rather
//! than speculatively now.

use solana_account::ReadableAccount;
use solana_clock::Clock;
use solana_pubkey::{Pubkey, pubkey};

use crate::state::AccountStore;

/// `SysvarC1ock11111111111111111111111111111111` — well-known Clock sysvar pubkey.
pub const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");

/// Read the [`Clock`] sysvar from the store. Returns `None` if the sysvar
/// account is absent (shouldn't happen on a complete snapshot) or its data
/// fails to deserialize (would indicate snapshot corruption or a Solana
/// version mismatch).
pub fn read_clock(store: &AccountStore) -> Option<Clock> {
    let account = store.get(&CLOCK_ID)?;
    bincode::deserialize::<Clock>(account.data()).ok()
}
