//! Parity-local stand-in for `solana_runtime::epoch_stakes::VersionedEpochStakes`.
//!
//! Runtime HSF's stake-lookup closure reads `vote_account_stake`; adapted Tower
//! selection also receives the explicit `total_stake`. Keeping these captured
//! bm tables local avoids native Bank construction and dev-context utilities.
//! Missing vote-account stake resolves to zero, as in native epoch stakes.

use std::collections::HashMap;

use solana_pubkey::Pubkey;

pub struct VersionedEpochStakes {
    stakes: HashMap<Pubkey, u64>,
    total_stake: u64,
}

impl VersionedEpochStakes {
    pub fn new(stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        Self {
            stakes,
            total_stake,
        }
    }

    /// Mirrors upstream `VersionedEpochStakes::vote_account_stake`.
    pub fn vote_account_stake(&self, vote_account: &Pubkey) -> u64 {
        self.stakes.get(vote_account).copied().unwrap_or(0)
    }

    /// Mirrors upstream `VersionedEpochStakes::total_stake`.
    pub fn total_stake(&self) -> u64 {
        self.total_stake
    }
}
