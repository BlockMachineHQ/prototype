//! Bootstrap account-image verification. After the scatter/merge builds the
//! base index, the merged full+incremental winner set must reproduce the
//! selected manifest's `accounts_lt_hash` and `capitalization` before anything
//! durable publishes the store — bm's equivalent of agave's startup gate
//! (`Bank::verify_accounts`/`check_lt_hash` plus
//! `calculate_capitalization_at_startup_from_index`).
//!
//! Per-account hashing is the pinned native implementation
//! (`accounts-db/src/accounts_db.rs::AccountsDb::lt_hash_account`):
//! blake3 over `lamports ‖ data ‖ executable ‖ owner ‖ pubkey` (data leaves
//! the small-buffer path above 200 bytes), folded into an order-independent
//! `LtHash` accumulator (`mix_in` is commutative wrapping addition). A
//! zero-lamport account hashes to the identity element
//! (`ZERO_LAMPORT_ACCOUNT_LT_HASH`) and never enters capitalization — the
//! bootstrap merge already refuses zero-lamport winners, so reaching that
//! branch is defensive parity, not an expected input.

use anyhow::{Context, anyhow};
use bm_store::{AccountsStore, BaseRecord};
use solana_account::ReadableAccount;
use solana_accounts_db::accounts_db::AccountsDb;
use solana_lattice_hash::lt_hash::LtHash;
use solana_pubkey::Pubkey;

use crate::manifest::ManifestSeed;

/// The serialized lt-hash element array (1024 u16s = 2048 bytes).
#[cfg(test)]
pub(super) type LtArray = [u16; LtHash::NUM_ELEMENTS];

/// Verified identity of the merged snapshot account image.
pub(super) struct ImageSummary {
    pub lt: LtHash,
    pub capitalization: u64,
    pub accounts_data_len: u64,
    pub winners: u64,
}

/// Zero-copy `ReadableAccount` adapter over one borrowed base winner so the
/// pinned native per-account hash runs directly on the mmap'd append-vec
/// bytes — no per-account copy.
struct WinnerRecord<'a> {
    lamports: u64,
    rent_epoch: u64,
    owner: Pubkey,
    executable: bool,
    data: &'a [u8],
}

impl ReadableAccount for WinnerRecord<'_> {
    fn lamports(&self) -> u64 {
        self.lamports
    }
    fn data(&self) -> &[u8] {
        self.data
    }
    fn owner(&self) -> &Pubkey {
        &self.owner
    }
    fn executable(&self) -> bool {
        self.executable
    }
    fn rent_epoch(&self) -> solana_clock::Epoch {
        self.rent_epoch
    }
}

/// Order-independent fold state over the winner set. Lamports and data
/// lengths accumulate in u128 with sticky overflow (`None`) so the store's
/// infallible fold callback stays total; the overflow surfaces as an error
/// in [`verify`].
#[derive(Clone)]
pub(super) struct ImageFold {
    lt: LtHash,
    lamports: Option<u128>,
    data_len: Option<u128>,
    winners: u64,
}

impl Default for ImageFold {
    fn default() -> Self {
        Self::new()
    }
}

impl ImageFold {
    pub(super) fn new() -> Self {
        Self {
            lt: LtHash::identity(),
            lamports: Some(0),
            data_len: Some(0),
            winners: 0,
        }
    }

    /// Fold one account exactly like the pinned native startup hash:
    /// `AccountsDb::lt_hash_account` (zero-lamports → identity element), with
    /// capitalization accounting that skips zero-lamport accounts (agave
    /// `calculate_capitalization_at_startup_from_index`). Data length and winner
    /// count include every supplied record, including zero-lamport records.
    pub(super) fn mix_account(
        &mut self,
        pubkey: &Pubkey,
        lamports: u64,
        rent_epoch: u64,
        owner: &Pubkey,
        executable: bool,
        data: &[u8],
    ) {
        if lamports != 0 {
            let record = WinnerRecord {
                lamports,
                rent_epoch,
                owner: *owner,
                executable,
                data,
            };
            let account_lt = AccountsDb::lt_hash_account(&record, pubkey);
            self.lt.mix_in(&account_lt.0);
            self.lamports = self
                .lamports
                .and_then(|sum| sum.checked_add(lamports as u128));
        }
        self.data_len = self
            .data_len
            .and_then(|sum| sum.checked_add(data.len() as u128));
        self.winners += 1;
    }

    fn mix_record(&mut self, rec: BaseRecord<'_>) {
        self.mix_account(
            &rec.pubkey,
            rec.lamports,
            rec.rent_epoch,
            &rec.owner,
            rec.executable,
            rec.data,
        );
    }

    /// Combine a per-append-vec partial. LtHash addition is commutative, so file
    /// order cannot affect the result.
    fn merge(&mut self, partial: ImageFold) {
        self.lt.mix_in(&partial.lt);
        self.lamports = match (self.lamports, partial.lamports) {
            (Some(a), Some(b)) => a.checked_add(b),
            _ => None,
        };
        self.data_len = match (self.data_len, partial.data_len) {
            (Some(a), Some(b)) => a.checked_add(b),
            _ => None,
        };
        self.winners += partial.winners;
    }

    #[cfg(test)]
    pub(super) fn lt_elements(&self) -> LtArray {
        self.lt.0
    }

    #[cfg(test)]
    pub(super) fn capitalization(&self) -> u64 {
        u64::try_from(self.lamports.expect("test fold cannot overflow")).expect("fits u64")
    }

    /// The archive-name identity this image's manifest would carry: the same
    /// `ManifestSeed::snapshot_hash()` computation (lt-hash checksum).
    #[cfg(test)]
    pub(super) fn snapshot_hash_for_name(&self) -> solana_hash::Hash {
        solana_hash::Hash::new_from_array(self.lt.checksum().0)
    }
}

/// Verify the store's merged base winners against the selected manifest seed:
/// full 2048-byte lt-hash equality (checksums logged base58 on mismatch, the
/// pinned `check_lt_hash` shape) and exact capitalization equality
/// (`SnapshotError::MismatchedCapitalization` shape). `accounts_data_len` is
/// logged only, never a gate.
pub(super) fn verify(store: &AccountsStore, seed: &ManifestSeed) -> anyhow::Result<ImageSummary> {
    let fold = store.fold_base_winners(
        ImageFold::new(),
        |acc, rec| acc.mix_record(rec),
        |acc, partial| acc.merge(partial),
    )?;
    let lamports = fold
        .lamports
        .ok_or_else(|| anyhow!("base-winner lamports overflowed u128 while folding"))?;
    let capitalization =
        u64::try_from(lamports).context("base-winner capitalization exceeds u64")?;
    let accounts_data_len = u64::try_from(
        fold.data_len
            .ok_or_else(|| anyhow!("base-winner data length overflowed u128 while folding"))?,
    )
    .context("base-winner accounts_data_len exceeds u64")?;
    let summary = ImageSummary {
        lt: fold.lt,
        capitalization,
        accounts_data_len,
        winners: fold.winners,
    };

    let expected = LtHash(seed.accounts_lt_hash.0);
    if summary.lt != expected {
        // Checksum Display is base58 — the pinned check_lt_hash log shape.
        let expected_checksum = expected.checksum();
        let calculated_checksum = summary.lt.checksum();
        tracing::error!(
            expected = %expected_checksum,
            calculated = %calculated_checksum,
            winners = summary.winners,
            "verifying snapshot account image failed: accounts lattice hashes do not match",
        );
        anyhow::bail!(
            "accounts lattice hash mismatch: expected checksum {expected_checksum}, \
             calculated checksum {calculated_checksum} over {} base winners",
            summary.winners,
        );
    }
    if summary.capitalization != seed.capitalization {
        anyhow::bail!(
            "snapshot capitalization mismatch: manifest (bank) capitalization {} does not \
             equal calculated {} from {} base winners",
            seed.capitalization,
            summary.capitalization,
            summary.winners,
        );
    }

    tracing::info!(
        slot = seed.bank_slot,
        winners = summary.winners,
        capitalization = summary.capitalization,
        accounts_data_len = summary.accounts_data_len,
        manifest_accounts_data_len = seed.accounts_data_len,
        "verified snapshot account image (lt-hash + capitalization)",
    );
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Plain-blake3 replication of the pinned `hash_account_helper` layout
    /// (accounts-db/src/accounts_db.rs): lamports LE, then data (hashed
    /// immediately when it exceeds the 200-byte small-buffer path), then
    /// executable, owner, pubkey — feeding `LtHash::with`.
    fn manual_lt_hash(
        lamports: u64,
        executable: bool,
        owner: &Pubkey,
        pubkey: &Pubkey,
        data: &[u8],
    ) -> LtHash {
        const DATA_SIZE: usize = 200; // stake accounts are 200 B
        let mut hasher = blake3::Hasher::new();
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&lamports.to_le_bytes());
        if data.len() > DATA_SIZE {
            hasher.update(&buffer);
            hasher.update(data);
            buffer.clear();
            buffer.push(executable as u8);
            buffer.extend_from_slice(owner.as_ref());
            buffer.extend_from_slice(pubkey.as_ref());
            hasher.update(&buffer);
        } else {
            buffer.extend_from_slice(data);
            buffer.push(executable as u8);
            buffer.extend_from_slice(owner.as_ref());
            buffer.extend_from_slice(pubkey.as_ref());
            hasher.update(&buffer);
        }
        LtHash::with(&hasher)
    }

    fn account(
        pubkey: Pubkey,
        lamports: u64,
        data: &[u8],
    ) -> (Pubkey, u64, u64, Pubkey, bool, &[u8]) {
        (
            pubkey,
            lamports,
            u64::MAX,
            Pubkey::new_from_array([9; 32]),
            true,
            data,
        )
    }

    /// Golden: the native per-account hash used by the fold equals an
    /// in-test plain blake3 over lamports ‖ data ‖ executable ‖ owner ‖
    /// pubkey, on both sides of the pinned 200-byte buffer split. A
    /// zero-lamport account folds to the identity element.
    #[test]
    fn per_account_hash_matches_plain_blake3() {
        for data_len in [0usize, 10, 199, 200, 201, 500] {
            let data = vec![0xA5; data_len];
            let pubkey = Pubkey::new_from_array([data_len as u8; 32]);
            let (pubkey, lamports, rent_epoch, owner, executable, data) =
                account(pubkey, 42, &data);
            let mut fold = ImageFold::new();
            fold.mix_account(&pubkey, lamports, rent_epoch, &owner, executable, data);
            assert_eq!(
                fold.lt,
                manual_lt_hash(lamports, executable, &owner, &pubkey, data),
                "data_len {data_len}"
            );
        }

        let (pubkey, _, rent_epoch, owner, executable, data) =
            account(Pubkey::new_unique(), 0, b"zero-lamport");
        let mut fold = ImageFold::new();
        fold.mix_account(&pubkey, 0, rent_epoch, &owner, executable, data);
        assert_eq!(fold.lt, LtHash::identity());
    }

    /// `mix_in` is commutative wrapping addition: folding the same winner set
    /// in different orders yields the identical accumulator and checksum.
    #[test]
    fn fold_is_order_independent() {
        // Deterministic per-index inputs (a fresh `new_unique()` owner inside
        // the fold helper would make each run fold DIFFERENT accounts).
        let accounts: Vec<(Pubkey, u64, Pubkey, bool, Vec<u8>)> = (0..64)
            .map(|i| {
                let mut key = [0u8; 32];
                key[..8].copy_from_slice(&(i as u64).to_be_bytes());
                let mut owner = [0u8; 32];
                owner[..4].copy_from_slice(&(i as u32).to_be_bytes());
                (
                    Pubkey::new_from_array(key),
                    i as u64 * 1_000_000_007 + 1,
                    Pubkey::new_from_array(owner),
                    i % 3 == 0,
                    vec![(i % 251) as u8; (i % 37) as usize],
                )
            })
            .collect();
        let fold = |order: &[usize]| {
            let mut acc = ImageFold::new();
            for &i in order {
                let (pubkey, lamports, owner, executable, data) = &accounts[i];
                acc.mix_account(pubkey, *lamports, 0, owner, *executable, data);
            }
            acc
        };
        let ascending = fold(&(0..64).collect::<Vec<_>>());
        let mut shuffled: Vec<usize> = (0..64).collect();
        shuffled.reverse();
        shuffled.rotate_left(17);
        let rotated = fold(&shuffled);
        assert_eq!(ascending.lt, rotated.lt);
        assert_eq!(ascending.lt.checksum(), rotated.lt.checksum());
        assert_eq!(ascending.capitalization(), rotated.capitalization());
    }
}
