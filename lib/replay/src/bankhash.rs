//! Bank-hash assembly and account hashing based on Agave pinned in Cargo.toml.
//!
//! At this pin the account-state contribution is the **accounts lattice hash** (the
//! older Merkle accounts-delta-hash is gone). The lattice hash is homomorphic,
//! so the cumulative hash over the *entire* account state is maintained with a
//! single 2 KiB accumulator: each modified account mixes its pre-image out and
//! its post-image in. The accumulator is seeded once from the snapshot
//! manifest's `accounts_lt_hash` (`bm_snapshot::ManifestSeed`). Snapshot
//! admission separately verifies the full winner image before replay.
//!
//! References at the Cargo pin (whole-runtime acceptance remains in STATUS.md):
//! - `runtime/src/bank.rs::hash_internal_state`
//! - `accounts-db/src/accounts_db.rs::{lt_hash_account, hash_account_helper}`

use solana_account::ReadableAccount;
use solana_accounts_db::accounts_db::AccountsDb;
use solana_hard_forks::HardForks;
use solana_hash::Hash;
use solana_lattice_hash::lt_hash::LtHash;
use solana_pubkey::Pubkey;

/// Per-account lattice hash, matching agave's `AccountsDb::lt_hash_account`.
///
/// A zero-lamport account hashes to the lattice identity (it contributes
/// nothing to the cumulative hash). Otherwise the blake3 input is, in order,
/// `lamports (LE) ‖ data ‖ executable (u8) ‖ owner ‖ pubkey`. `rent_epoch` is
/// deliberately absent — agave does not hash it, so bm storing it as 0 is fine.
pub fn account_lt_hash(pubkey: &Pubkey, account: &impl ReadableAccount) -> LtHash {
    AccountsDb::lt_hash_account(account, pubkey).0
}

/// Cumulative accounts lattice hash, maintained incrementally across slots.
#[derive(Clone)]
pub struct AccountsLtHash(LtHash);

impl AccountsLtHash {
    /// Seed from the snapshot manifest's frozen lattice hash. The raw `[u16;
    /// 1024]` is `bm_snapshot::AccountsLtHashSeed.0`.
    pub fn from_seed(seed: [u16; LtHash::NUM_ELEMENTS]) -> Self {
        Self(LtHash(seed))
    }

    /// Apply one account's change for the current slot. `old`/`new` are the
    /// pre/post states; pass `None` for an account that did not previously
    /// exist (creation) or no longer exists (deletion). A `None`, zero-lamport,
    /// or default account contributes the identity element, so the three cases
    /// fall out naturally: create = mix_in(new), delete = mix_out(old),
    /// update = mix_out(old) + mix_in(new).
    pub fn apply<A: ReadableAccount>(&mut self, pubkey: &Pubkey, old: Option<&A>, new: Option<&A>) {
        if let Some(old) = old {
            self.0.mix_out(&account_lt_hash(pubkey, old));
        }
        if let Some(new) = new {
            self.0.mix_in(&account_lt_hash(pubkey, new));
        }
    }

    /// Fold one slot's already-computed net delta lattice hash into the
    /// cumulative accumulator. bm computes it in `ReplayDriver::mix_slot_delta`;
    /// pinned Agave enqueues async updates and joins them in
    /// `Bank::finish_accounts_lt_hash_updates` (runtime/src/bank/accounts_lt_hash.rs).
    /// Wrapping-add permits regrouping the same contributions; it does not prove
    /// that bm's first-seen capture supplies the same inputs as the native flow.
    pub fn mix_in_delta(&mut self, delta: &LtHash) {
        self.0.mix_in(delta);
    }

    /// The 2048-byte little-endian serialization the bank hash mixes in
    /// (agave casts the `[u16; 1024]` via bytemuck on LE platforms).
    fn lt_bytes(&self) -> [u8; LtHash::NUM_ELEMENTS * 2] {
        let mut bytes = [0u8; LtHash::NUM_ELEMENTS * 2];
        for (i, v) in self.0.0.iter().enumerate() {
            bytes[i * 2..i * 2 + 2].copy_from_slice(&v.to_le_bytes());
        }
        bytes
    }

    /// Serialize the accumulator for the resume checkpoint — the same 2048-byte
    /// little-endian form `lt_bytes` produces. Round-trips with `from_bytes`.
    pub fn to_bytes(&self) -> [u8; LtHash::NUM_ELEMENTS * 2] {
        self.lt_bytes()
    }

    /// Reconstruct the accumulator from a persisted checkpoint blob (the inverse
    /// of `to_bytes`). Panics on a wrong-length blob — a corrupt checkpoint is a
    /// hard error, not something to silently default past (fidelity discipline).
    pub fn from_bytes(bytes: &[u8]) -> Self {
        assert_eq!(
            bytes.len(),
            LtHash::NUM_ELEMENTS * 2,
            "lt_hash checkpoint blob must be {} bytes",
            LtHash::NUM_ELEMENTS * 2
        );
        let mut seed = [0u16; LtHash::NUM_ELEMENTS];
        for (i, v) in seed.iter_mut().enumerate() {
            *v = u16::from_le_bytes([bytes[i * 2], bytes[i * 2 + 1]]);
        }
        Self(LtHash(seed))
    }

    /// blake3 checksum of the lattice hash (mainly for logging / parity with
    /// agave's `accounts_lt_hash checksum` line).
    pub fn checksum(&self) -> [u8; 32] {
        self.0.checksum().0
    }
}

/// Assemble the slot's bank hash, matching `Bank::hash_internal_state`.
///
/// `hash = sha256(parent_hash ‖ signature_count_le ‖ last_blockhash)`, then
/// `hash = sha256(hash ‖ accounts_lt_hash_bytes)`, then (only when one or more
/// registered forks lie in `(parent_slot, slot]`) `hash = sha256(hash ‖
/// fork_count_le)`. Source: pinned `Bank::hash_internal_state` in runtime/src/bank.rs.
pub fn bank_hash(
    parent_hash: &Hash,
    signature_count: u64,
    last_blockhash: &Hash,
    accounts_lt_hash: &AccountsLtHash,
    hard_forks: &HardForks,
    slot: u64,
    parent_slot: u64,
) -> Hash {
    let stage1 = sha256v(&[
        parent_hash.as_ref(),
        &signature_count.to_le_bytes(),
        last_blockhash.as_ref(),
    ]);
    let mut hash = sha256v(&[stage1.as_ref(), &accounts_lt_hash.lt_bytes()]);
    if let Some(buf) = hard_forks.get_hash_data(slot, parent_slot) {
        hash = sha256v(&[hash.as_ref(), &buf]);
    }
    hash
}

fn sha256v(slices: &[&[u8]]) -> Hash {
    // Bridge by bytes in case solana-sha256-hasher's `Hash` ever resolves to a
    // different solana-hash version than ours; the 32-byte digest is invariant.
    Hash::new_from_array(solana_sha256_hasher::hashv(slices).to_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::{AccountSharedData, WritableAccount};

    // agave lattice-hash golden vectors (lt_hash/src/lt_hash.rs test_hello_world)
    // — proves LtHash::with + checksum behave identically in our dep tree.
    #[test]
    fn lt_hash_hello_checksum_matches_agave() {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"hello");
        let checksum = LtHash::with(&hasher).checksum();
        assert_eq!(
            checksum.0,
            [
                79, 156, 26, 184, 156, 205, 94, 208, 182, 235, 33, 147, 111, 153, 229, 152, 207,
                133, 75, 109, 182, 198, 119, 61, 11, 81, 41, 70, 24, 87, 100, 85,
            ]
        );
    }

    #[test]
    fn zero_lamport_account_is_identity() {
        let acct = AccountSharedData::default();
        assert_eq!(
            account_lt_hash(&Pubkey::new_unique(), &acct),
            LtHash::identity()
        );
    }

    #[test]
    fn native_account_hash_preserves_preimage_across_buffer_boundary() {
        let pubkey = Pubkey::new_from_array([0x12; 32]);
        let owner = Pubkey::new_from_array([0x34; 32]);
        // Native hashing buffers data up to 200 bytes; larger data is streamed.
        for data_size in [0, 165, 200, 201, 4096] {
            for executable in [false, true] {
                let mut account = AccountSharedData::new(0x0102030405060708, 0, &owner);
                account.set_data_from_slice(&vec![0x56; data_size]);
                account.set_executable(executable);
                let mut preimage = account.lamports().to_le_bytes().to_vec();
                preimage.extend_from_slice(account.data());
                preimage.push(u8::from(executable));
                preimage.extend_from_slice(owner.as_ref());
                preimage.extend_from_slice(pubkey.as_ref());
                let expected = LtHash::with(blake3::Hasher::new().update(&preimage));
                assert_eq!(account_lt_hash(&pubkey, &account), expected);
                account.set_rent_epoch(u64::MAX);
                assert_eq!(account_lt_hash(&pubkey, &account), expected);
                account.set_lamports(0);
                assert_eq!(account_lt_hash(&pubkey, &account), LtHash::identity());
            }
        }
    }

    // Homomorphism: creating then deleting an account returns the accumulator to
    // its seed, and an update equals delete-old + create-new.
    #[test]
    fn apply_is_invertible_and_order_independent() {
        let seed = [0x1234u16; LtHash::NUM_ELEMENTS];
        let pk = Pubkey::new_unique();
        let mut a = AccountSharedData::default();
        a.set_lamports(100);
        a.set_data_from_slice(&[1, 2, 3]);

        // create then delete == identity transform
        let mut acc = AccountsLtHash::from_seed(seed);
        acc.apply(&pk, None, Some(&a));
        acc.apply(&pk, Some(&a), None);
        assert_eq!(acc.checksum(), AccountsLtHash::from_seed(seed).checksum());

        // update (old->new) == mix_out(old) then mix_in(new), regardless of how
        // we decompose it
        let mut b = a.clone();
        b.set_lamports(250);
        let mut one_step = AccountsLtHash::from_seed(seed);
        one_step.apply(&pk, Some(&a), Some(&b));
        let mut two_step = AccountsLtHash::from_seed(seed);
        two_step.apply(&pk, Some(&a), None);
        two_step.apply(&pk, None, Some(&b));
        assert_eq!(one_step.checksum(), two_step.checksum());
    }

    #[test]
    fn lt_hash_bytes_round_trip() {
        // A non-trivial accumulator (seed + an account mix) must survive
        // to_bytes → from_bytes byte-identically, so a resumed driver reproduces
        // the same bank hashes as an uninterrupted run.
        let mut acc = AccountsLtHash::from_seed([0xABCDu16; LtHash::NUM_ELEMENTS]);
        let pk = Pubkey::new_unique();
        let mut a = AccountSharedData::default();
        a.set_lamports(123);
        a.set_data_from_slice(&[9, 8, 7, 6]);
        acc.apply(&pk, None, Some(&a));

        let bytes = acc.to_bytes();
        let restored = AccountsLtHash::from_bytes(&bytes);
        assert_eq!(acc.checksum(), restored.checksum());
        assert_eq!(bytes, restored.to_bytes());
    }

    #[test]
    fn bank_hash_is_deterministic() {
        let acc = AccountsLtHash::from_seed([7u16; LtHash::NUM_ELEMENTS]);
        let parent = Hash::new_unique();
        let blockhash = Hash::new_unique();
        let hard_forks = HardForks::default();
        let h1 = bank_hash(&parent, 42, &blockhash, &acc, &hard_forks, 9, 8);
        let h2 = bank_hash(&parent, 42, &blockhash, &acc, &hard_forks, 9, 8);
        assert_eq!(h1, h2);
        // signature_count is part of the preimage
        assert_ne!(
            h1,
            bank_hash(&parent, 43, &blockhash, &acc, &hard_forks, 9, 8)
        );
    }

    #[test]
    fn bank_hash_mixes_hard_fork_registration_count_once() {
        let acc = AccountsLtHash::from_seed([7u16; LtHash::NUM_ELEMENTS]);
        let parent = Hash::new_unique();
        let blockhash = Hash::new_unique();
        let without = bank_hash(&parent, 42, &blockhash, &acc, &HardForks::default(), 10, 9);
        let mut hard_forks = HardForks::default();
        hard_forks.register(10);
        hard_forks.register(10);
        let at_fork = bank_hash(&parent, 42, &blockhash, &acc, &hard_forks, 10, 9);
        assert_ne!(at_fork, without);
        assert_eq!(
            at_fork,
            sha256v(&[without.as_ref(), &2u64.to_le_bytes()]),
            "duplicate hard-fork registrations mix their count"
        );
        assert_eq!(
            bank_hash(&parent, 42, &blockhash, &acc, &hard_forks, 11, 10),
            without,
            "the fork count is not mixed again once the parent crossed it"
        );
    }
}
