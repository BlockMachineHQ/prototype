//! Fixture-only, explicit transfer proof from an independent frozen native AccountsDb
//! Bank. BM files are a distinct representation, NOT the serialized snapshot's
//! native storage inventory. This proof is captured before writing/perturbing BM
//! acquisition output and is never reconstructed from that output's registry.
use super::*;
use bm_store::{BaseRecord, StoreError};
use solana_runtime::bank::Bank;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TransferFileIdentity {
    pub slot: Slot,
    /// Conversion-owned file id, not a native AccountsDb storage id.
    pub id: u64,
}

pub struct SnapshotTransferProof {
    pub(crate) files: Vec<TransferFileIdentity>,
    accounts: BTreeMap<Pubkey, (AccountSharedData, Slot)>,
    pub(crate) image: solana_accounts_db::external_backend::VerifiedSnapshotImage,
}

impl SnapshotTransferProof {
    /// Trusted finite acquisition boundary. Scan an independent frozen native
    /// Bank (never an external backend), including native-selected modification
    /// slots. `files` is the independently planned conversion inventory. Account
    /// capture is explicitly budgeted; this caller-owned proof is not retained
    /// in View and is not an all-accounts adapter anchor map.
    pub fn capture_native(
        bank: &Bank,
        files: Vec<TransferFileIdentity>,
        budget: usize,
    ) -> BackendResult<Self> {
        if !bank.is_frozen() || bank.slot() == 0 || bank.frozen_external_account_pin().is_some() {
            return Err("source proof requires an independent frozen nonzero native Bank".into());
        }
        if files.is_empty()
            || files.windows(2).any(|pair| pair[0] >= pair[1])
            || files.iter().any(|file| file.slot > bank.slot())
        {
            return Err("invalid independently planned conversion inventory".into());
        }
        let mut used = files
            .len()
            .checked_mul(std::mem::size_of::<TransferFileIdentity>())
            .ok_or("proof budget overflow")?;
        if used > budget {
            return Err("source proof budget exhausted".into());
        }
        let mut accounts = BTreeMap::new();
        let mut invalid = false;
        bank.scan_all_accounts(|value| {
            let Some((key, account, slot)) = value else {
                return;
            };
            if invalid || account.lamports() == 0 {
                return;
            }
            let Some(next) = used
                .checked_add(ENTRY_BYTES)
                .and_then(|n| n.checked_add(account.data().len()))
            else {
                invalid = true;
                return;
            };
            if next > budget || account.data().len() > MAX_ACCOUNT_DATA || slot > bank.slot() {
                invalid = true;
                return;
            }
            used = next;
            if accounts.insert(*key, (account, slot)).is_some() {
                invalid = true;
            }
        })
        .map_err(|error| format!("native source scan: {error:?}"))?;
        if invalid {
            return Err("invalid native source or source proof budget exhausted".into());
        }
        let mut hash = solana_lattice_hash::lt_hash::LtHash::identity();
        let mut cap = 0u64;
        let mut len = 0u64;
        for (key, (account, _)) in &accounts {
            hash.mix_in(
                &solana_accounts_db::accounts_db::AccountsDb::lt_hash_account(account, key).0,
            );
            cap = cap
                .checked_add(account.lamports())
                .ok_or("source cap overflow")?;
            len = len
                .checked_add(account.data().len() as u64)
                .ok_or("source size overflow")?;
        }
        if cap != bank.capitalization()
            || len != bank.load_accounts_data_size()
            || hash.checksum().0 != bank.get_snapshot_hash().0.to_bytes()
        {
            return Err("native source scan does not match frozen snapshot metadata".into());
        }
        Ok(Self {
            files,
            accounts,
            image: solana_accounts_db::external_backend::VerifiedSnapshotImage {
                slot: bank.slot(),
                bank_hash: bank.hash(),
                accounts_lt_hash: solana_accounts_db::accounts_hash::AccountsLtHash(hash),
                capitalization: cap,
                accounts_data_len: len,
            },
        })
    }

    pub(crate) fn len(&self) -> u64 {
        self.accounts.len() as u64
    }

    pub(crate) fn check(&self, record: &BaseRecord<'_>, slot: Slot) -> bm_store::Result<()> {
        let expected = self.accounts.get(&record.pubkey);
        if !expected.is_some_and(|(account, source_slot)| {
            slot == *source_slot
                && account.lamports() == record.lamports
                && account.data() == record.data
                && account.owner() == &record.owner
                && account.executable() == record.executable
                && account.rent_epoch() == record.rent_epoch
        }) {
            return Err(StoreError::Corrupt(
                "winner differs from independent native source account/modification slot".into(),
            ));
        }
        Ok(())
    }
}
