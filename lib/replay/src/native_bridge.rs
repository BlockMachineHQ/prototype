//! Exact native frozen-bank serving adapter. Selection/publication policy stays
//! with the caller; this does not capture root writes for account fanout.

use std::sync::Arc;

use bm_bridge::{
    AccountReadError, BankAccountReader, BankBlockhash, BankError, BankIdentity, BankSnapshot,
    BridgeAccount,
};
use solana_account::ReadableAccount;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_runtime::bank::FrozenExternalAccountPin;

use crate::native_driver::NativeBankProjection;

struct NativeAccountReader(FrozenExternalAccountPin);

impl BankAccountReader for NativeAccountReader {
    fn get(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        self.0
            .load(&Pubkey::new_from_array(*pubkey))
            .map(|value| {
                value.map(|(account, _modified_slot)| BridgeAccount {
                    lamports: account.lamports(),
                    rent_epoch: account.rent_epoch(),
                    owner: account.owner().to_bytes(),
                    executable: account.executable(),
                    data: account.data().to_vec(),
                })
            })
            .map_err(|error| AccountReadError::Store(error.to_string()))
    }
}

/// Consume one driver projection into a serving pin. Native BankId/block ID
/// remain replay identities; the bridge identity is the computed bank hash.
/// Recency retains native Bank resources, accounts use only the external pin.
pub fn bank_snapshot(projection: NativeBankProjection) -> Result<Arc<BankSnapshot>, BankError> {
    let latest = BankBlockhash {
        hash: projection.last_blockhash.to_bytes(),
        last_valid_block_height: projection
            .recency
            .last_valid_block_height(&projection.last_blockhash)
            .ok_or(BankError::Invalid(
                "native bank has no latest blockhash validity",
            ))?,
    };
    let recency = projection.recency;
    Ok(Arc::new(BankSnapshot::new_with_blockhash_validity(
        BankIdentity {
            slot: projection.bank.slot,
            bank_hash: projection.bank.hash.to_bytes(),
        },
        (projection.bank.slot != 0).then_some(projection.parent_slot),
        projection.block_height,
        projection.capitalization,
        latest,
        move |hash| recency.is_blockhash_valid(&Hash::new_from_array(*hash)),
        Arc::new(NativeAccountReader(projection.accounts)),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_native_store::View;
    use solana_account::{Account, AccountSharedData};
    use solana_accounts_db::partitioned_rewards::PartitionedEpochRewardsConfig;
    use solana_runtime::{bank::Bank, bank_forks::BankForks, genesis_utils::create_genesis_config};
    use solana_signer::Signer;

    #[test]
    fn driver_projects_external_root_and_refuses_wrong_lifetime() {
        use crate::native_driver::{NativeDriver, NativeDriverError, NativeDriverLimits};
        use std::num::NonZeroUsize;

        let dir = tempfile::tempdir().unwrap();
        let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
            1_000_000_000,
            &Pubkey::new_unique(),
            1_000_000_000,
        );
        genesis
            .genesis_config
            .accounts
            .remove(&agave_feature_set::alpenglow::id());
        let view = View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap();
        let root = Bank::new_from_genesis_with_external_backend(
            &genesis.genesis_config,
            Arc::default(),
            view,
            PartitionedEpochRewardsConfig::default(),
        );
        root.set_block_id(Some(Hash::new_unique()));
        root.freeze();
        let cap = NonZeroUsize::new(1024).unwrap();
        let driver = NativeDriver::new(
            root,
            solana_ledger::blockstore::Blockstore::open(&dir.path().join("ledger")).unwrap(),
            NativeDriverLimits {
                banks: cap,
                slot_bytes: cap,
                ledger_payload_bytes: cap,
                vote_channel: cap,
                vote_transactions: cap,
                epoch_contexts: cap,
            },
        )
        .unwrap();
        let identity = driver.root().unwrap();
        let snapshot = bank_snapshot(driver.project_bank(identity).unwrap()).unwrap();
        let mut wrong = identity;
        wrong.hash = Hash::new_unique();
        assert!(matches!(
            driver.project_bank(wrong),
            Err(NativeDriverError::Identity)
        ));
        drop(driver);
        assert!(snapshot.is_blockhash_valid(&snapshot.latest_blockhash().hash));
        assert!(
            snapshot
                .account(&genesis.mint_keypair.pubkey().to_bytes())
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn external_pin_metadata_recency_and_root_retention() {
        let dir = tempfile::tempdir().unwrap();
        let genesis = create_genesis_config(1_000_000_000);
        let view = View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap();
        let root = Bank::new_from_genesis_with_external_backend(
            &genesis.genesis_config,
            Arc::default(),
            view.clone(),
            PartitionedEpochRewardsConfig::default(),
        );
        let key = Pubkey::new_unique();
        let deleted = Pubkey::new_unique();
        let value = AccountSharedData::from(Account {
            lamports: 2_000_000,
            data: vec![1, 2, 3],
            owner: Pubkey::new_unique(),
            executable: true,
            rent_epoch: 42,
        });
        root.store_account(&key, &value);
        root.store_account(&deleted, &value);
        root.set_block_id(Some(Hash::new_unique()));
        root.freeze();
        let forks = BankForks::new_rw_arc(root);
        let root = forks.read().unwrap().get(0).unwrap().clone();
        let old_hash = root.last_blockhash();
        let old = bank_snapshot(NativeBankProjection::from_frozen(root.clone()).unwrap()).unwrap();
        assert_eq!(old.parent_slot(), None);
        assert_eq!(old.identity().bank_hash, root.hash().to_bytes());
        assert_eq!(old.capitalization(), root.capitalization());
        assert_eq!(old.block_height(), root.block_height());
        assert_eq!(
            old.latest_blockhash().last_valid_block_height,
            root.get_blockhash_last_valid_block_height(&old_hash)
                .unwrap()
        );
        let got = old.account(&key.to_bytes()).unwrap().unwrap();
        assert_eq!(
            got,
            BridgeAccount {
                lamports: value.lamports(),
                data: value.data().to_vec(),
                owner: value.owner().to_bytes(),
                executable: true,
                rent_epoch: 42
            }
        );
        assert!(
            old.account(&Pubkey::new_unique().to_bytes())
                .unwrap()
                .is_none()
        );

        // A skipped slot is not a blockhash age. Populate real native recency
        // until the ancestor hash expires in the child, but never in the old pin.
        let child = Bank::new_from_parent(root.clone(), *root.leader(), 500);
        child.store_account(
            &key,
            &AccountSharedData::new(3_000_000, 0, &Pubkey::default()),
        );
        child.store_account(&deleted, &AccountSharedData::default());
        for _ in 0..160 {
            child.register_unique_recent_blockhash_for_test();
        }
        child.set_block_id(Some(Hash::new_unique()));
        child.freeze();
        forks.write().unwrap().insert(child);
        let child = forks.read().unwrap().get(500).unwrap().clone();
        let current =
            bank_snapshot(NativeBankProjection::from_frozen(child.clone()).unwrap()).unwrap();
        assert_eq!(current.parent_slot(), Some(0));
        assert_eq!(current.block_height(), child.block_height());
        for hash in [old_hash, child.last_blockhash(), Hash::new_unique()] {
            assert_eq!(
                current.is_blockhash_valid(&hash.to_bytes()),
                child.is_blockhash_valid(&hash)
            );
            assert_eq!(
                old.is_blockhash_valid(&hash.to_bytes()),
                root.is_blockhash_valid(&hash)
            );
        }
        assert!(!current.is_blockhash_valid(&old_hash.to_bytes()));
        assert!(old.is_blockhash_valid(&old_hash.to_bytes()));
        drop(forks.write().unwrap().set_root(500, None, None));
        drop(child);
        drop(root);
        drop(forks);
        assert_eq!(
            view.durable_load(&key).unwrap().unwrap().0.lamports(),
            3_000_000
        );
        assert_eq!(old.account(&key.to_bytes()).unwrap().unwrap(), got);
        assert!(old.account(&deleted.to_bytes()).unwrap().is_some());
        assert_eq!(
            current.account(&key.to_bytes()).unwrap().unwrap().lamports,
            3_000_000
        );
        assert!(current.account(&deleted.to_bytes()).unwrap().is_none());
        assert!(old.is_blockhash_valid(&old_hash.to_bytes()));
    }
}
