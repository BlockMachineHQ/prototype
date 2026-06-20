use std::sync::Arc;

use agave_feature_set::FeatureSet;
use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_precompile_error::PrecompileError;
use solana_pubkey::Pubkey;
use solana_svm_callback::{AccountState, InvokeContextCallback, TransactionProcessingCallback};

use crate::overlay::OverlayStore;

pub struct StoreCallback {
    pub store: Arc<OverlayStore>,
    /// Real active feature set at the replay slot. Required so precompile
    /// recognition + verification gate on the same features agave's bank does
    /// (e.g. `enable_secp256r1_precompile`). Shared so cloning per slot is cheap.
    pub feature_set: Arc<FeatureSet>,
}

impl InvokeContextCallback for StoreCallback {
    /// Mirror agave `Bank::is_precompile` (runtime/src/bank.rs): a program id is
    /// a precompile iff it matches an enabled precompile gate. Without this the
    /// SVM treats an Ed25519/Secp256k1/Secp256r1 instruction as a normal program
    /// call, fails to load it, and the whole tx degrades to fees-only — diverging
    /// from the cluster on any tx that uses a precompile.
    fn is_precompile(&self, program_id: &Pubkey) -> bool {
        agave_precompiles::is_precompile(program_id, |feature_id: &Pubkey| {
            self.feature_set.is_active(feature_id)
        })
    }

    /// Mirror agave `Bank::process_precompile`: run the precompile's native
    /// verification over the instruction data set, gated by the active features.
    fn process_precompile(
        &self,
        program_id: &Pubkey,
        data: &[u8],
        instruction_datas: Vec<&[u8]>,
    ) -> Result<(), PrecompileError> {
        if let Some(precompile) =
            agave_precompiles::get_precompile(program_id, |feature_id: &Pubkey| {
                self.feature_set.is_active(feature_id)
            })
        {
            precompile.verify(data, &instruction_datas, &self.feature_set)
        } else {
            Err(PrecompileError::InvalidPublicKey)
        }
    }
}

impl TransactionProcessingCallback for StoreCallback {
    fn get_account_shared_data(&self, pubkey: &Pubkey) -> Option<(AccountSharedData, Slot)> {
        let entry = self.store.get(pubkey).ok()??;
        Some((entry.account, entry.slot))
    }

    fn inspect_account(&self, _address: &Pubkey, _account_state: AccountState, _is_writable: bool) {
    }
}
