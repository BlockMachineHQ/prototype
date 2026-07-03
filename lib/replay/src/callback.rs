use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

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
    /// Phase 0 instrumentation: nanoseconds + call count spent in the store load
    /// path (`OverlayStore::get`) servicing the SVM's account loads for one entry.
    /// Read back by `execute_entry` after `load_and_execute` to split `svm_ns`
    /// into load-vs-execute — the hinge for sizing the W2 read cache. One
    /// callback per entry per thread, so `Relaxed` is uncontended.
    pub load_ns: AtomicU64,
    pub load_count: AtomicU64,
}

impl StoreCallback {
    pub fn new(store: Arc<OverlayStore>, feature_set: Arc<FeatureSet>) -> Self {
        Self {
            store,
            feature_set,
            load_ns: AtomicU64::new(0),
            load_count: AtomicU64::new(0),
        }
    }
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
        let start = Instant::now();
        let loaded = self.store.get(pubkey);
        self.load_ns.fetch_add(
            start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        self.load_count.fetch_add(1, Ordering::Relaxed);
        // A StoreError on the SVM load path is FATAL — masking it as `None`
        // would feed replay a phantom-absent account and silently diverge.
        // Panic; the feed's catch_unwind converts it to a fatal halt.
        let entry = loaded
            .unwrap_or_else(|e| panic!("fatal store error loading account {pubkey}: {e}"))?;
        Some((entry.account, entry.slot))
    }

    fn inspect_account(&self, _address: &Pubkey, _account_state: AccountState, _is_writable: bool) {
    }
}
