use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use agave_feature_set::FeatureSet;
use bm_epoch::EpochStakeContext;
use bm_replay::ports::{AccountReader, ReplayStateError, VersionedAccount, WritablePrestate};
use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_precompile_error::PrecompileError;
use solana_pubkey::Pubkey;
use solana_svm_callback::{AccountState, InvokeContextCallback, TransactionProcessingCallback};

/// Bridges a generic replay account view into Agave's infallible callbacks.
///
/// The callback traits cannot return reader errors. The first exact error is
/// retained and checked by the outer executor before any SVM result is accepted.
pub(crate) struct ReaderCallback<'a, A: AccountReader> {
    reader: &'a A,
    feature_set: Arc<FeatureSet>,
    svm_stakes: Arc<EpochStakeContext>,
    reader_error: Arc<Mutex<Option<ReplayStateError>>>,
    loaded_versions: Mutex<HashMap<Pubkey, VersionedAccount>>,
    initial_states: Mutex<HashMap<Pubkey, Option<VersionedAccount>>>,
    load_stats: Mutex<(u64, u64)>,
}

impl<'a, A: AccountReader> ReaderCallback<'a, A> {
    pub(crate) fn new(
        reader: &'a A,
        feature_set: Arc<FeatureSet>,
        svm_stakes: Arc<EpochStakeContext>,
        reader_error: Arc<Mutex<Option<ReplayStateError>>>,
    ) -> Self {
        Self {
            reader,
            feature_set,
            svm_stakes,
            reader_error,
            loaded_versions: Mutex::new(HashMap::new()),
            initial_states: Mutex::new(HashMap::new()),
            load_stats: Mutex::new((0, 0)),
        }
    }

    pub(crate) fn take_initial_states(&self) -> Vec<WritablePrestate> {
        let mut states: Vec<_> = std::mem::take(&mut *self.initial_states.lock().unwrap())
            .into_iter()
            .map(|(pubkey, account)| WritablePrestate { pubkey, account })
            .collect();
        states.sort_unstable_by_key(|state| state.pubkey);
        states
    }

    pub(crate) fn load_stats(&self) -> (u64, u64) {
        *self.load_stats.lock().unwrap()
    }

    fn latch_error(&self, error: ReplayStateError) {
        let mut first = self.reader_error.lock().unwrap();
        if first.is_none() {
            *first = Some(error);
        }
    }
}

impl<A: AccountReader> InvokeContextCallback for ReaderCallback<'_, A> {
    fn get_epoch_stake(&self) -> u64 {
        self.svm_stakes.total_stake().get()
    }

    fn get_epoch_stake_for_vote_account(&self, vote_address: &Pubkey) -> u64 {
        self.svm_stakes
            .stakes()
            .get(vote_address)
            .copied()
            .unwrap_or(0)
    }

    fn is_precompile(&self, program_id: &Pubkey) -> bool {
        agave_precompiles::is_precompile(program_id, |feature_id| {
            self.feature_set.is_active(feature_id)
        })
    }

    fn process_precompile(
        &self,
        program_id: &Pubkey,
        data: &[u8],
        instruction_datas: Vec<&[u8]>,
    ) -> Result<(), PrecompileError> {
        let Some(precompile) = agave_precompiles::get_precompile(program_id, |feature_id| {
            self.feature_set.is_active(feature_id)
        }) else {
            return Err(PrecompileError::InvalidPublicKey);
        };
        precompile.verify(data, &instruction_datas, &self.feature_set)
    }
}

impl<A: AccountReader> TransactionProcessingCallback for ReaderCallback<'_, A> {
    fn get_account_shared_data(&self, pubkey: &Pubkey) -> Option<(AccountSharedData, Slot)> {
        let start = Instant::now();
        let result = self.reader.load_account(pubkey);
        let elapsed = start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let mut stats = self.load_stats.lock().unwrap();
        stats.0 = stats.0.saturating_add(elapsed);
        stats.1 = stats.1.saturating_add(1);
        drop(stats);

        match result {
            Ok(Some(versioned)) => {
                self.loaded_versions
                    .lock()
                    .unwrap()
                    .insert(*pubkey, versioned.clone());
                Some((versioned.account, versioned.modified_slot))
            }
            Ok(None) => None,
            Err(error) => {
                self.latch_error(error);
                None
            }
        }
    }

    fn inspect_account(&self, address: &Pubkey, account_state: AccountState, is_writable: bool) {
        if !is_writable {
            return;
        }
        self.initial_states
            .lock()
            .unwrap()
            .entry(*address)
            .or_insert_with(|| match account_state {
                AccountState::Dead => None,
                AccountState::Alive(_account) => Some(
                    self.loaded_versions
                        .lock()
                        .unwrap()
                        .get(address)
                        .cloned()
                        .expect("writable live account must have been loaded through the callback"),
                ),
            });
    }
}
