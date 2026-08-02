use std::{convert::Infallible, sync::Mutex};

use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;

use crate::ports::{
    AccountReader, EntryEffects, EntryLockFootprint, EpochExecutionConfig, ExecuteEntry,
    ExecutorError, PrepareEntry, PreparedEntry, ProgramDeployment, SlotExecutionConfig,
    TransactionExecutor,
};

#[derive(Clone, Copy, Default)]
struct Lineage {
    epoch: u64,
    slot: u64,
}

#[derive(Default)]
struct State {
    installed: Lineage,
    child: Option<Lineage>,
    install_count: usize,
}

pub(crate) struct TestExecutor {
    state: Mutex<State>,
    execute_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Default for TestExecutor {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            execute_hook: Mutex::new(None),
        }
    }
}

impl TestExecutor {
    pub(crate) fn installed_lineage(&self) -> (u64, u64) {
        let installed = self.state.lock().unwrap().installed;
        (installed.epoch, installed.slot)
    }

    pub(crate) fn install_count(&self) -> usize {
        self.state.lock().unwrap().install_count
    }

    pub(crate) fn has_child(&self) -> bool {
        self.state.lock().unwrap().child.is_some()
    }

    pub(crate) fn set_execute_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.execute_hook.lock().unwrap() = Some(Box::new(hook));
    }
}

pub(crate) struct TestPreparedEntry {
    transaction_count: usize,
    locks: EntryLockFootprint,
}

impl PreparedEntry for TestPreparedEntry {
    type SignatureVerificationError = Infallible;

    fn lock_footprint(&self) -> &EntryLockFootprint {
        &self.locks
    }

    fn transaction_count(&self) -> usize {
        self.transaction_count
    }

    fn verify_signatures(&self) -> Result<(), Self::SignatureVerificationError> {
        Ok(())
    }
}

impl TransactionExecutor for TestExecutor {
    type Transaction = VersionedTransaction;
    type PreparedEntry = TestPreparedEntry;
    type Error = Infallible;

    fn configure_epoch(&self, config: &EpochExecutionConfig) -> Result<(), Self::Error> {
        self.state.lock().unwrap().installed.epoch = config.epoch();
        Ok(())
    }

    fn begin_epoch_transition(&self, config: &EpochExecutionConfig) -> Result<(), Self::Error> {
        let mut state = self.state.lock().unwrap();
        let mut child = state.child.unwrap_or(state.installed);
        child.epoch = config.epoch();
        state.child = Some(child);
        Ok(())
    }

    fn begin_slot_transition(&self, config: &SlotExecutionConfig) -> Result<(), Self::Error> {
        let mut state = self.state.lock().unwrap();
        let mut child = state.child.unwrap_or(state.installed);
        child.slot = config.slot();
        state.child = Some(child);
        Ok(())
    }

    fn commit_child(&self) {
        let mut state = self.state.lock().unwrap();
        if let Some(child) = state.child.take() {
            state.installed = child;
            state.install_count += 1;
        }
    }

    fn discard_child(&self) {
        let mut state = self.state.lock().unwrap();
        state.child = None;
    }

    fn prepare_entry<A: AccountReader>(
        &self,
        request: PrepareEntry<'_, Self::Transaction>,
        _accounts: &A,
    ) -> Result<Self::PreparedEntry, ExecutorError<Self::Error>> {
        Ok(TestPreparedEntry {
            transaction_count: request.transactions.len(),
            locks: EntryLockFootprint::default(),
        })
    }

    fn execute_entry<A: AccountReader>(
        &self,
        _request: ExecuteEntry<'_, Self::PreparedEntry>,
        _accounts: &A,
    ) -> Result<EntryEffects, ExecutorError<Self::Error>> {
        if let Some(hook) = self.execute_hook.lock().unwrap().take() {
            hook();
        }
        Ok(EntryEffects::default())
    }

    fn refresh_sysvar_cache<A: AccountReader>(
        &self,
        _accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>> {
        Ok(())
    }

    fn deploy_program<A: AccountReader>(
        &self,
        _request: ProgramDeployment<'_>,
        _accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>> {
        Ok(())
    }

    fn remove_builtin_program(&self, _program_id: &Pubkey) -> Result<(), Self::Error> {
        Ok(())
    }
}
