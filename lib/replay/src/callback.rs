use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use agave_feature_set::FeatureSet;
use bm_shred::EpochStakeContext;
use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_precompile_error::PrecompileError;
use solana_pubkey::Pubkey;
use solana_svm_callback::{AccountState, InvokeContextCallback, TransactionProcessingCallback};

use crate::observer::SpeculativeScratch;
use crate::overlay::OverlayStore;

pub struct StoreCallback {
    pub store: Arc<OverlayStore>,
    /// The active slot's private write view (canonical replay executes over
    /// a scratch; reads resolve scratch-first, then the shared overlay's
    /// committed view). `None` only on pre-feed paths (bootstrap/restore)
    /// that read the overlay directly — exactly the old behavior.
    pub scratch: Option<Arc<SpeculativeScratch>>,
    /// The bank slot scratch hits report as the modification slot (matches
    /// the overlay hot tier, where this slot's writes carry this slot).
    pub bank_slot: solana_clock::Slot,
    /// Real active feature set at the replay slot. Required so precompile
    /// recognition + verification gate on the same features agave's bank does
    /// (e.g. `enable_secp256r1_precompile`). Shared so cloning per slot is cheap.
    pub feature_set: Arc<FeatureSet>,
    /// Agave's `current_epoch_stakes()` context, keyed by the bank's leader-
    /// schedule epoch (normally bank epoch + 1), for the epoch-stake syscalls.
    svm_stakes: Arc<EpochStakeContext>,
    /// Nanoseconds + call count around account resolution: scratch, retained
    /// parents and writer anchor, or direct `OverlayStore::get` without scratch.
    /// Read back after the SVM call; this nested elapsed scope is not a measure
    /// of disk I/O alone or an additive split of execution CPU time.
    pub load_ns: AtomicU64,
    pub load_count: AtomicU64,
    /// D1: the first-loaded value of every WRITABLE account this entry
    /// loads, captured first-seen-wins during account loading via
    /// `inspect_account`. This is bm's first-seen capture adaptation. Pinned
    /// Agave uses `Bank::enqueue_on_chain_accounts_lt_hash_updates` and
    /// `Bank::enqueue_off_chain_accounts_lt_hash_updates`, then waits in
    /// `Bank::finish_accounts_lt_hash_updates` (runtime/src/bank/accounts_lt_hash.rs).
    /// `None` == the account did not exist (agave `AccountState::Dead`). This is
    /// the lattice initial-state, harvested by `execute_entry` into `EntryExec`
    /// so commit no longer needs a separate parent `store.get`. One callback per
    /// entry, but the trait requires `Sync` and the SVM may load under its
    /// internal pool, so a `Mutex` guards it (taken only on writable loads — a
    /// few per tx — so it is effectively uncontended).
    initial_states: Mutex<HashMap<Pubkey, Option<AccountSharedData>>>,
}

impl StoreCallback {
    /// Canonical replay constructor: every account load resolves the active
    /// slot's scratch first (read-your-writes across entry groups), falling
    /// through to the shared overlay's committed view.
    pub fn with_scratch(
        store: Arc<OverlayStore>,
        scratch: Option<Arc<SpeculativeScratch>>,
        bank_slot: solana_clock::Slot,
        feature_set: Arc<FeatureSet>,
        svm_stakes: Arc<EpochStakeContext>,
    ) -> Self {
        Self {
            store,
            scratch,
            bank_slot,
            feature_set,
            svm_stakes,
            load_ns: AtomicU64::new(0),
            load_count: AtomicU64::new(0),
            initial_states: Mutex::new(HashMap::new()),
        }
    }

    /// Drain the captured first-seen writable-account parent states. Called once
    /// by `execute_entry` after `load_and_execute` returns, to fold into
    /// `EntryExec` for the lattice pre-slot capture.
    pub fn take_initial_states(&self) -> HashMap<Pubkey, Option<AccountSharedData>> {
        std::mem::take(&mut self.initial_states.lock().unwrap())
    }
}

impl InvokeContextCallback for StoreCallback {
    /// Mirror agave `Bank::get_current_epoch_total_stake`, whose
    /// `current_epoch_stakes()` lookup uses the leader-schedule epoch context.
    fn get_epoch_stake(&self) -> u64 {
        self.svm_stakes.total_stake().get()
    }

    /// Mirror agave `Bank::get_current_epoch_vote_accounts`: an unknown vote
    /// account contributes zero stake.
    fn get_epoch_stake_for_vote_account(&self, vote_address: &Pubkey) -> u64 {
        self.svm_stakes
            .stakes()
            .get(vote_address)
            .copied()
            .unwrap_or(0)
    }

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
        // Scratch-first: this slot's earlier entry-group writes shadow the
        // committed view (the CoW contract; intra-slot read-after-write).
        let loaded = match &self.scratch {
            Some(scratch) => scratch.get(pubkey, self.bank_slot),
            None => self.store.get(pubkey),
        };
        self.load_ns.fetch_add(
            start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        self.load_count.fetch_add(1, Ordering::Relaxed);
        // A StoreError on the SVM load path is FATAL — masking it as `None`
        // would feed replay a phantom-absent account and silently diverge.
        // Panic; the feed's catch_unwind converts it to a fatal halt.
        let entry =
            loaded.unwrap_or_else(|e| panic!("fatal store error loading account {pubkey}: {e}"));
        if crate::overlay::account_traced(pubkey) {
            match &entry {
                Some(entry) => tracing::warn!(%pubkey, slot = entry.slot, "TRACE svm load hit"),
                None => tracing::warn!(
                    %pubkey,
                    "TRACE svm load MISS — view: {}",
                    self.store.probe(pubkey)
                ),
            }
        }
        crate::store_access::read(pubkey, entry.as_ref().map(|e| &e.account), false);
        let entry = entry?;
        Some((entry.account, entry.slot))
    }

    /// D1 — capture each writable account's first-loaded value in this entry:
    /// read-only accounts cannot be modified (skip), and only the *first*
    /// sighting is kept — the value *before* any modification (within an entry
    /// the SVM's `AccountLoader` caches writes, so a later tx's load would see
    /// the modified value). The SVM inspects every account that can end up in
    /// the write set — regular loads, the fee payer, and the durable-nonce
    /// account all go through `load_transaction_account`
    /// (`AccountLoader::load_transaction_account` in svm/src/account_loader.rs).
    /// bm captures mid-execute, before freeze. Capture here is per-entry;
    /// the slot-wide first-seen-wins is
    /// enforced at commit by `slot_initial` (same-account entries commit in slot
    /// order by scheduler discipline). This plus the net fold is an adaptation
    /// of the pinned async enqueue/finish flow, not independently proved equivalence.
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
                AccountState::Alive(account) => Some(account.clone()),
            });
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use bm_store::AccountsStore;

    use super::*;
    use crate::overlay::OverlayStore;

    const SVM_STAKE_SENTINEL: u64 = 987_654_321;

    fn stake_context(epoch: u64, vote_pubkey: Pubkey, stake: u64) -> Arc<EpochStakeContext> {
        Arc::new(
            EpochStakeContext::new(
                epoch,
                vec![bm_shred::EpochStakeRecord {
                    vote_pubkey,
                    stake,
                    authorized_voter: Pubkey::new_unique(),
                }],
            )
            .unwrap(),
        )
    }

    fn temp_dir() -> std::path::PathBuf {
        // Unique per call: parallel tests can observe the same nanosecond clock,
        // so a monotonic counter avoids two stores sharing a directory.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bm-callback-test-{}-{nanos}-{seq}",
            std::process::id()
        ))
    }

    #[test]
    fn scratch_aware_reads_shadow_the_committed_view() {
        // Canonical scratch execution: the callback resolves the active
        // slot's private writes first (intra-slot read-your-writes), with
        // the bank's slot as the modification slot, and falls through to
        // the committed overlay view on a miss.
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let shared = Arc::new(overlay);
        let committed = Pubkey::new_unique();
        let staged = AccountSharedData::new(7, 4, &Pubkey::new_unique());
        shared
            .stage_commit(
                1,
                vec![(
                    committed,
                    AccountSharedData::new(9, 2, &Pubkey::new_unique()),
                )],
            )
            .unwrap();

        let scratch = Arc::new(crate::observer::SpeculativeScratch::new(shared.clone()));
        scratch.stage_write(committed, staged.clone());
        let private = Pubkey::new_unique();
        scratch.stage_write(private, AccountSharedData::new(1, 1, &Pubkey::new_unique()));

        let cb = StoreCallback::with_scratch(
            shared.clone(),
            Some(scratch),
            5,
            Arc::new(FeatureSet::default()),
            stake_context(2, Pubkey::new_unique(), SVM_STAKE_SENTINEL),
        );
        // Scratch hit: the staged value with the bank slot.
        assert_eq!(cb.get_account_shared_data(&committed), Some((staged, 5)));
        // Scratch-only account visible.
        assert!(cb.get_account_shared_data(&private).is_some());
        // Scratch delete shadows the committed account absent.
        let scratch2 = SpeculativeScratch::new(shared.clone());
        scratch2.stage_delete(committed);
        let cb2 = StoreCallback::with_scratch(
            shared,
            Some(Arc::new(scratch2)),
            5,
            Arc::new(FeatureSet::default()),
            stake_context(2, Pubkey::new_unique(), SVM_STAKE_SENTINEL),
        );
        assert_eq!(cb2.get_account_shared_data(&committed), None);
        // Absent everywhere.
        assert_eq!(cb2.get_account_shared_data(&Pubkey::new_unique()), None);

        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn inspect_captures_first_seen_writable_only() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let vote_pubkey = Pubkey::new_unique();
        let cb = StoreCallback::with_scratch(
            Arc::new(overlay),
            None,
            0,
            Arc::new(FeatureSet::default()),
            stake_context(2, vote_pubkey, SVM_STAKE_SENTINEL),
        );

        let owner = Pubkey::new_unique();
        let alive = Pubkey::new_unique();
        let dead = Pubkey::new_unique();
        let readonly = Pubkey::new_unique();

        let parent = AccountSharedData::new(10, 0, &owner);
        let modified = AccountSharedData::new(999, 0, &owner);

        // First sighting of `alive` (writable) captures its parent value.
        cb.inspect_account(&alive, AccountState::Alive(&parent), true);
        // A later sighting of the SAME account with a modified value is IGNORED
        // (first-seen-wins keeps the parent).
        cb.inspect_account(&alive, AccountState::Alive(&modified), true);
        // A writable account that does not exist yet captures `None` (Dead).
        cb.inspect_account(&dead, AccountState::Dead, true);
        // A read-only account is never captured (cannot be modified).
        cb.inspect_account(&readonly, AccountState::Alive(&parent), false);

        let captured = cb.take_initial_states();
        assert_eq!(captured.len(), 2, "only writable accounts are captured");
        assert_eq!(captured.get(&alive), Some(&Some(parent)));
        assert_eq!(captured.get(&dead), Some(&None));
        assert!(!captured.contains_key(&readonly));

        // Draining leaves the map empty for the next entry's reuse.
        assert!(cb.take_initial_states().is_empty());

        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn callback_uses_leader_schedule_epoch_stakes() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let vote_pubkey = Pubkey::new_unique();
        // Bank epoch E and Agave's leader-schedule epoch E+1 intentionally use
        // different frozen stake contexts.
        let bank_stakes = stake_context(7, vote_pubkey, 123);
        let svm_stakes = stake_context(8, vote_pubkey, SVM_STAKE_SENTINEL);
        assert_eq!(bank_stakes.epoch(), 7);
        assert_eq!(svm_stakes.epoch(), 8);
        assert_ne!(
            bank_stakes.total_stake().get(),
            svm_stakes.total_stake().get()
        );

        let cb = StoreCallback::with_scratch(
            Arc::new(overlay),
            None,
            0,
            Arc::new(FeatureSet::default()),
            svm_stakes,
        );
        assert_eq!(cb.get_epoch_stake(), SVM_STAKE_SENTINEL);
        assert_eq!(
            cb.get_epoch_stake_for_vote_account(&vote_pubkey),
            SVM_STAKE_SENTINEL
        );
        assert_eq!(
            cb.get_epoch_stake_for_vote_account(&Pubkey::new_unique()),
            0
        );

        std::fs::remove_dir_all(dir).ok();
    }
}
