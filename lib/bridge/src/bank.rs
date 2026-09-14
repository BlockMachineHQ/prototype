//! Commitment-pinned serving and source-side bank-change collection.
//!
//! The substrate supplies a frozen account ancestry and the scalars/recency
//! window from THAT bank. Publication never resolves a slot through the mutable
//! canonical reader. See `../ADAPTER.md` for the replay and capture hooks.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::SystemTime;

use crossbeam_channel::{Receiver, Sender};

use crate::{AccountReadError, Bridge, BridgeAccount, BridgeEvent, SlotEvent, SlotPhase};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Commitment {
    Processed,
    Confirmed,
    Finalized,
}

impl Commitment {
    pub fn key(self) -> &'static str {
        match self {
            Self::Processed => "processed",
            Self::Confirmed => "confirmed",
            Self::Finalized => "finalized",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Processed => 0,
            Self::Confirmed => 1,
            Self::Finalized => 2,
        }
    }
}

/// Computed bank hash, NOT the PoH blockhash or protocol block/Merkle identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BankIdentity {
    pub slot: u64,
    pub bank_hash: [u8; 32],
}

/// Sender-free, immutable account ancestry for exactly one frozen bank.
///
/// Implementations MUST retain a pinned base plus frozen deltas, including
/// tombstones, for their entire lifetime. No live overlay/store fallback, flush
/// sender, driver/fork-choice lock, or re-selection during `get` is allowed.
/// Internal storage/preimage locks are allowed.
pub trait BankAccountReader: Send + Sync {
    /// `Ok(None)` means absent/deleted; store failures must propagate as `Err`.
    fn get(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError>;
}

/// Exact bank-local recency metadata. Registration slots are unnecessary and
/// must not be guessed by subtracting block heights from slot numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BankBlockhash {
    pub hash: [u8; 32],
    pub last_valid_block_height: u64,
}

type BlockhashValidity = dyn Fn(&[u8; 32]) -> bool + Send + Sync;

pub struct BankSnapshot {
    identity: BankIdentity,
    parent_slot: Option<u64>,
    block_height: u64,
    capitalization: u64,
    latest_blockhash: BankBlockhash,
    blockhash_validity: Arc<BlockhashValidity>,
    accounts: Arc<dyn BankAccountReader>,
}

impl std::fmt::Debug for BankSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BankSnapshot")
            .field("identity", &self.identity)
            .field("block_height", &self.block_height)
            .finish_non_exhaustive()
    }
}

impl BankSnapshot {
    /// All inputs must come from one frozen bank, before restoring a different
    /// execution workspace. `blockhashes` is newest-first, with the complete
    /// validity window and exact last-valid heights supplied by replay.
    pub fn new(
        identity: BankIdentity,
        parent_slot: Option<u64>,
        block_height: u64,
        capitalization: u64,
        blockhashes: Vec<BankBlockhash>,
        accounts: Arc<dyn BankAccountReader>,
    ) -> Result<Self, BankError> {
        if blockhashes.is_empty() {
            return Err(BankError::Invalid("bank has no recent blockhash"));
        }
        Self::new_with_blockhash_validity(
            identity,
            parent_slot,
            block_height,
            capitalization,
            blockhashes[0],
            move |hash| {
                blockhashes.iter().any(|entry| {
                    &entry.hash == hash && block_height <= entry.last_valid_block_height
                })
            },
            accounts,
        )
    }

    /// Native-owned recency queries from the SAME frozen bank as the account
    /// pin and metadata. The callback must retain that immutable lifetime; it
    /// must not reselect a bank or query a live canonical recency window.
    pub fn new_with_blockhash_validity(
        identity: BankIdentity,
        parent_slot: Option<u64>,
        block_height: u64,
        capitalization: u64,
        latest_blockhash: BankBlockhash,
        is_valid: impl Fn(&[u8; 32]) -> bool + Send + Sync + 'static,
        accounts: Arc<dyn BankAccountReader>,
    ) -> Result<Self, BankError> {
        if latest_blockhash.last_valid_block_height < block_height {
            return Err(BankError::Invalid(
                "bank's latest blockhash is already expired",
            ));
        }
        if parent_slot.is_some_and(|parent| parent >= identity.slot) {
            return Err(BankError::Invalid("bank parent must precede its slot"));
        }
        Ok(Self {
            identity,
            parent_slot,
            block_height,
            capitalization,
            latest_blockhash,
            blockhash_validity: Arc::new(is_valid),
            accounts,
        })
    }

    pub fn identity(&self) -> BankIdentity {
        self.identity
    }
    pub fn slot(&self) -> u64 {
        self.identity.slot
    }
    pub fn parent_slot(&self) -> Option<u64> {
        self.parent_slot
    }
    pub fn block_height(&self) -> u64 {
        self.block_height
    }
    pub fn capitalization(&self) -> u64 {
        self.capitalization
    }
    pub fn latest_blockhash(&self) -> BankBlockhash {
        self.latest_blockhash
    }

    pub fn is_blockhash_valid(&self, hash: &[u8; 32]) -> bool {
        (self.blockhash_validity)(hash)
    }

    pub fn account(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        // Pinned Agave AccountsDb::load excludes zero-lamport post-states,
        // including tombstones still physically present in storage.
        self.accounts
            .get(pubkey)
            .map(|account| account.filter(|account| account.lamports != 0))
    }
}

/// A request owns this pin, not the publication lock or a substrate sender.
#[derive(Debug, Clone)]
pub struct BankSelection {
    pub bank: Arc<BankSnapshot>,
    /// Exact >2/3 evidence at the served confirmed SLOT, if applicable. This
    /// may differ from `bank.identity()`: pinned Agave serves slot-keyed frozen
    /// banks. `None` is explicit for bootstrap/root-derived confirmation.
    pub attested: Option<BankIdentity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BankError {
    Unavailable(Commitment),
    Invalid(&'static str),
}

impl std::fmt::Display for BankError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(level) => write!(f, "{} bank is not published", level.key()),
            Self::Invalid(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for BankError {}

#[derive(Default)]
pub(crate) struct PublishedBanks {
    selected: [Option<BankSelection>; 3],
    capture: Option<CaptureSink>,
}

impl Bridge {
    /// No watermark, canonical-reader, root-evidence, or zero-bank fallback.
    pub fn pin_bank(&self, level: Commitment) -> Result<BankSelection, BankError> {
        if level != Commitment::Finalized && self.serving_stopped() {
            return Err(BankError::Unavailable(level));
        }
        self.banks.lock().unwrap().selected[level.index()]
            .clone()
            .ok_or(BankError::Unavailable(level))
    }

    /// Replace an actual served commitment bank, not a freeze inventory entry
    /// or an attestation. Returns whether its identity changed. In particular,
    /// processed permits slot regressions, same-slot replacements, and returns.
    /// Selection policy, confirmation ordering and root validation belong to
    /// replay; this adapter must see EVERY resulting pointer change.
    ///
    /// Only processed emits a new lifecycle event here. Existing cluster
    /// confirmed/root notifications and root-cadence account batches remain
    /// explicit feed publications, distinct from served-pointer changes.
    pub fn publish_bank(
        &self,
        level: Commitment,
        bank: Arc<BankSnapshot>,
        attested: Option<BankIdentity>,
    ) -> Result<bool, BankError> {
        if attested.is_some_and(|id| level != Commitment::Confirmed || id.slot != bank.slot()) {
            return Err(BankError::Invalid(
                "attestation must name the served confirmed slot",
            ));
        }
        let mut state = self.banks.lock().unwrap();
        let selected = &mut state.selected[level.index()];
        let changed = selected.as_ref().map(|s| s.bank.identity()) != Some(bank.identity());
        if !changed {
            // Evidence can arrive after publication; never replace an immutable
            // account image under an unchanged identity.
            selected.as_mut().unwrap().attested = attested;
            return Ok(false);
        }
        *selected = Some(BankSelection {
            bank: bank.clone(),
            attested,
        });
        if level != Commitment::Finalized
            && let Some(capture) = &mut state.capture
        {
            let event = BankTransition {
                seq: capture.next_seq,
                observed_at: SystemTime::now(),
                commitment: level,
                bank: bank.identity(),
            };
            capture.next_seq = capture
                .next_seq
                .checked_add(1)
                .expect("capture sequence exhausted");
            if capture.sender.try_send(event).is_err() {
                capture.incomplete.store(true, Ordering::Release);
            }
        }
        if level == Commitment::Processed {
            self.hub.publish(BridgeEvent::Slot(SlotEvent {
                slot: bank.slot(),
                parent: bank.parent_slot(),
                phase: SlotPhase::Processed,
            }));
        }
        Ok(true)
    }

    /// Atomically read BOTH initial identities and attach source collection.
    /// This is separate from the lossy public event hubs. It does not serialize
    /// NDJSON or assert provenance; primary's producer owns those concerns.
    pub fn start_bank_capture(self: &Arc<Self>, capacity: usize) -> Result<BankCapture, BankError> {
        if capacity == 0 {
            return Err(BankError::Invalid("capture capacity must be positive"));
        }
        let mut state = self.banks.lock().unwrap();
        if state.capture.is_some() {
            return Err(BankError::Invalid("bank capture already active"));
        }
        let mut initial = Vec::with_capacity(2);
        for level in [Commitment::Processed, Commitment::Confirmed] {
            initial.push(
                state.selected[level.index()]
                    .as_ref()
                    .ok_or(BankError::Unavailable(level))?
                    .bank
                    .identity(),
            );
        }
        let (sender, receiver) = crossbeam_channel::bounded(capacity);
        let incomplete = Arc::new(AtomicBool::new(false));
        state.capture = Some(CaptureSink {
            sender,
            incomplete: incomplete.clone(),
            next_seq: 1,
        });
        Ok(BankCapture {
            initial: [initial[0], initial[1]],
            receiver,
            incomplete,
            bridge: Arc::downgrade(self),
            written_seq: 0,
            finished: false,
        })
    }
}

struct CaptureSink {
    sender: Sender<BankTransition>,
    incomplete: Arc<AtomicBool>,
    next_seq: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct BankTransition {
    /// Global within the capture, assigned under the publication lock BEFORE
    /// the bounded hop; starts at one. Finalized is not part of strict v1.
    pub seq: u64,
    pub observed_at: SystemTime,
    pub commitment: Commitment,
    pub bank: BankIdentity,
}

/// Dropping, overflow, or a failed write permanently invalidates this capture.
/// No receiver clone/raw read API can bypass the successful-drain accounting.
pub struct BankCapture {
    initial: [BankIdentity; 2],
    receiver: Receiver<BankTransition>,
    incomplete: Arc<AtomicBool>,
    bridge: Weak<Bridge>,
    written_seq: u64,
    finished: bool,
}

impl BankCapture {
    /// `[processed, confirmed]`, atomically observed at collection start.
    pub fn initial(&self) -> [BankIdentity; 2] {
        self.initial
    }
    pub fn is_incomplete(&self) -> bool {
        self.incomplete.load(Ordering::Acquire)
    }

    /// `write` must successfully persist a complete newline-terminated
    /// transition record before returning Ok. Any failure forbids `end`.
    pub fn drain_available(
        &mut self,
        mut write: impl FnMut(BankTransition) -> io::Result<()>,
    ) -> io::Result<()> {
        // Bound a live drain to its entry backlog so continuous publication
        // cannot starve the producer's shutdown/supervision checks. After
        // detach in `finish`, this is the complete remaining window.
        for _ in 0..self.receiver.len() {
            let event = self.receiver.try_recv().map_err(io::Error::other)?;
            if event.seq != self.written_seq + 1 {
                self.incomplete.store(true, Ordering::Release);
                return Err(io::Error::other("bank capture sequence gap"));
            }
            if let Err(error) = write(event) {
                self.incomplete.store(true, Ordering::Release);
                return Err(error);
            }
            self.written_seq = event.seq;
        }
        if self.is_incomplete() {
            return Err(io::Error::other("bank capture is incomplete"));
        }
        Ok(())
    }

    /// Atomically close the logical window, detach collection, then drain all
    /// queued records. ONLY success authorizes an `end` with the returned seq.
    /// The producer must flush its writer successfully before writing `end`.
    pub fn finish(
        mut self,
        write: impl FnMut(BankTransition) -> io::Result<()>,
    ) -> io::Result<u64> {
        let next_seq = self
            .detach()
            .ok_or_else(|| io::Error::other("bank capture source gone"))?;
        self.drain_available(write)?;
        if self.written_seq + 1 != next_seq {
            return Err(io::Error::other("bank capture did not drain completely"));
        }
        self.finished = true;
        Ok(next_seq)
    }

    fn detach(&self) -> Option<u64> {
        let bridge = self.bridge.upgrade()?;
        let mut state = bridge.banks.lock().unwrap();
        if state
            .capture
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(&c.incomplete, &self.incomplete))
        {
            return Some(state.capture.take().unwrap().next_seq);
        }
        None
    }
}

impl Drop for BankCapture {
    fn drop(&mut self) {
        if !self.finished {
            self.incomplete.store(true, Ordering::Release);
        }
        self.detach();
    }
}
