//! Legacy diagnostic watermarks over the replayer's chain state.
//!
//! This is NOT a coherent query snapshot. Existing substrate callers retain
//! these setters/getters for diagnostics, but RPC and stream must pin a
//! [`crate::BankSnapshot`] instead. No watermark authorizes account serving.
//!
//! Written by the substrate at slot cadence (the feed thread's commit
//! sequence, once observer hooks land) and read by plugins at request
//! cadence. Readers take no substrate lock: slot/height/capitalization state
//! is atomic, and the blockhash ring hides behind a bridge-owned `RwLock`
//! written once per slot — deliberately not a substrate lock under the
//! plugins' containment contract.
//!
//! Writers are trusted to publish in order; values are stored as observed
//! (`Relaxed`, single-writer discipline matching the driver's atomics). Until
//! replay hooks land, a fresh view reads as all-zero with an empty ring —
//! `0` is the documented "nothing observed yet" sentinel for every getter.

use std::collections::VecDeque;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// Bounded recent-blockhash ring depth. The driver's validity window holds
/// `MAX_PROCESSING_AGE + 1 = 151` hashes (`age <= MAX_PROCESSING_AGE`, agave
/// `blockhash_queue.rs:108`; the driver's `finalize_slot` truncates to the
/// same length), so the ring must retain 151 entries: at 150 it would answer
/// the oldest still-valid hash as invalid one slot before replay's check
/// stage expires it.
pub const BLOCKHASH_RING_CAPACITY: usize = 151;

/// One blockhash observation: the hash, the slot it became latest, and the
/// last block height at which it is still valid for fee/nonce use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockhashEntry {
    pub hash: [u8; 32],
    pub slot: u64,
    pub last_valid_block_height: u64,
}

#[derive(Debug, Default)]
struct BlockhashRing {
    entries: VecDeque<BlockhashEntry>,
}

impl BlockhashRing {
    fn push(&mut self, entry: BlockhashEntry) {
        if self.entries.len() == BLOCKHASH_RING_CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }
}

/// Query view shared with the plugins via `Arc<Bridge>`.
#[derive(Debug, Default)]
pub struct BridgeView {
    /// bm's committed replay frontier (the 52%-latch commit cadence).
    committed_slot: AtomicU64,
    /// The Tower-votable processed tip (observer-bank Phase 3/5
    /// publication): the shadow tower's last-voted frozen bank — agave
    /// `processed` semantics, leading the latch frontier by the
    /// unconfirmed window. Falls back to the committed frontier until the
    /// first selection.
    processed_slot: AtomicU64,
    /// bm's 52% duplicate-confirmation gate tip (maps to `CONFIRMED`; not
    /// Solana `confirmed`).
    confirmed_slot: AtomicU64,
    /// The cluster-optimistically-confirmed tip: the highest slot whose exact
    /// `(slot, bank hash)` crossed >2/3 of epoch stake (agave `confirmed`
    /// semantics), published when a bm bank freezes at the slot.
    cluster_confirmed_slot: AtomicU64,
    /// The cluster supermajority-root tip (agave `finalized` evidence):
    /// the highest vote-account root slot supported by >2/3 of stake,
    /// clamped to bm's committed frontier.
    cluster_finalized_slot: AtomicU64,
    /// bm's applied root — the verified supermajority root whose writes
    /// reached the durable store (maps to `FINALIZED`; Phase 5 root
    /// application).
    root_slot: AtomicU64,
    block_height: AtomicU64,
    capitalization: AtomicU64,
    blockhashes: RwLock<BlockhashRing>,
}

impl BridgeView {
    pub fn new() -> Self {
        Self::default()
    }

    // ── substrate-side writers (slot cadence) ─────────────────────────

    pub fn set_committed_slot(&self, slot: u64) {
        self.committed_slot.store(slot, Ordering::Relaxed);
    }

    /// Legacy monotone processed watermark. This cannot represent actual bank
    /// selection (returns or same-slot replacements); use `publish_bank`.
    pub fn advance_processed_slot(&self, slot: u64) {
        self.processed_slot.fetch_max(slot, Ordering::Relaxed);
    }

    pub fn set_confirmed_slot(&self, slot: u64) {
        self.confirmed_slot.store(slot, Ordering::Relaxed);
    }

    /// Monotone confirmed-tip advance: the maximum of the current and offered
    /// values. The gate latch fires on both the feed's harvest path and the
    /// gossip vote-listener thread, so unlike the single-writer setters this
    /// must be a compare-and-swap style update rather than a plain store.
    pub fn advance_confirmed_slot(&self, slot: u64) {
        self.confirmed_slot.fetch_max(slot, Ordering::Relaxed);
    }

    /// Monotone cluster-confirmed advance. The commitment tracker publishes
    /// from both the replay feed's commit path and the gossip vote-listener
    /// thread, so this must be a compare-and-swap style update.
    pub fn advance_cluster_confirmed_slot(&self, slot: u64) {
        self.cluster_confirmed_slot
            .fetch_max(slot, Ordering::Relaxed);
    }

    /// Monotone cluster-finalized advance (root aggregation publishes from
    /// the gossip vote-listener thread).
    pub fn advance_cluster_finalized_slot(&self, slot: u64) {
        self.cluster_finalized_slot
            .fetch_max(slot, Ordering::Relaxed);
    }

    pub fn set_root_slot(&self, slot: u64) {
        self.root_slot.store(slot, Ordering::Relaxed);
    }

    pub fn set_block_height(&self, height: u64) {
        self.block_height.store(height, Ordering::Relaxed);
    }

    pub fn set_capitalization(&self, lamports: u64) {
        self.capitalization.store(lamports, Ordering::Relaxed);
    }

    /// Record `entry` as the newest blockhash, trimming the oldest past
    /// [`BLOCKHASH_RING_CAPACITY`].
    pub fn push_blockhash(&self, entry: BlockhashEntry) {
        self.blockhashes.write().unwrap().push(entry);
    }

    /// Seed the ring from a restored recency window (startup only, before
    /// the plugins spawn). `hashes_newest_first` is the driver's
    /// `recent_blockhashes` window: the driver registers exactly one
    /// blockhash per finalized slot, so the entry `i` slots below the
    /// frontier registered at `frontier_slot - i`, at height
    /// `frontier_height - i`, and carries `last_valid_block_height =
    /// height + max_processing_age` (agave `bank.rs`: registration age 0).
    /// Entries beyond [`BLOCKHASH_RING_CAPACITY`] are trimmed oldest-first
    /// by [`BlockhashRing::push`].
    pub fn seed_blockhash_window(
        &self,
        hashes_newest_first: &[[u8; 32]],
        frontier_slot: u64,
        frontier_height: u64,
        max_processing_age: u64,
    ) {
        let mut ring = self.blockhashes.write().unwrap();
        // Oldest-first so the newest window entry lands at the ring's back
        // (`latest_blockhash`).
        for (offset, hash) in hashes_newest_first.iter().enumerate().rev() {
            ring.push(BlockhashEntry {
                hash: *hash,
                slot: frontier_slot.saturating_sub(offset as u64),
                last_valid_block_height: frontier_height
                    .saturating_sub(offset as u64)
                    .saturating_add(max_processing_age),
            });
        }
    }

    // ── plugin-side readers (request cadence, no substrate locks) ─────

    /// bm's committed replay frontier. `0` until a slot commits.
    pub fn committed_slot(&self) -> u64 {
        self.committed_slot.load(Ordering::Relaxed)
    }

    /// The Tower-votable processed tip (agave `processed` semantics);
    /// `0` until the tower's first selection — callers fall back to
    /// [`Self::committed_slot`].
    pub fn processed_slot(&self) -> u64 {
        self.processed_slot.load(Ordering::Relaxed)
    }

    /// bm's 52%-gate confirmation tip. `0` until the gate observes one.
    pub fn confirmed_slot(&self) -> u64 {
        self.confirmed_slot.load(Ordering::Relaxed)
    }

    /// The cluster-optimistically-confirmed tip (agave `confirmed`
    /// semantics). `0` until a crossing publishes.
    pub fn cluster_confirmed_slot(&self) -> u64 {
        self.cluster_confirmed_slot.load(Ordering::Relaxed)
    }

    /// The cluster supermajority-root tip (agave `finalized` semantics).
    /// `0` until the aggregation publishes.
    pub fn cluster_finalized_slot(&self) -> u64 {
        self.cluster_finalized_slot.load(Ordering::Relaxed)
    }

    /// bm's root slot. `0` until a slot roots.
    pub fn root_slot(&self) -> u64 {
        self.root_slot.load(Ordering::Relaxed)
    }

    pub fn block_height(&self) -> u64 {
        self.block_height.load(Ordering::Relaxed)
    }

    pub fn capitalization(&self) -> u64 {
        self.capitalization.load(Ordering::Relaxed)
    }

    /// The most recently pushed blockhash, if any.
    pub fn latest_blockhash(&self) -> Option<BlockhashEntry> {
        self.blockhashes.read().unwrap().entries.back().copied()
    }

    /// Look a blockhash up in the recent ring. Callers decide validity
    /// against the current [`BridgeView::block_height`] (a blockhash is
    /// usable while `block_height <= entry.last_valid_block_height`).
    pub fn find_blockhash(&self, hash: &[u8; 32]) -> Option<BlockhashEntry> {
        self.blockhashes
            .read()
            .unwrap()
            .entries
            .iter()
            .rev()
            .find(|entry| &entry.hash == hash)
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(slot: u64, byte: u8) -> BlockhashEntry {
        BlockhashEntry {
            hash: [byte; 32],
            slot,
            last_valid_block_height: slot + 150,
        }
    }

    #[test]
    fn fresh_view_reads_zero_and_empty() {
        let view = BridgeView::new();
        assert_eq!(view.committed_slot(), 0);
        assert_eq!(view.confirmed_slot(), 0);
        assert_eq!(view.root_slot(), 0);
        assert_eq!(view.block_height(), 0);
        assert_eq!(view.capitalization(), 0);
        assert!(view.latest_blockhash().is_none());
        assert!(view.find_blockhash(&[0; 32]).is_none());
    }

    #[test]
    fn writers_are_visible_to_readers() {
        let view = BridgeView::new();
        view.set_committed_slot(11);
        view.set_confirmed_slot(10);
        view.set_root_slot(9);
        view.set_block_height(42);
        view.set_capitalization(1_000);
        view.push_blockhash(entry(11, 0xAB));

        assert_eq!(view.committed_slot(), 11);
        assert_eq!(view.confirmed_slot(), 10);
        assert_eq!(view.root_slot(), 9);
        assert_eq!(view.block_height(), 42);
        assert_eq!(view.capitalization(), 1_000);
        let latest = view.latest_blockhash().expect("pushed entry");
        assert_eq!(latest.hash, [0xAB; 32]);
        assert_eq!(latest.slot, 11);
        assert_eq!(
            view.find_blockhash(&[0xAB; 32])
                .map(|e| e.last_valid_block_height),
            Some(161)
        );
    }

    #[test]
    fn blockhash_ring_is_bounded_and_latest_is_newest() {
        let view = BridgeView::new();
        for slot in 0..(BLOCKHASH_RING_CAPACITY as u64 + 10) {
            view.push_blockhash(entry(slot, slot as u8));
        }
        let latest = view.latest_blockhash().expect("non-empty ring");
        assert_eq!(
            latest.slot,
            BLOCKHASH_RING_CAPACITY as u64 + 9,
            "newest push is latest"
        );
        // The oldest entries were trimmed: slot 0 is gone, the ring floor is
        // the (capacity)th-newest slot.
        assert!(view.find_blockhash(&[0u8; 32]).is_none());
        let floor = BLOCKHASH_RING_CAPACITY as u64 + 9 - (BLOCKHASH_RING_CAPACITY as u64 - 1);
        assert!(view.find_blockhash(&[floor as u8; 32]).is_some());
        assert!(view.find_blockhash(&[(floor - 1) as u8; 32]).is_none());
    }

    #[test]
    fn oldest_retained_blockhash_is_still_valid_at_the_boundary() {
        // 151 hashes: slots 0..=150, each valid until slot + 150. At height
        // 150 the oldest retained hash (slot 0, last_valid 150) must still
        // be found — the replay check stage accepts age <= MAX_PROCESSING_AGE,
        // so a 150-deep ring would false-negative it one slot early.
        let view = BridgeView::new();
        view.set_block_height(150);
        for slot in 0..=150u64 {
            view.push_blockhash(entry(slot, slot as u8));
        }
        let oldest = view
            .find_blockhash(&[0u8; 32])
            .expect("oldest valid hash retained");
        assert_eq!(oldest.last_valid_block_height, 150);
        assert!(view.block_height() <= oldest.last_valid_block_height);

        // One more commit trims it: slot 0's hash is gone, slot 1 is the floor.
        view.set_block_height(151);
        view.push_blockhash(entry(151, 151u8));
        assert!(view.find_blockhash(&[0u8; 32]).is_none());
        assert!(view.find_blockhash(&[1u8; 32]).is_some());
    }

    #[test]
    fn seed_blockhash_window_restores_the_full_validity_window() {
        // Newest-first restored window: entry i registered at slot 500 - i,
        // valid until (500 - i) + 150.
        let window: Vec<[u8; 32]> = (0..=150u64).map(|i| [i as u8; 32]).collect();
        let view = BridgeView::new();
        view.set_block_height(500);
        view.seed_blockhash_window(&window, 500, 500, 150);

        let latest = view.latest_blockhash().expect("seeded ring");
        assert_eq!(latest.hash, [0u8; 32]);
        assert_eq!(latest.slot, 500);
        assert_eq!(latest.last_valid_block_height, 650);

        // The oldest restored hash (slot 350) is still valid at the frontier
        // height — matching the driver's 151-hash window, so post-restart
        // queries agree with replay's check stage instead of expiring every
        // pre-restart hash.
        let oldest = view
            .find_blockhash(&[150u8; 32])
            .expect("oldest restored hash retained");
        assert_eq!(oldest.slot, 350);
        assert_eq!(oldest.last_valid_block_height, 500);
        assert!(view.block_height() <= oldest.last_valid_block_height);
    }

    #[test]
    fn seed_blockhash_window_trims_beyond_ring_capacity() {
        // A restored window longer than the ring keeps the newest entries:
        // offsets 0..=150 retained, 151..=159 trimmed.
        let window: Vec<[u8; 32]> = (0..160u64).map(|i| [i as u8; 32]).collect();
        let view = BridgeView::new();
        view.seed_blockhash_window(&window, 500, 500, 150);
        assert_eq!(
            view.latest_blockhash().expect("seeded ring").hash,
            [0u8; 32]
        );
        assert!(
            view.find_blockhash(&[159u8; 32]).is_none(),
            "oldest beyond capacity trimmed"
        );
        assert!(
            view.find_blockhash(&[150u8; 32]).is_some(),
            "floor retained"
        );
    }
}
