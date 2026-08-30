//! Lock-free query snapshot over the replayer's chain state.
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

/// Bounded recent-blockhash ring depth. Mirrors the cluster's processable
/// blockhash window (150 slots) that the driver's `recent_blockhashes`
/// deque also retains.
pub const BLOCKHASH_RING_CAPACITY: usize = 150;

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
    /// bm's committed replay frontier (maps to Yellowstone `PROCESSED`).
    committed_slot: AtomicU64,
    /// bm's 52% duplicate-confirmation gate tip (maps to `CONFIRMED`; not
    /// Solana `confirmed`).
    confirmed_slot: AtomicU64,
    /// bm's root (maps to `FINALIZED`).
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

    // ── plugin-side readers (request cadence, no substrate locks) ─────

    /// bm's committed replay frontier. `0` until a slot commits.
    pub fn committed_slot(&self) -> u64 {
        self.committed_slot.load(Ordering::Relaxed)
    }

    /// bm's 52%-gate confirmation tip. `0` until the gate observes one.
    pub fn confirmed_slot(&self) -> u64 {
        self.confirmed_slot.load(Ordering::Relaxed)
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
}
