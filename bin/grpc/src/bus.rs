use std::sync::Arc;

use tokio::sync::broadcast;

/// Broadcast capacity. Picked to ride out short replay→subscriber stalls
/// without giving slow subscribers an unbounded queue. On lag, broadcast
/// drops the slowest subscriber's tail (`RecvError::Lagged`) — the producer
/// never blocks.
pub const DEFAULT_BUS_CAPACITY: usize = 1024;

#[derive(Debug, Clone)]
pub enum Update {
    Account(AccountUpdate),
    Slot(SlotUpdate),
    EndOfSnapshotRestore,
}

#[derive(Debug, Clone)]
pub struct AccountUpdate {
    pub slot: u64,
    pub pubkey: [u8; 32],
    pub lamports: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub rent_epoch: u64,
    pub data: Arc<[u8]>,
    pub write_version: u64,
    pub is_startup: bool,
    pub txn_signature: Option<[u8; 64]>,
}

/// Slot-boundary marker. v0 only emits one status — Processed — when the
/// SVM-feed advances to a new slot. The commitment ladder (Confirmed,
/// Finalized) lands at MS10 alongside the vote aggregator. Parent is left
/// empty for v0; reconstructing parents would need either a slot-meta shred
/// (M3 doesn't decode those today) or a separate lookup, neither cheap.
#[derive(Debug, Clone)]
pub struct SlotUpdate {
    pub slot: u64,
    pub parent: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct UpdateBus {
    sender: broadcast::Sender<Update>,
}

impl UpdateBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self { sender }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Update> {
        self.sender.subscribe()
    }

    pub fn send(&self, u: Update) {
        let _ = self.sender.send(u);
    }

    pub fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl Default for UpdateBus {
    fn default() -> Self {
        Self::new(DEFAULT_BUS_CAPACITY)
    }
}
