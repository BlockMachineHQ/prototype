use solana_account::AccountSharedData;
use solana_pubkey::Pubkey;

/// The complete, deduped write-set for one confirmed slot — the stream's
/// payload, built once by the feed at `seal_slot` and shared via `Arc` (the Arc
/// replaces a per-account clone, so the tap is zero-copy on the critical path).
///
/// Deliberately its own type, not a re-export of the overlay's `FlushRequest`:
/// the storage engine reshapes `FlushRequest` freely (bounded-slab-delta work)
/// without touching the wire, and the stream never carries the resume
/// `checkpoint` a customer has no business seeing.
pub struct SlotBatch {
    pub slot: u64,
    pub parent: u64,
    /// Final value of every account the slot wrote (deduped, last-write-wins).
    pub writes: Vec<(Pubkey, AccountSharedData)>,
    /// Accounts the slot closed (zero-lamport). Emitted as zero-lamport
    /// `Account` messages; the prior owner is not retained, so a delete carries
    /// an all-zero owner (see the pump's filtering note).
    pub deletes: Vec<Pubkey>,
}
