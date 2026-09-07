//! Rooted-account update batches: the replay-side account-event source.
//!
//! One [`AccountBatch`] is the net effect of one slot on the rooted selected
//! lineage: every distinct pubkey the slot **actually changed** (the driver's freeze-time
//! net write-set — first-write-wins parent capture, last-write-wins value,
//! byte-unchanged accounts excluded, exactly the set the accounts-lt-hash
//! lattice mixes). Updates are therefore **per-slot net state**, not
//! per-transaction: a client filtering by owner sees the account's final
//! rooted value once per slot, with no transaction attribution
//! (`txn_signature` does not exist on this surface).
//!
//! Field set mirrors what the driver's write path stages; anything replay
//! does not keep is not invented here. Data rides an `Arc` so broadcasting
//! to N subscribers costs N refcount bumps, not N copies.
//!
//! These batches land on their own hub ([`crate::Bridge::accounts_hub`]),
//! deliberately separate from the slot-lifecycle hub: a batch is the slot's
//! whole account delta (potentially large), while slot events are tiny, and
//! independent backlog capacities keep a slow account consumer from evicting
//! slot-event delivery (and vice versa).

/// One net account update from a rooted slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountUpdate {
    pub pubkey: [u8; 32],
    pub lamports: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub rent_epoch: u64,
    /// Net post-slot data. Shared: cheap to hand to many subscribers.
    pub data: std::sync::Arc<[u8]>,
    /// Global monotone sequence assigned by the bridge at publish time (the
    /// publisher constructs updates with 0). NOT agave's per-account storage
    /// write version — bm does not track one; this exists so clients can
    /// order/dedup updates and all subscribers observe identical values.
    pub write_version: u64,
}

impl AccountUpdate {
    /// Whether this update represents a closed/deleted account: agave stores
    /// deletions as a zero-lamport account with empty data.
    pub fn is_closed(&self) -> bool {
        self.lamports == 0
    }
}

/// The net account delta of one rooted slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountBatch {
    /// The rooted slot whose retained delta produced these updates.
    pub slot: u64,
    /// Net changed accounts, sorted by pubkey for deterministic ordering.
    pub updates: std::sync::Arc<[AccountUpdate]>,
}

impl AccountBatch {
    /// An empty batch for `slot` (a rooted slot that changed no accounts).
    pub fn empty(slot: u64) -> Self {
        Self {
            slot,
            updates: std::sync::Arc::from(Vec::new().into_boxed_slice()),
        }
    }

    /// Number of net updates in the batch.
    pub fn len(&self) -> usize {
        self.updates.len()
    }

    /// Whether the rooted slot changed no accounts.
    pub fn is_empty(&self) -> bool {
        self.updates.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Bridge;
    use std::time::Duration;

    const TICK: Duration = Duration::from_millis(100);
    fn update(pubkey: u8, lamports: u64) -> AccountUpdate {
        AccountUpdate {
            pubkey: [pubkey; 32],
            lamports,
            owner: [7; 32],
            executable: false,
            rent_epoch: 0,
            data: std::sync::Arc::from(vec![pubkey; 3].into_boxed_slice()),
            write_version: 0,
        }
    }

    #[test]
    fn empty_batch_accessors() {
        let batch = AccountBatch::empty(9);
        assert_eq!(batch.slot, 9);
        assert!(batch.is_empty());
        assert_eq!(batch.len(), 0);
    }

    #[test]
    fn closed_detection_is_lamports_zero() {
        assert!(update(1, 0).is_closed());
        assert!(!update(1, 1).is_closed());
    }

    #[test]
    fn data_is_shared_not_copied() {
        let a = update(3, 5);
        let b = a.clone();
        assert_eq!(a.data.as_ptr(), b.data.as_ptr(), "Arc-backed data shares");
    }

    #[test]
    fn publish_stamps_monotone_write_versions_across_batches() {
        let bridge = Bridge::new();
        let a = bridge.accounts_hub.subscribe(ACCOUNTS_HUB_CAPACITY_TEST);
        let b = bridge.accounts_hub.subscribe(ACCOUNTS_HUB_CAPACITY_TEST);

        let mut first = vec![update(1, 10), update(2, 20)];
        let mut second = vec![update(3, 30)];
        bridge.publish_account_updates(7, &mut first);
        bridge.publish_account_updates(8, &mut second);

        for sub in [a, b] {
            let batch = sub.recv_timeout(TICK).expect("first batch");
            assert_eq!(batch.slot, 7);
            assert_eq!(batch.updates[0].write_version, 0);
            assert_eq!(batch.updates[1].write_version, 1);
            let batch = sub.recv_timeout(TICK).expect("second batch");
            assert_eq!(batch.slot, 8);
            assert_eq!(batch.updates[0].write_version, 2);
        }
    }

    #[test]
    fn empty_delta_publishes_nothing() {
        let bridge = Bridge::new();
        let sub = bridge.accounts_hub.subscribe(4);
        bridge.publish_account_updates(9, &mut []);
        assert_eq!(
            sub.recv_timeout(TICK),
            Err(crossbeam_channel::RecvTimeoutError::Timeout),
            "no event for an empty delta"
        );
    }

    #[test]
    fn slow_account_subscriber_is_evicted_not_blocked() {
        let bridge = Bridge::new();
        let slow = bridge.accounts_hub.subscribe(1);
        let fast = bridge.accounts_hub.subscribe(4);
        let mut big = vec![update(1, 1), update(2, 2)];
        bridge.publish_account_updates(1, &mut big);
        // Overfills `slow`: evicted loudly on the second publish. Its first
        // batch is still deliverable; disconnect follows after the drain.
        let mut next = vec![update(3, 3)];
        bridge.publish_account_updates(2, &mut next);
        assert_eq!(slow.recv_timeout(TICK).expect("queued batch").slot, 1);
        assert_eq!(
            slow.recv_timeout(TICK),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected),
            "evicted subscriber observes disconnect after draining"
        );
        assert_eq!(fast.recv_timeout(TICK).expect("fast kept delivery").slot, 1);
        assert_eq!(fast.recv_timeout(TICK).expect("fast kept delivery").slot, 2);
    }

    const ACCOUNTS_HUB_CAPACITY_TEST: usize = 8;
}
