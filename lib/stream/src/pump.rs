use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_channel::Receiver;
use solana_account::{AccountSharedData, ReadableAccount};
use solana_pubkey::Pubkey;
use tokio::sync::mpsc::error::TrySendError;

use crate::batch::SlotBatch;
use crate::metrics as m;
use crate::pb;
use crate::server::{Registry, Subscriber};

/// Drains the bounded feed→pump channel and fans each sealed slot out to every
/// matching subscriber. All the expensive work — protobuf serialization,
/// filtering, per-subscriber fan-out — happens here, off every replay thread.
/// Runs until the tap channel closes (process shutdown).
pub(crate) fn run(rx: Receiver<Arc<SlotBatch>>, registry: Registry, tap_dropped: Arc<AtomicU64>) {
    let mut last_tap_dropped = 0u64;
    while let Ok(batch) = rx.recv() {
        // Publish the tap-drop delta here, on the pump thread — the feed only
        // bumps the atomic (invariant 1: the feed never touches the facade).
        let dropped = tap_dropped.load(Ordering::Relaxed);
        ::metrics::counter!(m::TAP_DROPPED).increment(dropped.wrapping_sub(last_tap_dropped));
        last_tap_dropped = dropped;
        ::metrics::gauge!(m::PUMP_DEPTH).set(rx.len() as f64);

        let subs = registry.snapshot();
        ::metrics::gauge!(m::SUBSCRIBERS).set(subs.len() as f64);
        if subs.is_empty() {
            continue; // nobody connected: no serialization, near-zero cost
        }

        // Serialize each account update ONCE (paired with its owner for
        // filtering), then clone per matching subscriber. Cheap at v1
        // subscriber counts; a shared-bytes fan-out is the deferred scale path.
        let slot = batch.slot;
        let mut items: Vec<(Pubkey, Pubkey, pb::Update)> =
            Vec::with_capacity(batch.writes.len() + batch.deletes.len());
        for (pubkey, account) in &batch.writes {
            let owner = *account.owner();
            items.push((*pubkey, owner, account_update(slot, pubkey, &owner, account)));
        }
        for pubkey in &batch.deletes {
            // Owner unknown at delete time → all-zero owner. Delivered to
            // subscribe-all and explicit-account subscribers; an owner-only
            // subscriber does not see closes (documented v1 limitation).
            items.push((*pubkey, Pubkey::default(), delete_update(slot, pubkey)));
        }
        let slot_status = pb::Update {
            kind: Some(pb::update::Kind::Slot(pb::SlotStatus {
                slot,
                parent: batch.parent,
                status: pb::Commitment::Confirmed as i32,
            })),
        };

        let mut lagged = 0u64;
        let mut any_dead = false;
        for sub in &subs {
            if slot < sub.filter.from_slot {
                continue;
            }
            let mut gone = false;
            for (pubkey, owner, upd) in &items {
                if sub.filter.wants(pubkey, owner) {
                    match push(sub, upd.clone()) {
                        PushOutcome::Sent => {}
                        PushOutcome::Dropped => lagged += 1,
                        PushOutcome::Dead => {
                            gone = true;
                            break; // stop pushing to a departed subscriber
                        }
                    }
                }
            }
            // Close the slot even with no matching accounts, so the client sees
            // per-slot progress (the verifier keys lag on this SlotStatus).
            if !gone {
                match push(sub, slot_status.clone()) {
                    PushOutcome::Sent => {}
                    PushOutcome::Dropped => lagged += 1,
                    PushOutcome::Dead => gone = true,
                }
            }
            any_dead |= gone;
        }
        if lagged > 0 {
            ::metrics::counter!(m::SUBSCRIBER_LAGGED).increment(lagged);
        }
        if any_dead {
            registry.prune_dead();
        }
    }
    tracing::warn!("bmStreamPump exiting: feed tap channel closed");
}

enum PushOutcome {
    Sent,
    Dropped,
    Dead,
}

/// Non-blocking send to one subscriber. On a full queue, drop and remember the
/// gap so a `Lag` marker precedes the next successful update on that stream.
fn push(sub: &Subscriber, update: pb::Update) -> PushOutcome {
    let owed = sub.pending_dropped.load(Ordering::Relaxed);
    if owed > 0 {
        let lag = pb::Update {
            kind: Some(pb::update::Kind::Lag(pb::Lag { dropped: owed })),
        };
        match sub.tx.try_send(lag) {
            Ok(()) => sub.pending_dropped.store(0, Ordering::Relaxed),
            Err(TrySendError::Full(_)) => {
                sub.pending_dropped.fetch_add(1, Ordering::Relaxed);
                return PushOutcome::Dropped;
            }
            Err(TrySendError::Closed(_)) => {
                sub.dead.store(true, Ordering::Relaxed);
                return PushOutcome::Dead;
            }
        }
    }
    match sub.tx.try_send(update) {
        Ok(()) => PushOutcome::Sent,
        Err(TrySendError::Full(_)) => {
            sub.pending_dropped.fetch_add(1, Ordering::Relaxed);
            PushOutcome::Dropped
        }
        Err(TrySendError::Closed(_)) => {
            sub.dead.store(true, Ordering::Relaxed);
            PushOutcome::Dead
        }
    }
}

fn account_update(
    slot: u64,
    pubkey: &Pubkey,
    owner: &Pubkey,
    account: &AccountSharedData,
) -> pb::Update {
    pb::Update {
        kind: Some(pb::update::Kind::Account(pb::Account {
            slot,
            pubkey: pubkey.to_bytes().to_vec(),
            owner: owner.to_bytes().to_vec(),
            lamports: account.lamports(),
            rent_epoch: account.rent_epoch(),
            executable: account.executable(),
            data: account.data().to_vec(),
        })),
    }
}

fn delete_update(slot: u64, pubkey: &Pubkey) -> pb::Update {
    pb::Update {
        kind: Some(pb::update::Kind::Account(pb::Account {
            slot,
            pubkey: pubkey.to_bytes().to_vec(),
            owner: Pubkey::default().to_bytes().to_vec(),
            lamports: 0,
            rent_epoch: 0,
            executable: false,
            data: Vec::new(),
        })),
    }
}
