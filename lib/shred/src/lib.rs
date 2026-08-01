use std::{
    sync::{Arc, atomic::AtomicBool},
    thread::JoinHandle,
};

use solana_gossip::cluster_info::ClusterInfo;
use thiserror::Error;

pub mod decode;
pub mod fork_choice;
pub mod identity;
pub mod metrics;
pub mod prefilter;
pub mod receiver;
pub mod repair;
pub mod selection;
pub mod sigverify;
pub mod socket;
pub mod vote_tally;
pub mod window;

pub use fork_choice::ForkChoice;
pub use prefilter::ShredFilterState;
pub use sigverify::SharedSlotPubkeys;
pub use socket::TvuIngress;
pub use window::{ShredWindow, SlotComplete, WindowConfig, WindowError};

/// Re-export so binaries can construct `SlotPubkeys` without depending on
/// `solana-ledger` directly. The map is keyed by absolute slot, valued by
/// the leader's identity pubkey — see `solana_ledger::sigverify_shreds`.
pub use solana_ledger::sigverify_shreds::SlotPubkeys;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShredService {
    Receiver(usize),
    Prefilter,
    Sigverify,
    Decode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShredServiceExit {
    Shutdown,
}

#[derive(Debug, Error)]
pub enum ShredServiceError {
    #[error("upstream input disconnected while live")]
    InputDisconnected,
    #[error("downstream output disconnected while live")]
    OutputDisconnected,
    #[error("repair input disconnected while decode was live")]
    RepairInputDisconnected,
    #[error("fatal shred-window insert: {0}")]
    FatalInsert(String),
}

pub type ShredServiceResult = std::thread::Result<Result<ShredServiceExit, ShredServiceError>>;

enum ShredServiceThread {
    External(JoinHandle<()>),
    Owned(JoinHandle<Result<ShredServiceExit, ShredServiceError>>),
}

struct ShredServiceHandle {
    service: ShredService,
    thread: ShredServiceThread,
}

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub slot_pubkeys: SharedSlotPubkeys,
    /// Producer half of the repair->decode hand-off (decode is the single
    /// window inserter). Held here so the channel stays connected for the
    /// stage's lifetime whether or not repair runs.
    repair_insert_tx: crossbeam_channel::Sender<Vec<u8>>,
    services: Vec<ShredServiceHandle>,
}

/// Spawn the shred substrate. Returns the stage handle and the decoded
/// completion-readiness receiver — `main` decides what consumes it (the spool
/// collector during the bootstrap download, the SVM-feed stage once the
/// `ReplayDriver` exists). Splitting it out avoids holding a Receiver inside
/// ShredStage when we know `crossbeam_channel::Receiver` is mpmc and wouldn't
/// survive being cloned across both consumers.
pub fn spawn(
    cluster_info: &ClusterInfo,
    ingress: TvuIngress,
    recv_buffer_size: Option<usize>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
) -> std::io::Result<(ShredStage, crossbeam_channel::Receiver<()>)> {
    window
        .set_expected_shred_version(cluster_info.my_shred_version())
        .map_err(std::io::Error::other)?;
    let bound = socket::bind(cluster_info, ingress, recv_buffer_size)?;
    tracing::info!(
        bound = %bound.advertised,
        sockets = bound.sockets.len(),
        ?ingress,
        "TVU sockets bound",
    );

    let recv = receiver::spawn(&bound.sockets, exit.clone());
    let filter = ShredFilterState::new(cluster_info.my_shred_version());
    let pre = prefilter::spawn(recv.batches, recv.stats, filter.clone(), exit.clone());

    let slot_pubkeys = SharedSlotPubkeys::default();
    let sv = sigverify::spawn(pre.downstream, slot_pubkeys.clone(), exit.clone());
    let dec = decode::spawn(sv.downstream, window, exit, fatal);

    let mut services: Vec<_> = recv
        .services
        .into_iter()
        .map(|receiver| ShredServiceHandle {
            service: ShredService::Receiver(receiver.index),
            thread: ShredServiceThread::External(receiver.thread),
        })
        .collect();
    services.push(ShredServiceHandle {
        service: ShredService::Prefilter,
        thread: ShredServiceThread::Owned(pre.thread),
    });
    services.push(ShredServiceHandle {
        service: ShredService::Sigverify,
        thread: ShredServiceThread::Owned(sv.thread),
    });
    services.push(ShredServiceHandle {
        service: ShredService::Decode,
        thread: ShredServiceThread::Owned(dec.thread),
    });

    let stage = ShredStage {
        advertised: bound.advertised,
        filter,
        slot_pubkeys,
        repair_insert_tx: dec.repair_insert_tx,
        services,
    };
    Ok((stage, dec.downstream))
}

impl ShredStage {
    /// Block until every spawned thread exits. Caller is responsible for
    /// flipping the exit flag first.
    pub fn join(mut self) -> Vec<(ShredService, ShredServiceResult)> {
        self.services
            .drain(..)
            .map(ShredServiceHandle::join)
            .collect()
    }

    /// Join one service that has exited so the composition root can classify a
    /// panic, typed error, or premature clean return during phase 5.
    pub fn join_finished(&mut self) -> Option<(ShredService, ShredServiceResult)> {
        let index = self
            .services
            .iter()
            .position(ShredServiceHandle::is_finished)?;
        Some(self.services.remove(index).join())
    }

    /// Sender for repair's verified shreds into decode (the single window
    /// inserter) — hand this to `repair::spawn`.
    pub fn repair_insert_sender(&self) -> crossbeam_channel::Sender<Vec<u8>> {
        self.repair_insert_tx.clone()
    }
}

impl ShredServiceHandle {
    fn is_finished(&self) -> bool {
        match &self.thread {
            ShredServiceThread::External(thread) => thread.is_finished(),
            ShredServiceThread::Owned(thread) => thread.is_finished(),
        }
    }

    fn join(self) -> (ShredService, ShredServiceResult) {
        let result = match self.thread {
            ShredServiceThread::External(thread) => {
                thread.join().map(|()| Ok(ShredServiceExit::Shutdown))
            }
            ShredServiceThread::Owned(thread) => thread.join(),
        };
        (self.service, result)
    }
}
