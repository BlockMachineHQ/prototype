use std::{
    sync::{Arc, atomic::AtomicBool},
    thread::JoinHandle,
};

use solana_gossip::cluster_info::ClusterInfo;

pub mod decode;
pub mod epoch;
pub mod metrics;
pub mod prefilter;
pub mod receiver;
pub mod repair;
pub mod sigverify;
pub mod socket;
pub mod vote_tally;
pub mod window;

pub use epoch::{EpochStakeCatalog, EpochStakeContext, EpochStakeError, EpochStakeRecord};
pub use prefilter::ShredFilterState;
pub use sigverify::SharedSlotPubkeys;
pub use socket::TvuIngress;
pub use window::{
    CompletedSlotVersion, ShredWindow, SiblingStats, SlotComplete, WindowConfig, WindowError,
};

/// Re-export so binaries can construct `SlotPubkeys` without depending on
/// `solana-ledger` directly. The map is keyed by absolute slot, valued by
/// the leader's identity pubkey — see `solana_ledger::sigverify_shreds`.
pub use solana_ledger::sigverify_shreds::SlotPubkeys;

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub slot_pubkeys: SharedSlotPubkeys,
    /// Producer half of the repair->decode hand-off (decode is the single
    /// window inserter). Held here so the channel stays connected for the
    /// stage's lifetime whether or not repair runs.
    repair_insert_tx: crossbeam_channel::Sender<Vec<u8>>,
    threads: Vec<JoinHandle<()>>,
}

/// Spawn the shred substrate. Returns the stage handle and the decoded
/// `SlotComplete` receiver — `main` decides what consumes it (the spool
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
) -> std::io::Result<(ShredStage, crossbeam_channel::Receiver<SlotComplete>)> {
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
    let dec = decode::spawn(sv.downstream, window, exit);

    let mut threads = recv.threads;
    threads.push(pre.thread);
    threads.push(sv.thread);
    threads.push(dec.thread);

    let stage = ShredStage {
        advertised: bound.advertised,
        filter,
        slot_pubkeys,
        repair_insert_tx: dec.repair_insert_tx,
        threads,
    };
    Ok((stage, dec.downstream))
}

impl ShredStage {
    /// Required-stage supervision before the caller authorizes input shutdown.
    pub fn is_finished(&self) -> bool {
        self.threads.iter().any(JoinHandle::is_finished)
    }

    /// Block until every spawned thread exits. Caller is responsible for
    /// flipping the exit flag first.
    pub fn join(self) -> Result<(), String> {
        let mut failed = false;
        for handle in self.threads {
            if let Err(e) = handle.join() {
                tracing::warn!(?e, "shred thread join failed");
                failed = true;
            }
        }
        if failed {
            Err("required shred worker panicked".into())
        } else {
            Ok(())
        }
    }

    /// Append a thread's join handle to the stage. Used by `main` to fold the
    /// SVM-feed thread (or the spool collector) into the stage's join set so a
    /// single `ShredStage::join` cleans everything up.
    pub fn attach_thread(&mut self, handle: JoinHandle<()>) {
        self.threads.push(handle);
    }

    /// Sender for repair's verified shreds into decode (the single window
    /// inserter) — hand this to `repair::spawn`.
    pub fn repair_insert_sender(&self) -> crossbeam_channel::Sender<Vec<u8>> {
        self.repair_insert_tx.clone()
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[test]
    fn stage_supervision_reports_early_exit_and_join_preserves_panics() {
        let (repair_insert_tx, _receiver) = crossbeam_channel::bounded(1);
        let joined = Arc::new(AtomicBool::new(false));
        let second = joined.clone();
        let stage = ShredStage {
            advertised: "127.0.0.1:0".parse().unwrap(),
            filter: ShredFilterState::new(17),
            slot_pubkeys: SharedSlotPubkeys::default(),
            repair_insert_tx,
            threads: vec![
                std::thread::spawn(|| panic!("injected shred worker panic")),
                std::thread::spawn(move || {
                    second.store(true, std::sync::atomic::Ordering::Release)
                }),
            ],
        };
        while !stage.is_finished() {
            std::thread::yield_now();
        }
        assert!(stage.join().is_err());
        assert!(joined.load(std::sync::atomic::Ordering::Acquire));
    }
}
