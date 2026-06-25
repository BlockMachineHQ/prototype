use std::{
    sync::{Arc, Mutex, atomic::AtomicBool},
    thread::JoinHandle,
};

use solana_gossip::cluster_info::ClusterInfo;
use solana_ledger::shred::ShredFetchStats;
use solana_net_utils::PortRange;

pub mod decode;
pub mod fork_choice;
pub mod metrics;
pub mod prefilter;
pub mod receiver;
pub mod repair;
pub mod sigverify;
pub mod socket;
pub mod window;

pub use fork_choice::ForkChoice;
pub use prefilter::ShredFilterState;
pub use sigverify::SharedSlotPubkeys;
pub use window::{ShredWindow, SlotComplete, WindowError};

/// Re-export so binaries can construct `SlotPubkeys` without depending on
/// `solana-ledger` directly. The map is keyed by absolute slot, valued by
/// the leader's identity pubkey — see `solana_ledger::sigverify_shreds`.
pub use solana_ledger::sigverify_shreds::SlotPubkeys;

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub stats: Arc<Mutex<ShredFetchStats>>,
    pub slot_pubkeys: SharedSlotPubkeys,
    completion_tx: crossbeam_channel::Sender<SlotComplete>,
    threads: Vec<JoinHandle<()>>,
}

/// Spawn the shred substrate. Returns the stage handle and the decoded-FEC-set
/// receiver — `main` decides what consumes it (a placeholder drain pre-snapshot,
/// the SVM-feed stage post-snapshot once the [`crate::replay::ReplayDriver`]
/// exists). Splitting it out avoids holding a Receiver inside ShredStage when
/// we know `crossbeam_channel::Receiver` is mpmc and wouldn't survive being
/// cloned across both consumers.
pub fn spawn(
    cluster_info: &ClusterInfo,
    port_range: PortRange,
    num_sockets: usize,
    recv_buffer_size: Option<usize>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
) -> std::io::Result<(ShredStage, crossbeam_channel::Receiver<SlotComplete>)> {
    let bound = socket::bind_tvu(cluster_info, port_range, num_sockets, recv_buffer_size)?;
    tracing::info!(
        advertised = %bound.advertised,
        sockets = bound.sockets.len(),
        "TVU sockets bound and advertised",
    );

    let recv = receiver::spawn(&bound.sockets, exit.clone());
    let filter = ShredFilterState::new(cluster_info.my_shred_version());
    let pre = prefilter::spawn(recv.batches, filter.clone(), exit.clone());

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
        stats: pre.stats,
        slot_pubkeys,
        completion_tx: dec.downstream_tx,
        threads,
    };
    Ok((stage, dec.downstream))
}

impl ShredStage {
    /// Block until every spawned thread exits. Caller is responsible for
    /// flipping the exit flag first.
    pub fn join(self) {
        for handle in self.threads {
            if let Err(e) = handle.join() {
                tracing::warn!(?e, "shred thread join failed");
            }
        }
    }

    /// Append a thread's join handle to the stage. Used by `main` to fold the
    /// SVM-feed thread (or, pre-snapshot, the placeholder drain) into the
    /// stage's join set so a single `ShredStage::join` cleans everything up.
    pub fn attach_thread(&mut self, handle: JoinHandle<()>) {
        self.threads.push(handle);
    }

    pub fn completion_sender(&self) -> crossbeam_channel::Sender<SlotComplete> {
        self.completion_tx.clone()
    }
}

/// Placeholder consumer used pre-snapshot. Drains the decode output so the
/// bounded channel doesn't back up while we wait for the snapshot+driver to
/// come up; once the SVM-feed takes over, this thread is replaced.
pub fn spawn_drain(rx: crossbeam_channel::Receiver<SlotComplete>) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("solBlockMShredDrn".into())
        .spawn(move || {
            let mut last_log = std::time::Instant::now();
            let mut slots: u64 = 0;
            while let Ok(complete) = rx.recv() {
                slots += 1;
                if last_log.elapsed() >= std::time::Duration::from_secs(10) {
                    tracing::info!(
                        slots,
                        last_slot = complete.slot,
                        "shred drain (pre-snapshot, no driver yet)",
                    );
                    last_log = std::time::Instant::now();
                    slots = 0;
                }
            }
        })
        .expect("spawn shred drain")
}
