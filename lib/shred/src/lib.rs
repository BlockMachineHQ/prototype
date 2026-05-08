use std::{
    sync::{Arc, Mutex, atomic::AtomicBool},
    thread::JoinHandle,
};

use solana_gossip::cluster_info::ClusterInfo;
use solana_ledger::shred::ShredFetchStats;
use solana_net_utils::PortRange;

pub mod decode;
pub mod prefilter;
pub mod receiver;
pub mod sigverify;
pub mod socket;

pub use decode::DecodedFecSet;
pub use prefilter::ShredFilterState;
pub use sigverify::SharedSlotPubkeys;

/// Re-export so binaries can construct `SlotPubkeys` without depending on
/// `solana-ledger` directly. The map is keyed by absolute slot, valued by
/// the leader's identity pubkey — see `solana_ledger::sigverify_shreds`.
pub use solana_ledger::sigverify_shreds::SlotPubkeys;

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub stats: Arc<Mutex<ShredFetchStats>>,
    pub slot_pubkeys: SharedSlotPubkeys,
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
    exit: Arc<AtomicBool>,
) -> std::io::Result<(ShredStage, crossbeam_channel::Receiver<DecodedFecSet>)> {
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
    let dec = decode::spawn(sv.downstream, exit);

    let mut threads = recv.threads;
    threads.push(pre.thread);
    threads.push(sv.thread);
    threads.push(dec.thread);

    let stage = ShredStage {
        advertised: bound.advertised,
        filter,
        stats: pre.stats,
        slot_pubkeys,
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
}

/// Placeholder consumer used pre-snapshot. Drains the decode output so the
/// bounded channel doesn't back up while we wait for the snapshot+driver to
/// come up; once the SVM-feed takes over, this thread is replaced.
pub fn spawn_drain(rx: crossbeam_channel::Receiver<DecodedFecSet>) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("solBlockMShredDrn".into())
        .spawn(move || {
            let mut last_log = std::time::Instant::now();
            let mut sets: u64 = 0;
            let mut entries: u64 = 0;
            let mut transactions: u64 = 0;
            while let Ok(decoded) = rx.recv() {
                sets += 1;
                entries += decoded.entries.len() as u64;
                transactions += decoded
                    .entries
                    .iter()
                    .map(|e| e.transactions.len() as u64)
                    .sum::<u64>();
                if last_log.elapsed() >= std::time::Duration::from_secs(10) {
                    tracing::info!(
                        sets,
                        entries,
                        transactions,
                        "shred drain (pre-snapshot, no driver yet)",
                    );
                    last_log = std::time::Instant::now();
                    sets = 0;
                    entries = 0;
                    transactions = 0;
                }
            }
        })
        .expect("spawn shred drain")
}
