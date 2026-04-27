use std::{
    sync::{Arc, Mutex, atomic::AtomicBool},
    thread::JoinHandle,
};

use solana_gossip::cluster_info::ClusterInfo;
use solana_ledger::shred::ShredFetchStats;
use solana_net_utils::PortRange;

pub mod prefilter;
pub mod receiver;
pub mod socket;

pub use prefilter::ShredFilterState;

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub stats: Arc<Mutex<ShredFetchStats>>,
    threads: Vec<JoinHandle<()>>,
}

pub fn spawn(
    cluster_info: &ClusterInfo,
    port_range: PortRange,
    num_sockets: usize,
    recv_buffer_size: Option<usize>,
    exit: Arc<AtomicBool>,
) -> std::io::Result<ShredStage> {
    let bound = socket::bind_tvu(cluster_info, port_range, num_sockets, recv_buffer_size)?;
    tracing::info!(
        advertised = %bound.advertised,
        sockets = bound.sockets.len(),
        "TVU sockets bound and advertised",
    );

    let recv = receiver::spawn(&bound.sockets, exit.clone());
    let filter = ShredFilterState::new(cluster_info.my_shred_version());
    let pre = prefilter::spawn(recv.batches, filter.clone(), exit);

    let mut threads = recv.threads;
    threads.push(pre.thread);

    let drain = drain_thread(pre.downstream);
    threads.push(drain);

    Ok(ShredStage {
        advertised: bound.advertised,
        filter,
        stats: pre.stats,
        threads,
    })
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
}

/// Placeholder consumer until M4 sigverify lands. Drains the prefilter's
/// downstream so the bounded channel doesn't back up; counts non-discarded
/// packets so the M3 gate ("≥85% of slots receive enough shreds for full FEC
/// recovery") can be eyeballed from logs.
fn drain_thread(rx: crossbeam_channel::Receiver<solana_streamer::packet::PacketBatch>) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("solBlockMShredDrn".into())
        .spawn(move || {
            let mut last_log = std::time::Instant::now();
            let mut kept: u64 = 0;
            let mut batches: u64 = 0;
            while let Ok(batch) = rx.recv() {
                batches += 1;
                for pkt in batch.iter() {
                    if !pkt.meta().discard() {
                        kept += 1;
                    }
                }
                if last_log.elapsed() >= std::time::Duration::from_secs(10) {
                    tracing::info!(batches, kept, "shred drain (M4 placeholder)");
                    last_log = std::time::Instant::now();
                    batches = 0;
                    kept = 0;
                }
            }
        })
        .expect("spawn shred drain")
}
