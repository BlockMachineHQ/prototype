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

pub struct ShredStage {
    pub advertised: std::net::SocketAddr,
    pub filter: ShredFilterState,
    pub stats: Arc<Mutex<ShredFetchStats>>,
    pub slot_pubkeys: SharedSlotPubkeys,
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
    let pre = prefilter::spawn(recv.batches, filter.clone(), exit.clone());

    let slot_pubkeys = SharedSlotPubkeys::default();
    let sv = sigverify::spawn(pre.downstream, slot_pubkeys.clone(), exit.clone());
    let dec = decode::spawn(sv.downstream, exit);

    let mut threads = recv.threads;
    threads.push(pre.thread);
    threads.push(sv.thread);
    threads.push(dec.thread);
    threads.push(drain_thread(dec.downstream));

    Ok(ShredStage {
        advertised: bound.advertised,
        filter,
        stats: pre.stats,
        slot_pubkeys,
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

/// Placeholder consumer until the SVM-feed stage lands. Drains the decode
/// output so the bounded channel doesn't back up; counts decoded FEC sets
/// + total entries + total transactions so the MS5 gate ("decoded tx
/// signatures match RPC for 10 sampled slots") can be eyeballed from logs.
fn drain_thread(rx: crossbeam_channel::Receiver<DecodedFecSet>) -> JoinHandle<()> {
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
                        "shred drain (post-decode, pre-SVM-feed placeholder)"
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
