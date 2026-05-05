use std::{
    net::UdpSocket,
    sync::{Arc, atomic::AtomicBool},
    thread::JoinHandle,
    time::Duration,
};

use crossbeam_channel::Receiver;
use solana_streamer::{
    evicting_sender::EvictingSender,
    packet::{PacketBatch, PacketBatchRecycler},
    streamer::{StreamerReceiveStats, receiver},
};

/// Matches agave's `SHRED_FETCH_CHANNEL_SIZE` (`turbine/src/cluster_nodes.rs`
/// uses the same magic number; the const itself is not exported from any of
/// our pinned crates). Tuned to absorb bursty turbine deliveries without
/// applying backpressure to the kernel's UDP receive buffer.
pub const SHRED_FETCH_CHANNEL_SIZE: usize = 1024 * 64;

/// Coalesce PacketBatches for up to 1ms before delivering — matches the
/// default agave validators use for turbine receivers. Trades a tiny bit of
/// latency for far fewer channel sends under bursty leader broadcasts.
const TURBINE_COALESCE: Duration = Duration::from_millis(1);

pub struct ShredReceiver {
    pub batches: Receiver<PacketBatch>,
    pub stats: Arc<StreamerReceiveStats>,
    pub threads: Vec<JoinHandle<()>>,
}

pub fn spawn(sockets: &[Arc<UdpSocket>], exit: Arc<AtomicBool>) -> ShredReceiver {
    let (sender, batches) = EvictingSender::new_bounded(SHRED_FETCH_CHANNEL_SIZE);
    let recycler = PacketBatchRecycler::default();
    let stats = Arc::new(StreamerReceiveStats::new("blockmachine_shred_receive"));

    let threads = sockets
        .iter()
        .enumerate()
        .map(|(i, socket)| {
            receiver(
                format!("solBlockMShredRcv{i:02}"),
                socket.clone(),
                exit.clone(),
                sender.clone(),
                recycler.clone(),
                stats.clone(),
                Some(TURBINE_COALESCE),
                true,  // use pinned packet memory (matches agave turbine path)
                false, // not a staked-only service
            )
        })
        .collect();

    ShredReceiver {
        batches,
        stats,
        threads,
    }
}
