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

/// Matches agave's `SHRED_FETCH_CHANNEL_SIZE` (`pub(crate)` at
/// `core/src/shred_fetch_stage.rs:34` in 4.1.1 — same value, not exported from
/// any of our pinned crates). Tuned to absorb bursty turbine deliveries without
/// applying backpressure to the kernel's UDP receive buffer.
pub const SHRED_FETCH_CHANNEL_SIZE: usize = 1024 * 64;

/// Coalesce PacketBatches for up to 1ms before delivering — matches the
/// default agave validators use for turbine receivers. Trades a tiny bit of
/// latency for far fewer channel sends under bursty leader broadcasts.
const TURBINE_COALESCE: Duration = Duration::from_millis(1);

pub struct ExternalReceiverService {
    sockets: Vec<Arc<UdpSocket>>,
    sender: EvictingSender<PacketBatch>,
    recycler: PacketBatchRecycler,
    stats: Arc<StreamerReceiveStats>,
}

pub struct ShredReceiverPorts {
    pub batches: Receiver<PacketBatch>,
    pub stats: Arc<StreamerReceiveStats>,
}

/// Identity wrapper for an Agave-owned receiver thread. The caller retains each
/// handle so completion remains attributable to the socket receiver that exited.
pub struct ExternalReceiverHandle {
    pub index: usize,
    pub thread: JoinHandle<()>,
}

pub struct ExternalReceiver {
    index: usize,
    socket: Arc<UdpSocket>,
    sender: EvictingSender<PacketBatch>,
    recycler: PacketBatchRecycler,
    stats: Arc<StreamerReceiveStats>,
}

impl ExternalReceiverService {
    /// Prepare Agave's lossy receive link without starting receiver threads.
    pub fn new(sockets: Vec<Arc<UdpSocket>>) -> (Self, ShredReceiverPorts) {
        let (sender, batches) = EvictingSender::new_bounded(SHRED_FETCH_CHANNEL_SIZE);
        let recycler = PacketBatchRecycler::default();
        let stats = Arc::new(StreamerReceiveStats::new("blockmachine_shred_receive"));

        let service = Self {
            sockets,
            sender,
            recycler,
            stats: stats.clone(),
        };
        let ports = ShredReceiverPorts { batches, stats };
        (service, ports)
    }

    /// Split the external aggregate into individually startable receivers so
    /// the caller can retain each handle before starting the next one.
    pub fn into_receivers(self) -> Vec<ExternalReceiver> {
        self.sockets
            .into_iter()
            .enumerate()
            .map(|(index, socket)| ExternalReceiver {
                index,
                socket,
                sender: self.sender.clone(),
                recycler: self.recycler.clone(),
                stats: self.stats.clone(),
            })
            .collect()
    }
}

impl ExternalReceiver {
    pub fn index(&self) -> usize {
        self.index
    }

    /// Start one dependency-owned `solana-streamer` receiver thread.
    ///
    /// `solana_streamer::streamer::receiver` does not expose its blocking loop;
    /// it accepts an exit token and returns only `JoinHandle<()>`. This is the
    /// aggregate's explicit External lifecycle boundary: the caller starts it,
    /// retains every attributed handle, hosts an attributed join monitor,
    /// cancels through `exit`, and joins the handles during rollback or shutdown.
    pub fn start(self, thread_name: String, exit: Arc<AtomicBool>) -> ExternalReceiverHandle {
        let thread = receiver(
            thread_name,
            self.socket,
            exit,
            self.sender,
            self.recycler,
            self.stats,
            Some(TURBINE_COALESCE),
            true,  // use pinned packet memory (matches agave turbine path)
            false, // not a staked-only service
        );
        ExternalReceiverHandle {
            index: self.index,
            thread,
        }
    }
}
