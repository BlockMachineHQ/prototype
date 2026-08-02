use std::net::SocketAddr;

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
pub mod tip;
pub mod vote_listener;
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

#[derive(Clone, Debug, Error)]
pub enum ShredServiceError {
    #[error("upstream input disconnected while live")]
    InputDisconnected,
    #[error("downstream output disconnected while live")]
    OutputDisconnected,
    #[error("repair input disconnected while decode was live")]
    RepairInputDisconnected,
    #[error("fatal shred-window insert: {0}")]
    FatalInsert(String),
    #[error("external receiver panicked: {0}")]
    ExternalReceiverPanic(String),
}

pub type ShredServiceResult = std::thread::Result<Result<ShredServiceExit, ShredServiceError>>;

/// Complete, thread-free service values for the caller-hosted shred aggregate.
pub struct ShredServices {
    pub external_receivers: receiver::ExternalReceiverService,
    pub prefilter: prefilter::ShredPrefilter,
    pub sigverify: sigverify::ShredSigverify,
    pub decode: decode::ShredDecode,
}

pub struct ShredStage {
    pub advertised: SocketAddr,
    pub filter: ShredFilterState,
    pub slot_pubkeys: SharedSlotPubkeys,
    /// Producer half of the repair->decode hand-off (decode is the single
    /// window inserter). Held here so the channel stays connected for the
    /// stage's lifetime whether or not repair runs.
    repair_insert_tx: crossbeam_channel::Sender<Vec<u8>>,
}

impl ShredStage {
    /// Validate the window version, bind TVU sockets, and allocate every stage
    /// link and service value without starting bm-owned long-lived work.
    /// Starting each value returned by `external_receivers.into_receivers()` is
    /// the explicit exception for Agave's dependency-owned receiver threads;
    /// the caller hosts every other `run`.
    pub fn init(
        cluster_info: &ClusterInfo,
        ingress: TvuIngress,
        recv_buffer_size: Option<usize>,
        window: ShredWindow,
    ) -> std::io::Result<(Self, ShredServices, crossbeam_channel::Receiver<()>)> {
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

        let (external_receivers, recv) = receiver::ExternalReceiverService::new(bound.sockets);
        let filter = ShredFilterState::new(cluster_info.my_shred_version());
        let (prefilter, prefiltered) =
            prefilter::ShredPrefilter::new(recv.batches, recv.stats, filter.clone());
        let slot_pubkeys = SharedSlotPubkeys::default();
        let (sigverify, verified) =
            sigverify::ShredSigverify::new(prefiltered, slot_pubkeys.clone());
        let (decode, readiness, repair_insert_tx) = decode::ShredDecode::new(verified, window);

        let stage = Self {
            advertised: bound.advertised,
            filter,
            slot_pubkeys,
            repair_insert_tx,
        };
        let services = ShredServices {
            external_receivers,
            prefilter,
            sigverify,
            decode,
        };
        Ok((stage, services, readiness))
    }

    /// Sender for repair's verified shreds into decode (the single window
    /// inserter) — hand this to `repair::RepairService::new`.
    pub fn repair_insert_sender(&self) -> crossbeam_channel::Sender<Vec<u8>> {
        self.repair_insert_tx.clone()
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use std::sync::atomic::AtomicBool;

    use solana_streamer::packet::PacketBatch;

    use super::*;

    #[test]
    fn lower_stages_are_caller_runnable_and_preserve_link_capacities() {
        let exit = AtomicBool::new(true);

        let (external, receive_ports) = receiver::ExternalReceiverService::new(Vec::new());
        assert_eq!(receive_ports.batches.capacity(), Some(64 * 1024));
        assert!(external.into_receivers().is_empty());

        let (prefilter, prefiltered) = prefilter::ShredPrefilter::new(
            receive_ports.batches,
            receive_ports.stats,
            ShredFilterState::new(1),
        );
        assert_eq!(prefiltered.capacity(), Some(8192));
        assert!(matches!(
            prefilter.run(&exit),
            Ok(ShredServiceExit::Shutdown)
        ));

        let (_prefilter_tx, sigverify_inbox) = crossbeam_channel::bounded::<PacketBatch>(1);
        let (sigverify, verified) =
            sigverify::ShredSigverify::new(sigverify_inbox, SharedSlotPubkeys::default());
        assert_eq!(verified.capacity(), Some(8192));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        assert!(matches!(
            sigverify.run(pool, &exit),
            Ok(ShredServiceExit::Shutdown)
        ));

        let dir = std::env::temp_dir().join(format!(
            "bm-shred-lifecycle-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let window = ShredWindow::open(
            &dir,
            WindowConfig {
                ram_slots: 0,
                ram_bytes: 1024,
                identity_disk_bytes: 1024,
            },
            0,
        )
        .unwrap();
        let (_verified_tx, decode_inbox) = crossbeam_channel::bounded::<PacketBatch>(1);
        let (decode, readiness, repair_insert) = decode::ShredDecode::new(decode_inbox, window);
        assert_eq!(readiness.capacity(), Some(1));
        assert_eq!(repair_insert.capacity(), Some(64 * 1024));
        assert!(matches!(
            decode.run(&exit, &AtomicBool::new(false)),
            Ok(ShredServiceExit::Shutdown)
        ));
        drop((readiness, repair_insert));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
