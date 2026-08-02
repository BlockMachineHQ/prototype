use std::{
    any::Any,
    net::SocketAddr,
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use solana_gossip::{
    cluster_info::ClusterInfo, contact_info::ContactInfo, gossip_service::GossipService,
};
use solana_keypair::Keypair;
use solana_net_utils::SocketAddrSpace;
use solana_signer::Signer;

/// Bounds cancellation latency while waiting for CRDS discovery.
const PEER_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerWaitOutcome {
    Ready { peer_count: usize },
    TimedOut { peer_count: usize },
    Shutdown { peer_count: usize },
    ServiceTerminated { peer_count: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GossipServiceState {
    Running,
    ShutdownRequested,
    Terminated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GossipServiceExit {
    Shutdown,
}

#[derive(Debug)]
pub enum GossipServiceError {
    PrematureTermination,
    WorkerPanic(String),
    MonitorPanic(String),
}

impl std::fmt::Display for GossipServiceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PrematureTermination => {
                formatter.write_str("Agave gossip service terminated before shutdown was requested")
            }
            Self::WorkerPanic(message) => {
                write!(formatter, "Agave gossip worker panicked: {message}")
            }
            Self::MonitorPanic(message) => {
                write!(formatter, "bm gossip join monitor panicked: {message}")
            }
        }
    }
}

impl std::error::Error for GossipServiceError {}

pub type GossipServiceResult = Result<GossipServiceExit, GossipServiceError>;

// Connects to the gossip network
// to pull in the `ClusterInfo` table
// Uses public IP
pub struct GossipTable {
    cluster_info: Arc<ClusterInfo>,
    join_monitor: Option<JoinHandle<std::thread::Result<()>>>,
    shutdown: Arc<AtomicBool>,
}

impl Deref for GossipTable {
    type Target = Arc<ClusterInfo>;

    fn deref(&self) -> &Self::Target {
        &self.cluster_info
    }
}

impl GossipTable {
    /// Start Agave gossip against the caller-owned process shutdown token.
    ///
    /// `GossipService::new` necessarily starts Agave-owned threads and only
    /// exposes one consuming, blocking aggregate `join`. Its internal handles
    /// are private, so bm cannot identify or observe one worker returning while
    /// another remains live. The join monitor compensates for the available API:
    /// [`Self::service_state`] detects aggregate termination without blocking,
    /// and [`Self::join`] preserves aggregate panic and premature-exit outcomes.
    pub fn start(
        id_kp: Arc<Keypair>,
        entrypoints: &[SocketAddr],
        gossip_host: SocketAddr,
        shutdown: Arc<AtomicBool>,
    ) -> std::io::Result<Self> {
        if shutdown.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "gossip startup cancelled by process shutdown",
            ));
        }

        // extract the id pk
        let id_pk = id_kp.pubkey();
        tracing::info!(id = %id_pk, "identity");

        // Fetch the shred version. Try every entrypoint in order (agave's
        // validator does the same): with the default 3-entry mainnet list, one
        // dead entrypoint must not fail bootstrap while the others are up.
        if entrypoints.is_empty() {
            return Err(std::io::Error::other(
                "no gossip entrypoints provided; cannot discover the cluster shred version",
            ));
        }
        let shred_version = entrypoints
            .iter()
            .find_map(
                |entrypoint| match solana_net_utils::get_cluster_shred_version(entrypoint) {
                    Ok(v) => Some(v),
                    Err(e) => {
                        tracing::warn!(%entrypoint, error = %e, "shred-version probe failed");
                        None
                    }
                },
            )
            .ok_or_else(|| {
                std::io::Error::other(format!(
                    "no entrypoint answered the shred-version probe (tried {entrypoints:?})"
                ))
            })?;

        tracing::info!(shred_version, "discovered cluster shred_version");

        // get the shred version from the network
        // we don't compute ours but we may have to
        let contact_info = ClusterInfo::gossip_contact_info(id_pk, gossip_host, shred_version);

        // Configure and open a UDP socket
        let gossip_socket = {
            // Create a new UDP Socket
            let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None)?;

            // 2. Enable SO_REUSEPORT (Unix-only)
            #[cfg(unix)]
            sock.set_reuse_port(true)?;
            sock.set_nonblocking(true)?;

            // Bind the socket
            sock.bind(&socket2::SockAddr::from(gossip_host))?;

            // Convert to [std::new::UdpSocket]
            sock.into()
        };

        // Populate the cluster info
        // with our contact info
        // and entry points
        let gossip_sockets = Arc::new([gossip_socket]);
        let cluster_info = {
            // Populate
            let cluster_info = ClusterInfo::new(
                contact_info,            // Our contact info
                id_kp,                   // Sign the CRDS table we broadcast
                SocketAddrSpace::Global, // we don't want peers with private IP `127.0.0.1`
            );

            // Set entry points
            cluster_info.set_entrypoints(
                entrypoints
                    .iter()
                    .map(ContactInfo::new_gossip_entry_point)
                    .collect::<Vec<_>>(),
            );

            // Wrap in arc for clone
            Arc::new(cluster_info)
        };

        // Agave does not expose caller-hostable gossip loops. Retain its
        // aggregate join in a monitor thread so the composition owner can at
        // least supervise termination of the externally owned aggregate.
        let service = GossipService::new(
            &cluster_info,
            None,
            gossip_sockets,
            None,
            true,
            None,
            shutdown.clone(),
        );
        let join_monitor = std::thread::Builder::new()
            .name("bmGossipJoin".into())
            .spawn(move || service.join())
            .inspect_err(|_| {
                // The closure owns the opaque service by this point, so Agave
                // offers no handles to join on this exceptional spawn failure.
                // Cancellation is the only available rollback control.
                shutdown.store(true, Ordering::Release);
            })?;

        Ok(Self {
            cluster_info,
            join_monitor: Some(join_monitor),
            shutdown,
        })
    }

    /// Poll CRDS until the target, deadline, caller-owned shutdown, or aggregate
    /// gossip termination wins. Termination is checked every poll so a dead
    /// service does not hide behind the discovery timeout; the caller then joins
    /// this value to recover the typed root cause.
    pub fn wait_for_peers(
        &self,
        discovery_target: usize,
        discovery_timeout: Duration,
    ) -> PeerWaitOutcome {
        wait_for_peers_with(
            || self.cluster_info.gossip_peers().len(),
            || self.service_state() == GossipServiceState::Terminated,
            &self.shutdown,
            discovery_target,
            discovery_timeout,
        )
    }

    pub fn service_state(&self) -> GossipServiceState {
        if self
            .join_monitor
            .as_ref()
            .is_none_or(JoinHandle::is_finished)
        {
            GossipServiceState::Terminated
        } else if self.shutdown.load(Ordering::Acquire) {
            GossipServiceState::ShutdownRequested
        } else {
            GossipServiceState::Running
        }
    }

    pub fn join(mut self) -> GossipServiceResult {
        self.join_inner()
    }

    pub fn shutdown_and_join(mut self) -> GossipServiceResult {
        self.shutdown.store(true, Ordering::Release);
        self.join_inner()
    }

    fn join_inner(&mut self) -> GossipServiceResult {
        let monitor = self
            .join_monitor
            .take()
            .expect("gossip service join is called exactly once");
        let result = monitor.join();
        classify_join_result(self.shutdown.load(Ordering::Acquire), result)
    }

    pub fn print_peers(&self) {
        let peers = self.cluster_info.all_peers();
        tracing::info!(count = peers.len(), "CRDS contact-info entries");

        for (ci, last_updated) in peers {
            println!(
                "{pk}  gossip={gossip:?}  rpc={rpc:?}  shred_version={sv:<5}  wallclock={wc}  last_updated={last_updated}",
                pk = ci.pubkey(),
                gossip = ci.gossip(),
                rpc = ci.rpc(),
                sv = ci.shred_version(),
                wc = ci.wallclock(),
            );
        }
    }
}

fn classify_join_result(
    shutdown_requested: bool,
    result: std::thread::Result<std::thread::Result<()>>,
) -> GossipServiceResult {
    match result {
        Ok(Ok(())) if shutdown_requested => Ok(GossipServiceExit::Shutdown),
        Ok(Ok(())) => Err(GossipServiceError::PrematureTermination),
        Ok(Err(panic)) => Err(GossipServiceError::WorkerPanic(panic_message(panic))),
        Err(panic) => Err(GossipServiceError::MonitorPanic(panic_message(panic))),
    }
}

fn wait_for_peers_with(
    mut peer_count: impl FnMut() -> usize,
    mut service_terminated: impl FnMut() -> bool,
    shutdown: &AtomicBool,
    discovery_target: usize,
    discovery_timeout: Duration,
) -> PeerWaitOutcome {
    let deadline = Instant::now() + discovery_timeout;

    loop {
        let peer_count = peer_count();
        tracing::info!(
            peers = peer_count,
            target = discovery_target,
            "populating CRDS"
        );

        if shutdown.load(Ordering::Acquire) {
            tracing::info!(peers = peer_count, "wait_for_peers aborted by shutdown");
            return PeerWaitOutcome::Shutdown { peer_count };
        }

        if service_terminated() {
            tracing::error!(
                peers = peer_count,
                "gossip terminated while populating CRDS"
            );
            return PeerWaitOutcome::ServiceTerminated { peer_count };
        }

        if peer_count >= discovery_target {
            tracing::info!(
                peers = peer_count,
                target = discovery_target,
                "CRDS populated"
            );
            return PeerWaitOutcome::Ready { peer_count };
        }

        let now = Instant::now();

        if now >= deadline {
            tracing::warn!(
                peers = peer_count,
                target = discovery_target,
                "wait_for_peers deadline elapsed"
            );
            return PeerWaitOutcome::TimedOut { peer_count };
        }

        // Don't oversleep past the deadline.
        std::thread::sleep(PEER_POLL_INTERVAL.min(deadline.saturating_duration_since(now)));
    }
}

fn panic_message(panic: Box<dyn Any + Send + 'static>) -> String {
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => match panic.downcast::<&'static str>() {
            Ok(message) => (*message).to_owned(),
            Err(_) => "non-string panic payload".to_owned(),
        },
    }
}

impl Drop for GossipTable {
    fn drop(&mut self) {
        if self.join_monitor.is_none() {
            return;
        }
        self.shutdown.store(true, Ordering::Release);
        if let Err(error) = self.join_inner() {
            tracing::error!(%error, "gossip service failed during rollback");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_wait_reports_ready_and_timeout() {
        let shutdown = AtomicBool::new(false);
        assert_eq!(
            wait_for_peers_with(|| 3, || false, &shutdown, 2, Duration::ZERO),
            PeerWaitOutcome::Ready { peer_count: 3 }
        );
        assert_eq!(
            wait_for_peers_with(|| 1, || false, &shutdown, 2, Duration::ZERO),
            PeerWaitOutcome::TimedOut { peer_count: 1 }
        );
    }

    #[test]
    fn peer_wait_is_promptly_cancellable() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let waiter_shutdown = shutdown.clone();
        let started = Instant::now();
        let waiter = std::thread::spawn(move || {
            wait_for_peers_with(|| 0, || false, &waiter_shutdown, 1, Duration::from_secs(10))
        });
        std::thread::sleep(Duration::from_millis(10));
        shutdown.store(true, Ordering::Release);

        assert_eq!(
            waiter.join().unwrap(),
            PeerWaitOutcome::Shutdown { peer_count: 0 }
        );
        assert!(started.elapsed() < Duration::from_millis(250));
    }

    #[test]
    fn peer_wait_reports_service_termination_without_waiting_for_deadline() {
        let shutdown = AtomicBool::new(false);
        let started = Instant::now();
        assert_eq!(
            wait_for_peers_with(|| 7, || true, &shutdown, 100, Duration::from_secs(10),),
            PeerWaitOutcome::ServiceTerminated { peer_count: 7 }
        );
        assert!(started.elapsed() < PEER_POLL_INTERVAL);
    }

    #[test]
    fn join_outcomes_preserve_shutdown_premature_and_panic() {
        assert_eq!(
            classify_join_result(true, Ok(Ok(()))).unwrap(),
            GossipServiceExit::Shutdown
        );
        assert!(matches!(
            classify_join_result(false, Ok(Ok(()))),
            Err(GossipServiceError::PrematureTermination)
        ));
        assert!(matches!(
            classify_join_result(false, Ok(Err(Box::new("worker failed")))),
            Err(GossipServiceError::WorkerPanic(message)) if message == "worker failed"
        ));
        assert!(matches!(
            classify_join_result(false, Err(Box::new("monitor failed"))),
            Err(GossipServiceError::MonitorPanic(message)) if message == "monitor failed"
        ));
    }
}
