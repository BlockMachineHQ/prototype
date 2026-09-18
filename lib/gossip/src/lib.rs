use std::{
    net::SocketAddr,
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use solana_gossip::{
    cluster_info::ClusterInfo, contact_info::ContactInfo, gossip_service::GossipService,
};
use solana_keypair::Keypair;
use solana_net_utils::SocketAddrSpace;
use solana_signer::Signer;

/// How often to poll CRDS while waiting for peers.
const PEER_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Connects to gossip to populate `ClusterInfo`. An unspecified gossip host
/// binds the wildcard and advertises the entrypoint-discovered public IP; a
/// specific gossip host is both bind and advertised address.
pub struct GossipTable {
    cluster_info: Arc<ClusterInfo>,
    handle: GossipService,
    exit: Arc<AtomicBool>,
}

impl Deref for GossipTable {
    type Target = Arc<ClusterInfo>;

    fn deref(&self) -> &Self::Target {
        &self.cluster_info
    }
}

impl GossipTable {
    /// Connect to the gossip network
    pub fn connect(
        id_kp: Arc<Keypair>,
        entrypoints: &[SocketAddr],
        gossip_host: SocketAddr,
    ) -> std::io::Result<Self> {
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

        // Bind and advertised address. An unspecified gossip host binds the
        // wildcard (matching native validators) but ContactInfo must advertise
        // a real IP or ContactInfo::gossip() stays None and turbine/repair
        // peers cannot address us. Discover the public IP via the entrypoints'
        // ip-echo servers, like Agave's validator does.
        let (bind_addr, advertise_addr) = if gossip_host.ip().is_unspecified() {
            let public_ip = entrypoints
                .iter()
                .find_map(|entrypoint| {
                    match solana_net_utils::get_public_ip_addr_with_binding(
                        entrypoint,
                        gossip_host.ip(),
                    ) {
                        Ok(ip) => Some(ip),
                        Err(e) => {
                            tracing::warn!(%entrypoint, error = %e, "ip-echo probe failed");
                            None
                        }
                    }
                })
                .ok_or_else(|| {
                    std::io::Error::other(format!(
                        "no entrypoint answered the ip-echo probe (tried {entrypoints:?}); \
                         pass --gossip-host <public-ip>:<port> to advertise explicitly"
                    ))
                })?;
            (gossip_host, SocketAddr::new(public_ip, gossip_host.port()))
        } else {
            (gossip_host, gossip_host)
        };
        tracing::info!(bind = %bind_addr, advertise = %advertise_addr, "gossip addresses");

        // get the shred version from the network
        // we don't compute ours but we may have to
        let contact_info = ClusterInfo::gossip_contact_info(id_pk, advertise_addr, shred_version);

        // Configure and open a UDP socket
        let gossip_socket = {
            // Create a new UDP Socket
            let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None)?;

            // 2. Enable SO_REUSEPORT (Unix-only)
            #[cfg(unix)]
            sock.set_reuse_port(true)?;
            sock.set_nonblocking(true)?;

            // Bind the socket
            sock.bind(&socket2::SockAddr::from(bind_addr))?;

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

        // Spawn the gossip service
        let exit = Arc::new(AtomicBool::new(false));
        let handle = GossipService::new(
            &cluster_info,
            None,
            gossip_sockets,
            None,
            None,
            true,
            None,
            exit.clone(),
        );

        Ok(Self {
            cluster_info,
            handle,
            exit,
        })
    }

    /// Poll CRDS until `discovery_target` peers are visible, `discovery_timeout`
    /// elapses, or shutdown is requested.
    pub fn wait_for_peers(&self, discovery_target: usize, discovery_timeout: Duration) {
        let deadline = Instant::now() + discovery_timeout;

        loop {
            let peer_count = self.cluster_info.gossip_peers().len();
            tracing::info!(
                peers = peer_count,
                target = discovery_target,
                "populating CRDS"
            );

            if self.exit.load(Ordering::Relaxed) {
                tracing::info!(peers = peer_count, "wait_for_peers aborted by shutdown");
                return;
            }

            if peer_count >= discovery_target {
                tracing::info!(
                    peers = peer_count,
                    target = discovery_target,
                    "CRDS populated"
                );
                return;
            }

            let now = Instant::now();

            if now >= deadline {
                tracing::warn!(
                    peers = peer_count,
                    target = discovery_target,
                    "wait_for_peers deadline elapsed"
                );
                return;
            }

            // Don't oversleep past the deadline.
            std::thread::sleep(PEER_POLL_INTERVAL.min(deadline.saturating_duration_since(now)));
        }
    }

    // Shut down the gossip service
    pub fn shutdown(self) {
        self.exit.store(true, Ordering::Relaxed);

        if let Err(e) = self.handle.join() {
            tracing::warn!(?e, "gossip service join failed");
        }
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
