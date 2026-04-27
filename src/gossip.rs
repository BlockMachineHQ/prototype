use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use solana_gossip::{
    cluster_info::ClusterInfo,
    gossip_service::{GossipService, make_node},
};
use solana_keypair::Keypair;
use solana_net_utils::SocketAddrSpace;
use solana_signer::Signer;

pub struct Spy {
    pub cluster_info: Arc<ClusterInfo>,
    service: GossipService,
    exit: Arc<AtomicBool>,
    _ip_echo: Option<std::net::TcpListener>,
}

impl Spy {
    /// Join gossip on `entrypoints` with `identity` bound to `gossip_host`.
    /// Discovers the cluster's shred_version from the first reachable entrypoint
    /// before advertising ourselves — wrong shred_version = nobody talks to us.
    pub fn start(
        identity: Arc<Keypair>,
        entrypoints: &[SocketAddr],
        gossip_host: SocketAddr,
    ) -> std::io::Result<Self> {
        tracing::info!(pubkey = %identity.pubkey(), "spy identity");

        let shred_version = solana_net_utils::get_cluster_shred_version(&entrypoints[0])
            .map_err(|e| std::io::Error::other(format!("get_cluster_shred_version: {e}")))?;
        tracing::info!(shred_version, "discovered cluster shred_version");

        // make_node consumes Keypair; we own it via Arc — pull it out.
        let identity = Arc::into_inner(identity)
            .ok_or_else(|| std::io::Error::other("identity Arc has outstanding references"))?;

        let exit = Arc::new(AtomicBool::new(false));
        let (service, ip_echo, cluster_info) = make_node(
            identity,
            entrypoints,
            exit.clone(),
            Some(&gossip_host),
            shred_version,
            true,
            SocketAddrSpace::Global,
        );

        Ok(Self {
            cluster_info,
            service,
            exit,
            _ip_echo: ip_echo,
        })
    }

    /// Poll CRDS until `target` peers are visible or `timeout` elapses.
    /// Logs progress every 5s.
    pub async fn wait_for_peers(&self, target: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut last_log = Instant::now();
        loop {
            let n = self.cluster_info.all_peers().len();
            if n >= target {
                tracing::info!(peers = n, target, "CRDS populated");
                return;
            }
            if Instant::now() >= deadline {
                tracing::warn!(
                    peers = n,
                    target,
                    "wait deadline elapsed before reaching target"
                );
                return;
            }
            if last_log.elapsed() >= Duration::from_secs(5) {
                tracing::info!(peers = n, target, "populating CRDS");
                last_log = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    pub fn shutdown(self) {
        self.exit.store(true, Ordering::Relaxed);
        if let Err(e) = self.service.join() {
            tracing::warn!(?e, "gossip service join failed");
        }
    }
}

pub fn print_peers(cluster_info: &ClusterInfo) {
    let peers = cluster_info.all_peers();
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
