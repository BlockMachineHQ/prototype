use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use std::net::IpAddr;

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

        // agave's `ClusterInfo::gossip_contact_info` calls `set_gossip` with the
        // user-supplied gossip_addr, then silently swallows the error if the IP
        // is unspecified — `sanitize_socket` rejects `0.0.0.0` / `::`. Result:
        // gossip works (socket binds to the unspecified interface fine), but
        // `my_contact_info().gossip()` returns None and anything reading the
        // advertised IP — TVU bind, RPC peers — explodes downstream. So if the
        // user passed an unspecified IP, ask the entrypoint's ip-echo what our
        // public IP is and advertise that instead.
        let advertise_addr = if gossip_host.ip().is_unspecified() {
            let public_ip = discover_public_ip(entrypoints, gossip_host.ip())?;
            tracing::info!(%public_ip, "discovered public IP via ip-echo");
            SocketAddr::new(public_ip, gossip_host.port())
        } else {
            gossip_host
        };

        // make_node consumes Keypair; we own it via Arc — pull it out.
        let identity = Arc::into_inner(identity)
            .ok_or_else(|| std::io::Error::other("identity Arc has outstanding references"))?;

        let exit = Arc::new(AtomicBool::new(false));
        let (service, ip_echo, cluster_info) = make_node(
            identity,
            entrypoints,
            exit.clone(),
            Some(&advertise_addr),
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

/// Walk the entrypoint list asking each one's ip-echo server for our public IP.
/// Returns the first successful response — agave's validator does the same.
fn discover_public_ip(entrypoints: &[SocketAddr], bind_ip: IpAddr) -> std::io::Result<IpAddr> {
    let mut last_err = None;
    for entrypoint in entrypoints {
        match solana_net_utils::get_public_ip_addr_with_binding(entrypoint, bind_ip) {
            Ok(ip) => return Ok(ip),
            Err(e) => {
                tracing::warn!(%entrypoint, error = %e, "ip-echo public IP discovery failed");
                last_err = Some(e);
            }
        }
    }
    Err(std::io::Error::other(format!(
        "no entrypoint reachable for public IP discovery: {:?}",
        last_err
    )))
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
