use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs}, str::FromStr, sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    }, thread, time::Duration
};

use solana_gossip::{
    cluster_info::ClusterInfo,
    gossip_service::{GossipService, make_node},
};
use solana_keypair::Keypair;
use solana_net_utils::SocketAddrSpace;
use solana_pubkey::Pubkey;
use solana_signer::Signer;

pub struct Spy {
    pub cluster_info: Arc<ClusterInfo>,
    service: GossipService,
    exit: Arc<AtomicBool>,
    _ip_echo: Option<std::net::TcpListener>,
}

impl Spy {
    pub fn start(identity: Keypair, entrypoints: &[SocketAddr], gossip_host: SocketAddr) -> std::io::Result<Self> {
        tracing::info!(%identity, "spy identity");

        // Mainnet reje%cts nodes whose shred_version doesn't match the cluster.
        // Fetch it from the first entrypoint via the ip-echo TCP service.
        let shred_version = solana_net_utils::get_cluster_shred_version(&entrypoints[0])
            .map_err(|e| std::io::Error::other(format!("get_cluster_shred_version: {e}")))?;

        // Log the cluster shred version
        tracing::info!(shred_version, "discovered cluster shred_version");

        let exit = Arc::new(AtomicBool::new(false));

        let (service, ip_echo, cluster_info) = make_node(
            keypair,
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

pub fn sleep_with_progress(dur: Duration) {
    let step = Duration::from_secs(5);
    let mut left = dur;
    while left > Duration::ZERO {
        let s = step.min(left);
        thread::sleep(s);
        left = left.saturating_sub(s);
        tracing::info!(remaining_secs = left.as_secs(), "populating gossip table");
    }
}
