use std::{
    net::{IpAddr, SocketAddr, UdpSocket},
    sync::Arc,
};

use solana_gossip::cluster_info::ClusterInfo;
use solana_net_utils::{
    PortRange,
    sockets::{SocketConfiguration, multi_bind_in_range_with_config},
};

/// How the TVU receive sockets are sourced.
#[derive(Clone, Copy, Debug)]
pub enum TvuIngress {
    /// Validator-style turbine reception: multi-bind `num_sockets` UDP sockets
    /// (SO_REUSEPORT, one per receiver thread so the kernel fans packets across
    /// CPUs) within `port_range` on the gossip-advertised IP, and advertise the
    /// bound port via gossip ContactInfo so cluster leaders broadcast turbine
    /// directly to us. Receives the full turbine firehose.
    Turbine {
        port_range: PortRange,
        num_sockets: usize,
    },
    /// Jito ShredStream reception: bind `num_sockets` sockets on the single
    /// explicit `bind_addr` — a (loopback) port a local jito-shredstream-proxy
    /// forwards the cluster's shreds to — and do NOT advertise a TVU socket.
    /// Because TVU is never advertised, the cluster does not also send us the
    /// broad turbine stream, so inbound packet volume (and the kernel drops /
    /// wrong-window prefilter discards that scale with it) collapses to just the
    /// proxy's deduplicated forward. Gossip stays connected (repair-peer
    /// discovery, shred_version) but our TVU endpoint is private.
    Jito {
        bind_addr: SocketAddr,
        num_sockets: usize,
    },
}

pub struct TvuSockets {
    pub sockets: Vec<Arc<UdpSocket>>,
    /// The locally-bound TVU address. For [`TvuIngress::Turbine`] this is also
    /// what was advertised via gossip; for [`TvuIngress::Jito`] it is just the
    /// private bind address (nothing was advertised).
    pub advertised: SocketAddr,
}

impl TvuSockets {
    /// Bind TVU receive sockets per `ingress`. For [`TvuIngress::Turbine`] the bound
    /// port is advertised via gossip ContactInfo — the advertised IP is taken from
    /// the gossip ContactInfo so a misconfigured `--gossip-host` blows up
    /// consistently across both planes instead of half-working. For
    /// [`TvuIngress::Jito`] nothing is advertised; the proxy is the sole shred
    /// source. The prefilter's `shred_version` is taken from `cluster_info` by the
    /// caller in both modes (gossip is connected either way).
    ///
    /// Note: agave (beta.7 and 4.1.1 alike) does NOT advertise a separate
    /// TVU-forwards endpoint in
    /// ContactInfo (`set_tvu` exists, `set_tvu_forwards` does not). Leaders broadcast
    /// directly to TVU; TVU-forwards is only used by retransmit relayers, which we
    /// don't run.
    pub fn bind(
        ingress: TvuIngress,
        cluster_info: &ClusterInfo,
        recv_buffer_size: Option<usize>,
    ) -> std::io::Result<Self> {
        let mut config = SocketConfiguration::default();
        if let Some(size) = recv_buffer_size {
            config = config.recv_buffer_size(size);
        }

        match ingress {
            TvuIngress::Turbine {
                port_range,
                num_sockets,
            } => {
                let advertise_ip = cluster_info
                    .my_contact_info()
                    .gossip()
                    .ok_or_else(|| {
                        std::io::Error::other(
                            "ContactInfo has no gossip socket — gossip not started?",
                        )
                    })?
                    .ip();
                let bind_ip = match advertise_ip {
                    IpAddr::V4(_) => IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
                    IpAddr::V6(_) => IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
                };
                let (port, sockets) =
                    multi_bind_in_range_with_config(bind_ip, port_range, config, num_sockets)?;
                let advertise = SocketAddr::new(advertise_ip, port);
                cluster_info
                    .set_tvu_socket(advertise)
                    .map_err(|e| std::io::Error::other(format!("set_tvu_socket: {e:?}")))?;
                let sockets: Vec<Arc<UdpSocket>> = sockets.into_iter().map(Arc::new).collect();
                Ok(TvuSockets {
                    sockets,
                    advertised: advertise,
                })
            }
            TvuIngress::Jito {
                bind_addr,
                num_sockets,
            } => {
                // Bind exactly `bind_addr`'s port via a single-port range (lo < hi
                // required), all `num_sockets` sharing it through SO_REUSEPORT. No
                // gossip advertise: the proxy is the only thing sending here.
                let port = bind_addr.port();
                let port_range: PortRange = (port, port.saturating_add(1));
                let (bound_port, sockets) = multi_bind_in_range_with_config(
                    bind_addr.ip(),
                    port_range,
                    config,
                    num_sockets,
                )?;
                let bound = SocketAddr::new(bind_addr.ip(), bound_port);
                let sockets: Vec<Arc<UdpSocket>> = sockets.into_iter().map(Arc::new).collect();
                Ok(TvuSockets {
                    sockets,
                    advertised: bound,
                })
            }
        }
    }
}
