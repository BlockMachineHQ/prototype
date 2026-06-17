use std::{
    net::{IpAddr, SocketAddr, UdpSocket},
    sync::Arc,
};

use solana_gossip::cluster_info::ClusterInfo;
use solana_net_utils::{
    PortRange,
    sockets::{SocketConfiguration, multi_bind_in_range_with_config},
};

/// Bind one or more UDP sockets for TVU and advertise the bound port via gossip
/// ContactInfo. The advertised IP is taken from the gossip ContactInfo so a
/// misconfigured `--gossip-host` blows up consistently across both planes
/// instead of half-working.
///
/// `num_sockets` matches what real validators do — multiple sockets on the same
/// port via SO_REUSEPORT, one per TVU receiver thread, so the kernel can fan
/// packets across CPUs. On platforms that lack SO_REUSEPORT (windows/ios) the
/// helper transparently falls back to a single socket.
///
/// Note: beta.7 does NOT advertise a separate TVU-forwards endpoint in
/// ContactInfo (`set_tvu` exists, `set_tvu_forwards` does not — see
/// `solana_gossip::contact_info` macro expansions). Leaders broadcast directly
/// to TVU; TVU-forwards is only used by retransmit relayers, which we don't run.
pub fn bind_tvu(
    cluster_info: &ClusterInfo,
    port_range: PortRange,
    num_sockets: usize,
    recv_buffer_size: Option<usize>,
) -> std::io::Result<TvuSockets> {
    let advertise_ip = cluster_info
        .my_contact_info()
        .gossip()
        .ok_or_else(|| {
            std::io::Error::other("ContactInfo has no gossip socket — gossip not started?")
        })?
        .ip();

    let bind_ip = match advertise_ip {
        IpAddr::V4(_) => IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
    };

    let mut config = SocketConfiguration::default();
    if let Some(size) = recv_buffer_size {
        config = config.recv_buffer_size(size);
    }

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

pub struct TvuSockets {
    pub sockets: Vec<Arc<UdpSocket>>,
    pub advertised: SocketAddr,
}
