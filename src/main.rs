use std::{
    net::UdpSocket,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use clap::Parser;
use cli::CliArgs;
use solana_gossip::{
    cluster_info::ClusterInfo, contact_info::ContactInfo, gossip_service::GossipService,
};
use solana_net_utils::{SocketAddrSpace, bind_in_range, sockets};
use solana_signer::Signer;

pub mod cli;
pub mod gossip;
pub mod snapshot;

// Current solana stable shread version
pub const SHRED_VERSION: u16 = 50093;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // init env
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    // parse cli
    let CliArgs {
        entrypoints,
        gossip_host,
        identity,
        wait,
    } = CliArgs::try_parse()?;

    // log entry points
    tracing::info!(?entrypoints, "Getting ");

    let (exit, cluster_info) = {
        let exit = Arc::new(AtomicBool::new(false));
        let gossip_socket = UdpSocket::bind(gossip_host)?;

        let contact_info = ClusterInfo::gossip_contact_info(
            identity.pubkey(),
            gossip_socket.local_addr()?,
            SHRED_VERSION,
        );

        let cluster_info = Arc::new(ClusterInfo::new(
            contact_info,
            identity,
            SocketAddrSpace::Global,
        ));

        cluster_info.set_entrypoints(
            entrypoints
                .iter()
                .map(ContactInfo::new_gossip_entry_point)
                .collect::<Vec<_>>(),
        );

        GossipService::new(
            &cluster_info,
            None,
            Arc::new([gossip_socket]),
            None,
            true,
            None,
            exit.clone(),
        );

        (exit, cluster_info)
    };

    // sleep on the current thread waiting for the gossip exchange
    // this method is very dumb and naive, I don't own the fools in
    // agave for their ass code so it is what it is
    //
    // Future look into re writing the gossip service to be asynchronous
    // and benchmark results should be interesting
    {
        // make this a little smarter instead of waiting like 
        // a dumb fuck
        std::thread::sleep(wait);
    }

    // alright lets see what we got 

    Ok(())
}
