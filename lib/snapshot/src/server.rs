//! Plain TCP account-fetch server over a [`SnapshotTable`].
//!
//! No gRPC, no protobuf, no streaming — one request, one response, drop
//! connection. The cold-tier "give me these accounts from the snapshot"
//! RPC; the hot-tier Yellowstone surface lives elsewhere.
//!
//! Wire format (little-endian throughout):
//!
//! ```text
//! request:
//!     count: u32
//!     pubkeys: count * 32 bytes
//!
//! response (in request order, one entry per requested pubkey):
//!     present: u8                  // 0 = missing, 1 = present
//!     if present == 1:
//!         lamports:    u64
//!         owner:       32 bytes
//!         executable:  u8
//!         rent_epoch:  u64
//!         data_len:    u32
//!         data:        data_len bytes
//! ```
//!
//! Order matches the request, so the client demuxes by position. There is
//! no per-record framing beyond the presence flag — a missing account is
//! one byte on the wire.

use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use solana_account::ReadableAccount;
use solana_pubkey::Pubkey;

use crate::SnapshotTable;

/// Hard cap on a single request. 32 bytes × 1M = 32 MB inbound, generous
/// for "fetch a working set" without giving a hostile client a free
/// unbounded allocation.
const MAX_PUBKEYS_PER_REQUEST: u32 = 1_000_000;

/// Polling cadence for the shutdown flag during accept. Plain `TcpListener`
/// has no async cancel — a short non-blocking accept poll is the cheapest
/// way to re-check the flag without burning a CPU.
const ACCEPT_POLL: Duration = Duration::from_millis(200);

pub struct SnapshotServer {
    listener: TcpListener,
    table: Arc<SnapshotTable>,
    shutdown: Arc<AtomicBool>,
}

impl SnapshotServer {
    pub fn bind(addr: SocketAddr, table: Arc<SnapshotTable>) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            table,
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        self.shutdown.clone()
    }

    /// Blocking accept loop. Spawns a thread per accepted connection and
    /// returns when [`SnapshotServer::shutdown_handle`] flips true.
    pub fn run(self) -> io::Result<()> {
        let bound = self.listener.local_addr()?;
        tracing::info!(addr = %bound, "snapshot tcp server listening");

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                break;
            }
            match self.listener.accept() {
                Ok((stream, peer)) => {
                    if let Err(e) = stream.set_nonblocking(false) {
                        tracing::warn!(error = %e, "set_nonblocking(false) failed; dropping conn");
                        continue;
                    }
                    let table = self.table.clone();
                    thread::Builder::new()
                        .name("bm-snap-tcp".into())
                        .spawn(move || {
                            if let Err(e) = handle_client(stream, &table) {
                                tracing::warn!(%peer, error = %e, "client handler ended");
                            }
                        })?;
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(ACCEPT_POLL);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "accept error");
                }
            }
        }
        tracing::info!(addr = %bound, "snapshot tcp server stopped");
        Ok(())
    }
}

fn handle_client(stream: TcpStream, table: &SnapshotTable) -> io::Result<()> {
    let peer = stream.peer_addr().ok();

    // Open network reader and writer
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = BufWriter::new(stream);

    // Number of addresses
    let count = {
        let mut count_buf = [0u8; 4];
        reader.read_exact(&mut count_buf)?;
        u32::from_le_bytes(count_buf)
    };

    if count > MAX_PUBKEYS_PER_REQUEST {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("requested {count} pubkeys exceeds cap {MAX_PUBKEYS_PER_REQUEST}"),
        ));
    }

    let mut hits = 0;
    let mut key_buf = [0u8; 32];

    for _ in 0..count {
        // read the pubkey
        reader.read_exact(&mut key_buf)?;
        let pubkey = Pubkey::new_from_array(key_buf);

        // get the entry for the pubkey
        match table.get(&pubkey) {
            Some(account) => {
                hits += 1;
                writer.write_all(&[1u8])?;
                writer.write_all(&account.lamports().to_le_bytes())?;
                writer.write_all(account.owner().as_ref())?;
                writer.write_all(&[account.executable() as u8])?;
                writer.write_all(&account.rent_epoch().to_le_bytes())?;
                let data = account.data();
                let data_len = u32::try_from(data.len()).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("account data {} bytes exceeds u32::MAX", data.len()),
                    )
                })?;
                writer.write_all(&data_len.to_le_bytes())?;
                writer.write_all(data)?;
            }
            None => {
                writer.write_all(&[0u8])?;
            }
        }

        writer.flush()?;
    }

    tracing::info!(?peer, total = count, hits, "request served");

    Ok(())
}
