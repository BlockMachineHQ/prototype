//! Blocking TCP account-fetch server over a [`SnapshotTable`]. The wire
//! format lives in [`bm_wire::snapshot`]; this module is just the accept
//! loop + table glue. No tokio.
//!
//! Three request kinds, each one-shot per connection:
//!
//! * `GetInfo` — bank slot + total account count.
//! * `GetAccounts` — N pubkeys → N records in request order
//!   (`present = 0/1` byte, then body when present).
//! * `ScanByOwner` — every account whose owner matches, streamed as
//!   `present = 1` records terminated by `present = 0`.
//!
//! See `bm_wire::snapshot` doc-comment for the field-level layout.

use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use bm_wire::snapshot as wire;
use solana_account::ReadableAccount;

use crate::SnapshotTable;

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

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = BufWriter::new(stream);

    let kind_b = wire::read_u8(&mut reader)?;
    let Some(kind) = wire::RequestKind::from_u8(kind_b) else {
        // Unknown kind — drop the connection. No error frame; this is the
        // sole signaling we do for protocol mismatches.
        tracing::warn!(?peer, kind = kind_b, "unknown request kind");
        return Ok(());
    };

    match kind {
        wire::RequestKind::GetInfo => serve_get_info(&mut writer, table, peer)?,
        wire::RequestKind::GetAccounts => {
            serve_get_accounts(&mut reader, &mut writer, table, peer)?
        }
        wire::RequestKind::ScanByOwner => {
            serve_scan_by_owner(&mut reader, &mut writer, table, peer)?
        }
    }

    writer.flush()?;
    Ok(())
}

fn serve_get_info<W: Write>(
    w: &mut W,
    table: &SnapshotTable,
    peer: Option<SocketAddr>,
) -> io::Result<()> {
    wire::write_u64(w, table.bank_slot())?;
    wire::write_u64(w, table.len() as u64)?;
    tracing::debug!(?peer, "GetInfo served");
    Ok(())
}

fn serve_get_accounts<R: Read, W: Write>(
    r: &mut R,
    w: &mut W,
    table: &SnapshotTable,
    peer: Option<SocketAddr>,
) -> io::Result<()> {
    let count = wire::read_u32(r)?;
    if count > wire::MAX_PUBKEYS_PER_REQUEST {
        tracing::warn!(?peer, count, "GetAccounts count over cap; dropping");
        return Ok(());
    }

    let mut hits: u64 = 0;
    for _ in 0..count {
        let pubkey = wire::read_pubkey(r)?;
        match table.get(&pubkey) {
            Some(account) => {
                hits += 1;
                wire::write_u8(w, 1)?;
                wire::write_account_body(
                    w,
                    account.lamports(),
                    account.owner(),
                    account.executable(),
                    account.rent_epoch(),
                    Some(account.data()),
                )?;
            }
            None => {
                wire::write_u8(w, 0)?;
            }
        }
    }
    tracing::debug!(?peer, count, hits, "GetAccounts served");
    Ok(())
}

fn serve_scan_by_owner<R: Read, W: Write>(
    r: &mut R,
    w: &mut W,
    table: &SnapshotTable,
    peer: Option<SocketAddr>,
) -> io::Result<()> {
    let owner = wire::read_pubkey(r)?;
    let include_data = match wire::read_u8(r)? {
        0 => false,
        1 => true,
        _ => {
            tracing::warn!(?peer, "ScanByOwner include_data not 0/1; dropping");
            return Ok(());
        }
    };

    // The scan callback writes records straight onto the wire. Errors on
    // the socket abort the scan via `keep_going = false`.
    let mut io_err: Option<io::Error> = None;
    let emitted = table.scan_by_owner(&owner, |acct| {
        if io_err.is_some() {
            return false;
        }
        if let Err(e) = (|| -> io::Result<()> {
            wire::write_u8(w, 1)?;
            wire::write_pubkey(w, acct.pubkey)?;
            wire::write_account_body(
                w,
                acct.lamports,
                acct.owner,
                acct.executable,
                acct.rent_epoch,
                if include_data { acct.data } else { None },
            )?;
            Ok(())
        })() {
            io_err = Some(e);
            return false;
        }
        true
    });

    if let Some(e) = io_err {
        return Err(e);
    }

    // End-of-stream marker.
    wire::write_u8(w, 0)?;
    tracing::info!(
        ?peer,
        owner = %owner,
        emitted,
        include_data,
        "ScanByOwner served",
    );
    Ok(())
}
