//! Blocking TCP account-fetch server over a [`SnapshotReader`]. The wire
//! format lives in [`bm_wire::snapshot`]; this module is just the accept
//! loop + reader glue. No tokio.
//!
//! Three request kinds, each one-shot per connection:
//!
//! * `GetInfo` — bank slot + total account count.
//! * `GetAccounts` — N pubkeys → N records in request order
//!   (`present = 0/1` byte, then body when present).
//! * `ScanByOwner` — every account whose owner matches, streamed as
//!   `present = 1` records terminated by `present = 0`.
//!
//! `rent_epoch` is always served as `0` — the columnar store drops it
//! per the 4-file spec, and no current consumer reads it. The wire
//! format keeps the field for forward compat.

use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use bm_wire::snapshot as wire;

use crate::SnapshotReader;

/// Polling cadence for the shutdown flag during accept. Plain `TcpListener`
/// has no async cancel — a short non-blocking accept poll is the cheapest
/// way to re-check the flag without burning a CPU.
const ACCEPT_POLL: Duration = Duration::from_millis(200);

/// Sentinel rent_epoch on the wire. The columnar store drops the field;
/// downstream consumers (bm-desh sysvars + leader schedule) don't read
/// it.
const WIRE_RENT_EPOCH: u64 = 0;

pub struct SnapshotServer {
    listener: TcpListener,
    reader: Arc<SnapshotReader>,
    shutdown: Arc<AtomicBool>,
}

impl SnapshotServer {
    pub fn bind(addr: SocketAddr, reader: Arc<SnapshotReader>) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;

        Ok(Self {
            listener,
            reader,
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        self.shutdown.clone()
    }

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
                    let reader = self.reader.clone();
                    thread::Builder::new()
                        .name("bm-snap-tcp".into())
                        .spawn(move || {
                            if let Err(e) = handle_client(stream, &reader) {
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

fn handle_client(stream: TcpStream, reader: &SnapshotReader) -> io::Result<()> {
    let peer = stream.peer_addr().ok();

    let mut r = BufReader::new(stream.try_clone()?);
    let mut w = BufWriter::new(stream);

    let kind_b = wire::read_u8(&mut r)?;
    let Some(kind) = wire::RequestKind::from_u8(kind_b) else {
        tracing::warn!(?peer, kind = kind_b, "unknown request kind");
        return Ok(());
    };

    match kind {
        wire::RequestKind::GetInfo => serve_get_info(&mut w, reader, peer)?,
        wire::RequestKind::GetAccounts => serve_get_accounts(&mut r, &mut w, reader, peer)?,
        wire::RequestKind::ScanByOwner => serve_scan_by_owner(&mut r, &mut w, reader, peer)?,
    }

    w.flush()?;
    Ok(())
}

fn serve_get_info<W: Write>(
    w: &mut W,
    reader: &SnapshotReader,
    peer: Option<SocketAddr>,
) -> io::Result<()> {
    wire::write_u64(w, reader.bank_slot())?;
    wire::write_u64(w, reader.len())?;
    tracing::debug!(?peer, "GetInfo served");
    Ok(())
}

fn serve_get_accounts<R: Read, W: Write>(
    r: &mut R,
    w: &mut W,
    reader: &SnapshotReader,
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
        match reader.get(&pubkey) {
            Some(view) => {
                hits += 1;
                wire::write_u8(w, 1)?;
                wire::write_account_body(
                    w,
                    view.lamports,
                    &view.owner,
                    view.executable,
                    WIRE_RENT_EPOCH,
                    Some(view.data),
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
    reader: &SnapshotReader,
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

    let mut io_err: Option<io::Error> = None;
    let emitted = reader.scan_by_owner(&owner, |view| {
        if io_err.is_some() {
            return false;
        }
        if let Err(e) = (|| -> io::Result<()> {
            wire::write_u8(w, 1)?;
            wire::write_pubkey(w, &view.pubkey)?;
            wire::write_account_body(
                w,
                view.lamports,
                &view.owner,
                view.executable,
                WIRE_RENT_EPOCH,
                if include_data { Some(view.data) } else { None },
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
