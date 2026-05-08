//! Blocking, thread-friendly wire protocol for `bin/snap`'s account-fetch
//! service. Lives here so consumers (currently `bin/desh`) can talk to a
//! running snapshot server without depending on `bm-snapshot` and its
//! `solana-accounts-db` / `tar` / `zstd` / `ureq` graph.
//!
//! ## Why not gRPC
//!
//! gRPC ⇒ tonic ⇒ tokio. The pipeline downstream of this client (gossip,
//! shred ingest, replay) is deliberately thread-based; introducing tokio
//! at the snapshot boundary would either force the whole binary into an
//! async runtime or push us into the "tokio in one corner of an otherwise
//! threaded process" trap that `solana-net-utils`' sync helpers panic on.
//!
//! ## Wire format
//!
//! All integers are little-endian. One request per connection — server
//! closes the socket after the response stream ends. No magic, no version
//! handshake, no length-prefixed frames; this is an internal service
//! between cooperating BlockMachine binaries.
//!
//! ```text
//! Request:
//!     kind: u8                  // 1=GetInfo, 2=GetAccounts, 3=ScanByOwner
//!     <body, kind-specific>
//!
//! GetInfo body:        (empty)
//! GetInfo response:
//!     bank_slot:     u64
//!     account_count: u64
//!     // server closes
//!
//! GetAccounts body:
//!     count:    u32
//!     pubkeys:  count * 32 bytes
//! GetAccounts response (one record per requested pubkey, in order):
//!     present: u8                // 0 = missing, 1 = present
//!     if present == 1: <account record>
//!     // server closes after the last record
//!
//! ScanByOwner body:
//!     owner:        32 bytes
//!     include_data: u8           // 0/1
//! ScanByOwner response (zero or more records, terminated by present=0):
//!     present: u8                // 1 = record follows, 0 = end of stream
//!     if present == 1: <account record>
//!     // server writes a final present=0 then closes
//!
//! Account record:
//!     // GetAccounts omits the pubkey (request order demuxes); ScanByOwner
//!     // includes it because the order is server-driven.
//!     pubkey:     32 bytes       // ScanByOwner only
//!     lamports:   u64
//!     owner:      32 bytes
//!     executable: u8
//!     rent_epoch: u64
//!     data_len:   u32            // u32::MAX = "data omitted"
//!     data:       data_len bytes (absent when data_len == u32::MAX)
//! ```

use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::Duration;

use solana_pubkey::Pubkey;
use thiserror::Error;

/// Hard cap on account data on the wire. Mainnet accounts can in theory
/// be ~10 MiB; clients use this to refuse corrupt/oversize records before
/// allocating.
pub const MAX_ACCOUNT_DATA_BYTES: u32 = 16 * 1024 * 1024;

/// Hard cap on a single GetAccounts request. 1M × 32 = 32 MiB inbound.
pub const MAX_PUBKEYS_PER_REQUEST: u32 = 1_000_000;

/// Sentinel `data_len` value meaning "the body of this record carries no
/// data field" (the request set `include_data = false`).
pub const DATA_OMITTED: u32 = u32::MAX;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    GetInfo = 1,
    GetAccounts = 2,
    ScanByOwner = 3,
}

impl RequestKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::GetInfo),
            2 => Some(Self::GetAccounts),
            3 => Some(Self::ScanByOwner),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    pub bank_slot: u64,
    pub account_count: u64,
}

/// One account on the wire. `data` is `None` when the request asked the
/// server to skip the body (`include_data = false`); otherwise it's the
/// full payload up to [`MAX_ACCOUNT_DATA_BYTES`]. `pubkey` is `None` for
/// GetAccounts records (request order tells the client which pubkey it is)
/// and `Some` for ScanByOwner records.
#[derive(Debug, Clone)]
pub struct SnapshotAccount {
    pub pubkey: Option<Pubkey>,
    pub lamports: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub rent_epoch: u64,
    pub data: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct OwnerScanRequest {
    pub owner: Pubkey,
    pub include_data: bool,
}

#[derive(Debug, Error)]
pub enum SnapshotWireError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("malformed: {0}")]
    Malformed(&'static str),
    #[error("account data size {0} exceeds account cap")]
    AccountDataTooLarge(u32),
}

// ---------------------------------------------------------------------------
// Low-level helpers. Re-used by the server side in bm-snapshot to keep the
// wire format defined in exactly one place.

#[inline]
pub fn write_u8<W: Write>(w: &mut W, v: u8) -> io::Result<()> {
    w.write_all(&[v])
}
#[inline]
pub fn write_u32<W: Write>(w: &mut W, v: u32) -> io::Result<()> {
    w.write_all(&v.to_le_bytes())
}
#[inline]
pub fn write_u64<W: Write>(w: &mut W, v: u64) -> io::Result<()> {
    w.write_all(&v.to_le_bytes())
}
#[inline]
pub fn write_pubkey<W: Write>(w: &mut W, p: &Pubkey) -> io::Result<()> {
    w.write_all(p.as_ref())
}

#[inline]
pub fn read_u8<R: Read>(r: &mut R) -> io::Result<u8> {
    let mut b = [0u8; 1];
    r.read_exact(&mut b)?;
    Ok(b[0])
}
#[inline]
pub fn read_u32<R: Read>(r: &mut R) -> io::Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}
#[inline]
pub fn read_u64<R: Read>(r: &mut R) -> io::Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}
#[inline]
pub fn read_pubkey<R: Read>(r: &mut R) -> io::Result<Pubkey> {
    let mut b = [0u8; 32];
    r.read_exact(&mut b)?;
    Ok(Pubkey::new_from_array(b))
}

/// Write the body of an account record. Whether to write the leading
/// pubkey is the caller's call (GetAccounts: no, ScanByOwner: yes).
pub fn write_account_body<W: Write>(
    w: &mut W,
    lamports: u64,
    owner: &Pubkey,
    executable: bool,
    rent_epoch: u64,
    data: Option<&[u8]>,
) -> io::Result<()> {
    write_u64(w, lamports)?;
    write_pubkey(w, owner)?;
    write_u8(w, executable as u8)?;
    write_u64(w, rent_epoch)?;
    match data {
        Some(bytes) => {
            let len = u32::try_from(bytes.len())
                .map_err(|_| io::Error::other("account data size exceeds u32::MAX"))?;
            write_u32(w, len)?;
            w.write_all(bytes)?;
        }
        None => write_u32(w, DATA_OMITTED)?,
    }
    Ok(())
}

fn read_account_body<R: Read>(
    r: &mut R,
    pubkey: Option<Pubkey>,
) -> Result<SnapshotAccount, SnapshotWireError> {
    let lamports = read_u64(r)?;
    let owner = read_pubkey(r)?;
    let exec_b = read_u8(r)?;
    let executable = match exec_b {
        0 => false,
        1 => true,
        _ => return Err(SnapshotWireError::Malformed("executable not 0/1")),
    };
    let rent_epoch = read_u64(r)?;
    let data_len = read_u32(r)?;
    let data = if data_len == DATA_OMITTED {
        None
    } else {
        if data_len > MAX_ACCOUNT_DATA_BYTES {
            return Err(SnapshotWireError::AccountDataTooLarge(data_len));
        }
        let mut buf = vec![0u8; data_len as usize];
        r.read_exact(&mut buf)?;
        Some(buf)
    };
    Ok(SnapshotAccount {
        pubkey,
        lamports,
        owner,
        executable,
        rent_epoch,
        data,
    })
}

// ---------------------------------------------------------------------------
// Blocking client.

pub struct SnapshotClient {
    addr: SocketAddr,
    connect_timeout: Duration,
    read_timeout: Option<Duration>,
}

impl SnapshotClient {
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            connect_timeout: Duration::from_secs(10),
            read_timeout: Some(Duration::from_secs(60)),
        }
    }

    pub fn with_connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = d;
        self
    }

    pub fn with_read_timeout(mut self, d: Option<Duration>) -> Self {
        self.read_timeout = d;
        self
    }

    fn connect(&self, kind: RequestKind) -> Result<TcpStream, SnapshotWireError> {
        let stream = TcpStream::connect_timeout(&self.addr, self.connect_timeout)?;
        if let Some(d) = self.read_timeout {
            stream.set_read_timeout(Some(d))?;
        }
        // Tiny request bytes; let the kernel coalesce.
        let _ = stream.set_nodelay(false);
        let mut s = &stream;
        write_u8(&mut s, kind as u8)?;
        Ok(stream)
    }

    pub fn get_info(&self) -> Result<SnapshotInfo, SnapshotWireError> {
        let stream = self.connect(RequestKind::GetInfo)?;
        let mut r = BufReader::new(&stream);
        let bank_slot = read_u64(&mut r)?;
        let account_count = read_u64(&mut r)?;
        let _ = stream.shutdown(Shutdown::Both);
        Ok(SnapshotInfo {
            bank_slot,
            account_count,
        })
    }

    /// Returns one slot per requested pubkey, in request order. `None`
    /// means the server didn't have that account in the snapshot.
    pub fn get_accounts(
        &self,
        pubkeys: &[Pubkey],
    ) -> Result<Vec<Option<SnapshotAccount>>, SnapshotWireError> {
        let stream = self.connect(RequestKind::GetAccounts)?;
        {
            let mut w = BufWriter::new(&stream);
            let count = u32::try_from(pubkeys.len())
                .map_err(|_| io::Error::other("pubkey count exceeds u32::MAX"))?;
            write_u32(&mut w, count)?;
            for pk in pubkeys {
                write_pubkey(&mut w, pk)?;
            }
            w.flush()?;
        }

        let mut r = BufReader::new(&stream);
        let mut out = Vec::with_capacity(pubkeys.len());
        for _ in 0..pubkeys.len() {
            let present = read_u8(&mut r)?;
            match present {
                0 => out.push(None),
                1 => out.push(Some(read_account_body(&mut r, None)?)),
                _ => return Err(SnapshotWireError::Malformed("present not 0/1")),
            }
        }
        let _ = stream.shutdown(Shutdown::Both);
        Ok(out)
    }

    /// Streaming owner scan. The closure runs once per account; if it
    /// returns `Err`, the scan stops and the error propagates. Returns the
    /// total number of accounts emitted.
    pub fn scan_by_owner<F>(
        &self,
        request: &OwnerScanRequest,
        mut on_account: F,
    ) -> Result<u64, SnapshotWireError>
    where
        F: FnMut(SnapshotAccount) -> Result<(), SnapshotWireError>,
    {
        let stream = self.connect(RequestKind::ScanByOwner)?;
        {
            let mut w = BufWriter::new(&stream);
            write_pubkey(&mut w, &request.owner)?;
            write_u8(&mut w, request.include_data as u8)?;
            w.flush()?;
        }

        let mut r = BufReader::new(&stream);
        let mut total: u64 = 0;
        loop {
            let present = read_u8(&mut r)?;
            match present {
                0 => break,
                1 => {
                    let pk = read_pubkey(&mut r)?;
                    let acct = read_account_body(&mut r, Some(pk))?;
                    total += 1;
                    on_account(acct)?;
                }
                _ => return Err(SnapshotWireError::Malformed("present not 0/1")),
            }
        }
        let _ = stream.shutdown(Shutdown::Both);
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn roundtrip_account_body_with_data() {
        let mut buf = Vec::new();
        write_account_body(
            &mut buf,
            42,
            &Pubkey::new_from_array([2u8; 32]),
            true,
            7,
            Some(&[9, 8, 7, 6]),
        )
        .unwrap();
        let mut cur = Cursor::new(&buf);
        let a = read_account_body(&mut cur, None).unwrap();
        assert_eq!(a.lamports, 42);
        assert_eq!(a.owner, Pubkey::new_from_array([2u8; 32]));
        assert!(a.executable);
        assert_eq!(a.rent_epoch, 7);
        assert_eq!(a.data.as_deref(), Some(&[9u8, 8, 7, 6][..]));
    }

    #[test]
    fn roundtrip_account_body_without_data() {
        let mut buf = Vec::new();
        write_account_body(&mut buf, 0, &Pubkey::default(), false, 0, None).unwrap();
        let mut cur = Cursor::new(&buf);
        let a = read_account_body(&mut cur, None).unwrap();
        assert!(a.data.is_none());
    }
}
