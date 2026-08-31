//! Offline carving of the Phase 0 passive interface captures into fixture
//! evidence: parse raw pcap files (classic pcap, `LINUX_SLL2` link type as
//! produced by the 2026-08-31 P1/A1 tcpdump legs), classify UDP payloads by
//! the bm ingress ports, and emit per-stream summaries plus a sampled raw
//! payload corpus for offline fixture crafting.
//!
//! Deliberately dependency-free: pcap/SLL2/IP/UDP headers are small fixed
//! layouts and hand-rolled here so the tool can run anywhere the captures
//! live (P1/A1) without pulling a packet-crates dependency into the lock.
//! Deep protocol decoding (shred framing, gossip vote transactions) is the
//! next iteration; this cut answers the carving questions that gate it:
//! what arrived, at what rate, in what sizes, from whom, and with how much
//! byte-level duplication.
//!
//! Capture provenance convention: manifests written next to the pcaps name
//! host, filter, window, and the bm runtime state; see
//! `docs/reports/` and STATUS.md for the 2026-08-31 session.

use std::collections::HashMap;
use std::io::Read;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Classified capture streams, keyed by the ingress role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Stream {
    /// Jito/turbine shred fanout (bm `--jito-bind`, default udp/8001).
    Shred,
    /// Repair request/response traffic (bm `--repair-port`, default udp/9001).
    Repair,
    /// Gossip (bm `--gossip-host`, default udp/8002) — raw vote
    /// transactions ride inside gossip messages.
    Gossip,
    /// Anything else the pcap contains.
    Other,
}

impl Stream {
    fn classify(src_port: u16, dst_port: u16, shred: u16, repair: u16, gossip: u16) -> Stream {
        if dst_port == shred || src_port == shred {
            Stream::Shred
        } else if dst_port == repair || src_port == repair {
            Stream::Repair
        } else if dst_port == gossip || src_port == gossip {
            Stream::Gossip
        } else {
            Stream::Other
        }
    }
}

/// One captured UDP datagram.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Packet {
    pub stream: Stream,
    pub ts_us: u64,
    pub src: [u8; 4],
    pub dst: [u8; 4],
    pub src_port: u16,
    pub dst_port: u16,
    pub payload: Vec<u8>,
}

/// Per-stream aggregate over one pcap file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamStats {
    pub packets: u64,
    pub bytes: u64,
    pub distinct_peers: usize,
    /// Payload sizes observed (min/max) and the count of payloads that are
    /// byte-identical to an earlier payload in the same stream (dedup
    /// evidence: upstream proxies deduplicate the Jito stream).
    pub min_payload: Option<usize>,
    pub max_payload: usize,
    pub duplicate_payloads: u64,
}

/// Carve result for one pcap file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CarveSummary {
    pub file: String,
    pub packets: Vec<Packet>,
    pub streams: HashMap<String, StreamStats>,
}

/// Port layout used for classification (P1/A1 2026-08-31 captures).
pub const CAPTURE_PORTS: (u16, u16, u16) = (8001, 9001, 8002);

#[derive(Debug)]
pub enum CarveError {
    Io(std::io::Error),
    Truncated(&'static str),
    Unsupported { magic: u32, endian: bool },
    UnsupportedLinkType(u16),
}

impl std::fmt::Display for CarveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CarveError::Io(e) => write!(f, "io error: {e}"),
            CarveError::Truncated(what) => write!(f, "truncated pcap: {what}"),
            CarveError::Unsupported { magic, endian } => {
                write!(f, "unsupported pcap magic {magic:08x} (endian={endian})")
            }
            CarveError::UnsupportedLinkType(t) => write!(f, "unsupported link type {t}"),
        }
    }
}

impl std::error::Error for CarveError {}

impl From<std::io::Error> for CarveError {
    fn from(e: std::io::Error) -> Self {
        CarveError::Io(e)
    }
}

/// Parse a classic pcap file (LINKTYPE_LINUX_SLL2, IPv4/UDP records only;
/// anything else in the file is skipped).
pub fn carve_file(path: &Path) -> Result<CarveSummary, CarveError> {
    let mut data = Vec::new();
    std::fs::File::open(path)?.read_to_end(&mut data)?;
    carve_bytes(&data, path.to_string_lossy().as_ref())
}

/// Byte-level pcap parser; also exercised by the synthetic-pcap unit test.
pub fn carve_bytes(data: &[u8], file: &str) -> Result<CarveSummary, CarveError> {
    if data.len() < 24 {
        return Err(CarveError::Truncated("global header"));
    }
    let be = |b: &[u8]| u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
    let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let (magic, endian) = match le(&data[0..4]) {
        0xa1b2c3d4 => (0xa1b2c3d4, false),
        m => match be(&data[0..4]) {
            0xa1b2c3d4 => (m, true),
            _ => {
                return Err(CarveError::Unsupported {
                    magic: m,
                    endian: true,
                });
            }
        },
    };
    let _ = magic;
    let u16_at = |b: &[u8], i: usize| -> u16 {
        if endian {
            u16::from_be_bytes([b[i], b[i + 1]])
        } else {
            u16::from_le_bytes([b[i], b[i + 1]])
        }
    };
    let u32_at = |b: &[u8], i: usize| -> u32 {
        if endian {
            u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
        } else {
            u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
        }
    };
    // Global header: magic(4) ver(4) thiszone(4) sigfigs(4) snaplen(4) linktype(4)
    let linktype = (u32_at(data, 20) & 0xffff) as u16;
    if linktype != 276 {
        // LINKTYPE_LINUX_SLL2
        return Err(CarveError::UnsupportedLinkType(linktype));
    }

    let (shred, repair, gossip) = CAPTURE_PORTS;
    let mut packets = Vec::new();
    let mut off = 24usize;
    while off + 16 <= data.len() {
        let ts_sec = u32_at(data, off) as u64;
        let ts_usec = u32_at(data, off + 4) as u64;
        let incl_len = u32_at(data, off + 8) as usize;
        let _orig_len = u32_at(data, off + 12);
        let rec = off + 16;
        if rec + incl_len > data.len() {
            // Truncated tail segment: the 2026-08-31 P1 leg-1 file was closed
            // by tcpdump cleanly, but treat torn tails as data-end.
            break;
        }
        off = rec + incl_len;
        let rec = &data[rec..rec + incl_len];
        // SLL2 (20 bytes, libpcap pcap/sll.h): sll2_protocol (offset 0,
        // ALWAYS big-endian), sll2_reserved (2), sll2_if_index (4),
        // sll2_hatype (2), sll2_pkttype (1), sll2_halen (1), sll2_addr (8).
        if rec.len() < 20 {
            continue;
        }
        let eth_proto = u16::from_be_bytes([rec[0], rec[1]]);
        if eth_proto != 0x0800 {
            continue; // not IPv4
        }
        let ip = &rec[20..];
        if ip.len() < 20 || ip[0] >> 4 != 4 {
            continue;
        }
        let ihl = (ip[0] & 0xf) as usize * 4;
        if ip.len() < ihl + 8 {
            continue;
        }
        // IPv4/UDP header fields are always network (big-endian) order,
        // independent of the pcap file's own endianness.
        let be16 = |b: &[u8], i: usize| u16::from_be_bytes([b[i], b[i + 1]]);
        let total_len = be16(ip, 2) as usize;
        if total_len < ihl + 8 || rec.len() - 20 < total_len {
            continue;
        }
        if ip[9] != 17 {
            continue; // not UDP
        }
        let udp = &ip[ihl..total_len];
        let src_port = be16(udp, 0);
        let dst_port = be16(udp, 2);
        let udp_len = be16(udp, 4) as usize;
        if udp_len < 8 || udp_len > udp.len() {
            continue;
        }
        let payload = udp[8..udp_len].to_vec();
        packets.push(Packet {
            stream: Stream::classify(src_port, dst_port, shred, repair, gossip),
            ts_us: ts_sec * 1_000_000 + ts_usec,
            src: [ip[12], ip[13], ip[14], ip[15]],
            dst: [ip[16], ip[17], ip[18], ip[19]],
            src_port,
            dst_port,
            payload,
        });
    }

    let mut streams: HashMap<String, StreamStats> = HashMap::new();
    let mut seen: HashMap<Stream, std::collections::HashSet<Vec<u8>>> = HashMap::new();
    let mut peers: HashMap<Stream, std::collections::HashSet<[u8; 4]>> = HashMap::new();
    for p in &packets {
        let st = streams.entry(format!("{:?}", p.stream)).or_default();
        st.packets += 1;
        st.bytes += p.payload.len() as u64;
        st.max_payload = st.max_payload.max(p.payload.len());
        st.min_payload = Some(
            st.min_payload
                .map_or(p.payload.len(), |m| m.min(p.payload.len())),
        );
        peers.entry(p.stream).or_default().insert(p.src);
        if !seen.entry(p.stream).or_default().insert(p.payload.clone()) {
            st.duplicate_payloads += 1;
        }
    }
    for (stream, peers) in peers {
        if let Some(st) = streams.get_mut(&format!("{stream:?}")) {
            st.distinct_peers = peers.len();
        }
    }

    Ok(CarveSummary {
        file: file.to_string(),
        packets,
        streams,
    })
}
