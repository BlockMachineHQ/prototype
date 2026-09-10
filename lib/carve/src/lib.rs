//! Offline carving of the Phase 0 passive interface captures into fixture
//! evidence: parse raw pcap files (classic pcap, `LINUX_SLL2` link type as
//! produced by the 2026-08-31 P1/A1 tcpdump legs), classify UDP payloads by
//! fixture capture ports, and emit per-stream summaries plus (optionally) a
//! raw payload corpus for offline fixture crafting.
//!
//! Deliberately dependency-free: pcap/SLL2/IP/UDP headers are small fixed
//! layouts and hand-rolled here so the tool builds in seconds anywhere the
//! captures live (P1/A1) without pulling a packet-crates dependency into
//! the lock. [`carve_file`] streams the pcap with bounded packet buffering;
//! peer and payload-digest sets still grow with distinct inputs. Opting into
//! [`CarveOptions::keep_packets`] additionally retains every parsed payload.
//! Duplicate-payload accounting uses 64-bit payload digests and
//! is therefore probabilistic (collision probability is negligible for
//! counting evidence, but it is not a byte-identity proof).
//!
//! Deep protocol decoding (shred framing, gossip vote transactions) lives in
//! the `bm-parity` consumer. This crate answers the carving questions:
//! what arrived, at what rate, in what sizes, from whom, and with how much
//! duplication.
//!
//! Capture provenance convention: manifests written next to the pcaps name
//! host, filter, window, and the bm runtime state; see
//! `docs/reports/` and STATUS.md for the 2026-08-31 session.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::io::Read;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Classified capture streams, keyed by the ingress role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Stream {
    /// Jito/turbine shred fanout (fixture capture port udp/8001).
    Shred,
    /// Repair request/response traffic (fixture capture port udp/9001).
    Repair,
    /// Gossip (fixture capture port udp/8002) — raw vote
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
    /// Payload sizes observed (min/max) and the count of payloads whose
    /// 64-bit digest matched an earlier payload in the same stream (dedup
    /// evidence: upstream proxies deduplicate the Jito stream).
    pub min_payload: Option<usize>,
    pub max_payload: usize,
    pub duplicate_payloads: u64,
}

/// Carve result for one pcap file. `packets` is populated only when
/// [`CarveOptions::keep_packets`] is set.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CarveSummary {
    pub file: String,
    pub packets: Vec<Packet>,
    pub streams: HashMap<String, StreamStats>,
}

/// Port layout used for classification (P1/A1 2026-08-31 captures).
pub const CAPTURE_PORTS: (u16, u16, u16) = (8001, 9001, 8002);

/// Carving options: `keep_packets` retains every parsed datagram with no packet
/// limit, so memory grows with total parsed payload bytes and packet metadata.
/// The default bounds packet buffering, retaining only aggregates and peer/digest
/// sets (which still grow with distinct inputs). The CLI's `--packets` also
/// materializes the full serialized JSON in memory.
#[derive(Debug, Clone, Copy, Default)]
pub struct CarveOptions {
    pub keep_packets: bool,
}

#[derive(Debug)]
pub enum CarveError {
    Io(std::io::Error),
    Truncated(&'static str),
    Unsupported { magic: u32 },
    UnsupportedLinkType(u16),
}

impl std::fmt::Display for CarveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CarveError::Io(e) => write!(f, "io error: {e}"),
            CarveError::Truncated(what) => write!(f, "truncated pcap: {what}"),
            CarveError::Unsupported { magic } => {
                write!(f, "unsupported pcap magic {magic:08x}")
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

/// Byte-order of a classic pcap file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PcapEndian {
    Big,
    Little,
}

/// Validate a classic pcap global header (24 bytes): magic, and
/// LINKTYPE_LINUX_SLL2 (276).
pub fn parse_global_header(hdr: &[u8]) -> Result<PcapEndian, CarveError> {
    if hdr.len() < 24 {
        return Err(CarveError::Truncated("global header"));
    }
    let le = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
    let be = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
    let endian = match (le, be) {
        (0xa1b2c3d4, _) => PcapEndian::Little,
        (_, 0xa1b2c3d4) => PcapEndian::Big,
        _ => return Err(CarveError::Unsupported { magic: le }),
    };
    let u32_at = |i: usize| match endian {
        PcapEndian::Big => u32::from_be_bytes([hdr[i], hdr[i + 1], hdr[i + 2], hdr[i + 3]]),
        PcapEndian::Little => u32::from_le_bytes([hdr[i], hdr[i + 1], hdr[i + 2], hdr[i + 3]]),
    };
    let linktype = (u32_at(20) & 0xffff) as u16;
    if linktype != 276 {
        return Err(CarveError::UnsupportedLinkType(linktype));
    }
    Ok(endian)
}

/// Decode one pcap record header (16 bytes) in the file's byte order:
/// `(ts_sec, ts_usec, incl_len, orig_len)`.
pub fn parse_record_header(hdr: &[u8; 16], endian: PcapEndian) -> (u64, u64, usize, usize) {
    let u32_at = |b: &[u8]| match endian {
        PcapEndian::Big => u32::from_be_bytes([b[0], b[1], b[2], b[3]]),
        PcapEndian::Little => u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
    };
    (
        u32_at(&hdr[0..4]) as u64,
        u32_at(&hdr[4..8]) as u64,
        u32_at(&hdr[8..12]) as usize,
        u32_at(&hdr[12..16]) as usize,
    )
}

/// Parse one SLL2 record (the `incl_len` bytes of one captured packet) into
/// a [`Packet`], or `None` when it is not IPv4/UDP. IPv4 and UDP header
/// fields are always big-endian (network order), independent of the pcap
/// file's own endianness.
pub fn parse_record(ts_sec: u64, ts_usec: u64, rec: &[u8]) -> Option<Packet> {
    // SLL2 (20 bytes, libpcap pcap/sll.h): sll2_protocol (offset 0, ALWAYS
    // big-endian), sll2_reserved (2), sll2_if_index (4), sll2_hatype (2),
    // sll2_pkttype (1), sll2_halen (1), sll2_addr (8).
    if rec.len() < 20 {
        return None;
    }
    if u16::from_be_bytes([rec[0], rec[1]]) != 0x0800 {
        return None; // not IPv4
    }
    let ip = &rec[20..];
    if ip.len() < 20 || ip[0] >> 4 != 4 {
        return None;
    }
    let ihl = (ip[0] & 0xf) as usize * 4;
    if ip.len() < ihl + 8 {
        return None;
    }
    let be16 = |b: &[u8], i: usize| u16::from_be_bytes([b[i], b[i + 1]]);
    let total_len = be16(ip, 2) as usize;
    if total_len < ihl + 8 || ip.len() < total_len {
        return None;
    }
    if ip[9] != 17 {
        return None; // not UDP
    }
    let udp = &ip[ihl..total_len];
    let src_port = be16(udp, 0);
    let dst_port = be16(udp, 2);
    let udp_len = be16(udp, 4) as usize;
    if udp_len < 8 || udp_len > udp.len() {
        return None;
    }
    let (shred, repair, gossip) = CAPTURE_PORTS;
    Some(Packet {
        stream: Stream::classify(src_port, dst_port, shred, repair, gossip),
        ts_us: ts_sec * 1_000_000 + ts_usec,
        src: [ip[12], ip[13], ip[14], ip[15]],
        dst: [ip[16], ip[17], ip[18], ip[19]],
        src_port,
        dst_port,
        payload: udp[8..udp_len].to_vec(),
    })
}

/// Incremental aggregation state (kept private; peers and digest sets are
/// finalized into [`CarveSummary::streams`]).
#[derive(Default)]
struct Folder {
    summary: CarveSummary,
    peers: HashMap<Stream, HashSet<[u8; 4]>>,
    digests: HashMap<Stream, HashSet<u64>>,
    keep_packets: bool,
}

impl Folder {
    fn new(file: &str, keep_packets: bool) -> Self {
        Self {
            summary: CarveSummary {
                file: file.to_string(),
                ..Default::default()
            },
            keep_packets,
            ..Default::default()
        }
    }

    fn fold(&mut self, packet: Packet) {
        let stream = packet.stream;
        let len = packet.payload.len();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        packet.payload.hash(&mut hasher);
        let digest = hasher.finish();
        {
            let st = self
                .summary
                .streams
                .entry(format!("{stream:?}"))
                .or_default();
            st.packets += 1;
            st.bytes += len as u64;
            st.max_payload = st.max_payload.max(len);
            st.min_payload = Some(st.min_payload.map_or(len, |m| m.min(len)));
        }
        if !self.digests.entry(stream).or_default().insert(digest) {
            self.summary
                .streams
                .get_mut(&format!("{stream:?}"))
                .expect("stats entry created above")
                .duplicate_payloads += 1;
        }
        self.peers.entry(stream).or_default().insert(packet.src);
        if self.keep_packets {
            self.summary.packets.push(packet);
        }
    }

    fn finish(mut self) -> CarveSummary {
        for (stream, peers) in self.peers {
            if let Some(st) = self.summary.streams.get_mut(&format!("{stream:?}")) {
                st.distinct_peers = peers.len();
            }
        }
        self.summary
    }
}

/// Parse a classic pcap file (LINKTYPE_LINUX_SLL2, IPv4/UDP records only)
/// with bounded packet buffering and no retained payload corpus. Peer/digest
/// sets grow with distinct inputs.
pub fn carve_file(path: &Path) -> Result<CarveSummary, CarveError> {
    carve_file_opts(path, CarveOptions::default())
}

/// Stream every parsed IPv4/UDP datagram in a classic pcap
/// (LINKTYPE_LINUX_SLL2) to `f` without retaining anything. Shared by the
/// summarizing [`carve_file_opts`] and the protocol-decoding consumers in
/// bm-parity.
pub fn for_each_udp_packet<F: FnMut(Packet)>(path: &Path, mut f: F) -> Result<(), CarveError> {
    let mut reader = std::io::BufReader::with_capacity(1 << 20, std::fs::File::open(path)?);
    let mut hdr = [0u8; 24];
    if let Err(e) = reader.read_exact(&mut hdr) {
        return Err(match e.kind() {
            std::io::ErrorKind::UnexpectedEof => CarveError::Truncated("global header"),
            _ => e.into(),
        });
    }
    let endian = parse_global_header(&hdr)?;
    let mut rec_hdr = [0u8; 16];
    let mut buf = Vec::new();
    loop {
        match reader.read_exact(&mut rec_hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let (ts_sec, ts_usec, incl_len, _orig_len) = parse_record_header(&rec_hdr, endian);
        if incl_len > 1 << 24 {
            return Err(CarveError::Truncated("implausible record length"));
        }
        buf.clear();
        buf.resize(incl_len, 0);
        match reader.read_exact(&mut buf) {
            Ok(()) => {}
            // Torn tail segment (a capture killed mid-write): keep what was
            // folded so far.
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        if let Some(packet) = parse_record(ts_sec, ts_usec, &buf) {
            f(packet);
        }
    }
    Ok(())
}

/// [`carve_file`] with explicit options.
pub fn carve_file_opts(path: &Path, opts: CarveOptions) -> Result<CarveSummary, CarveError> {
    let mut folder = Folder::new(path.to_string_lossy().as_ref(), opts.keep_packets);
    for_each_udp_packet(path, |packet| folder.fold(packet))?;
    Ok(folder.finish())
}

/// Whole-buffer variant (used by tests and small-file callers). Records are
/// parsed with the same record parser as the streaming path.
pub fn carve_bytes(data: &[u8], file: &str) -> Result<CarveSummary, CarveError> {
    let endian = parse_global_header(data)?;
    let mut folder = Folder::new(file, true);
    let mut off = 24usize;
    while off + 16 <= data.len() {
        let mut hdr = [0u8; 16];
        hdr.copy_from_slice(&data[off..off + 16]);
        let (ts_sec, ts_usec, incl_len, _) = parse_record_header(&hdr, endian);
        let rec = off + 16;
        if rec + incl_len > data.len() {
            break; // torn tail
        }
        if let Some(packet) = parse_record(ts_sec, ts_usec, &data[rec..rec + incl_len]) {
            folder.fold(packet);
        }
        off = rec + incl_len;
    }
    Ok(folder.finish())
}
