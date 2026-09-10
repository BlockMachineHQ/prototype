//! Synthetic-pcap roundtrip test for the Phase 0 carving parser: builds a
//! minimal classic-pcap file (LINKTYPE_LINUX_SLL2) with hand-constructed
//! IPv4/UDP records for each ingress stream and asserts classification,
//! timestamps, payload bytes, and duplicate accounting.

use bm_carve::{Stream, carve_bytes};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

struct CaptureFile(PathBuf);

impl CaptureFile {
    fn new(bytes: &[u8]) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "bm-carve-cli-{}-{}-{}.pcap",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let capture = Self(path);
        file.write_all(bytes).unwrap();
        capture
    }

    fn run(&self, packets: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bm-carve"));
        if packets {
            command.arg("--packets");
        }
        command.arg(&self.0).output().unwrap()
    }
}

impl Drop for CaptureFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn sll2_udp_record(
    ts_sec: u32,
    ts_usec: u32,
    src: [u8; 4],
    dst: [u8; 4],
    sport: u16,
    dport: u16,
    payload: &[u8],
) -> Vec<u8> {
    let mut rec = Vec::new();
    // SLL2 header (libpcap layout): protocol @0 big-endian, reserved @2,
    // if_index @4, hatype @8, pkttype @10, halen @11, addr @12.
    rec.extend_from_slice(&0x0800u16.to_be_bytes()); // ETH_P_IP
    rec.extend_from_slice(&0u16.to_be_bytes()); // reserved
    rec.extend_from_slice(&2u32.to_be_bytes()); // interface index
    rec.extend_from_slice(&1u16.to_be_bytes()); // ARPHRD_ETHER
    rec.push(0); // packet type: incoming
    rec.push(6); // link-layer address length (ETH_ALEN)
    rec.extend_from_slice(&[0xbc, 0x0f, 0xfe, 0x3d, 0xa3, 0xaa, 0, 0]);

    // IPv4 header (20 bytes, no options)
    let udp_len = 8 + payload.len();
    let total_len = 20 + udp_len;
    rec.push(0x45);
    rec.push(0);
    rec.extend_from_slice(&(total_len as u16).to_be_bytes());
    rec.extend_from_slice(&0u16.to_be_bytes()); // id
    rec.extend_from_slice(&0u16.to_be_bytes()); // flags/frag
    rec.push(64); // ttl
    rec.push(17); // UDP
    rec.extend_from_slice(&0u16.to_be_bytes()); // checksum (unchecked)
    rec.extend_from_slice(&src);
    rec.extend_from_slice(&dst);

    // UDP header
    rec.extend_from_slice(&sport.to_be_bytes());
    rec.extend_from_slice(&dport.to_be_bytes());
    rec.extend_from_slice(&(udp_len as u16).to_be_bytes());
    rec.extend_from_slice(&0u16.to_be_bytes());
    rec.extend_from_slice(payload);

    // pcap record header
    let mut out = Vec::new();
    out.extend_from_slice(&ts_sec.to_be_bytes());
    out.extend_from_slice(&ts_usec.to_be_bytes());
    out.extend_from_slice(&(rec.len() as u32).to_be_bytes());
    out.extend_from_slice(&(rec.len() as u32).to_be_bytes());
    out.extend_from_slice(&rec);
    out
}

fn pcap(records: &[Vec<u8>]) -> Vec<u8> {
    // Big-endian classic pcap: magic 0xa1b2c3d4, v2.4, snaplen 0xffff,
    // LINKTYPE_LINUX_SLL2 (276).
    let mut out = vec![
        0xa1, 0xb2, 0xc3, 0xd4, 0, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0x00, 0x00, 0xff, 0xff, 0x00,
        0x00, 0x01, 0x14,
    ];
    for r in records {
        out.extend_from_slice(r);
    }
    out
}

#[test]
fn carve_classifies_streams_and_counts_duplicates() {
    let f1 = [159, 195, 49, 63]; // F1
    let host = [159, 195, 75, 212]; // P1 bm
    let peer = [141, 98, 219, 8];

    let records = vec![
        sll2_udp_record(1000, 0, f1, host, 39863, 8001, &[0xAA; 1203]), // shred
        sll2_udp_record(1000, 1000, f1, host, 38453, 8001, &[0xBB; 1228]), // shred
        sll2_udp_record(1000, 2000, f1, host, 38453, 8001, &[0xBB; 1228]), // duplicate payload
        sll2_udp_record(1000, 3000, peer, host, 50000, 9001, &[0xCC; 700]), // repair response
        sll2_udp_record(1000, 4000, host, peer, 9001, 8901, &[0xCD; 64]), // repair request (src port)
        sll2_udp_record(1001, 5000, peer, host, 8002, 8002, &[0xEE; 1300]), // gossip
    ];
    let bytes = pcap(&records);
    let summary = carve_bytes(&bytes, "synthetic.pcap").expect("carve");

    assert_eq!(summary.packets.len(), 6);
    let shred = &summary.streams["Shred"];
    assert_eq!(shred.packets, 3);
    assert_eq!(shred.duplicate_payloads, 1);
    assert_eq!(shred.min_payload, Some(1203));
    assert_eq!(shred.max_payload, 1228);
    assert_eq!(shred.distinct_peers, 1);

    let repair = &summary.streams["Repair"];
    assert_eq!(repair.packets, 2);

    let gossip = &summary.streams["Gossip"];
    assert_eq!(gossip.packets, 1);

    // Timestamps and payload bytes survive the roundtrip.
    assert_eq!(summary.packets[0].ts_us, 1_000_000_000);
    assert_eq!(summary.packets[0].payload, vec![0xAA; 1203]);
    assert_eq!(summary.packets[5].stream, Stream::Gossip);
    assert_eq!(summary.packets[4].src, host);
}

#[test]
fn carve_skips_non_udp_and_truncated_tail() {
    let f1 = [10, 0, 0, 1];
    let host = [10, 0, 0, 2];
    // A TCP record (protocol 6) followed by a shred record whose recorded
    // length runs past the buffer (torn tail) — the parser must keep the
    // first, stop cleanly at the tail, and never panic.
    let mut tcp = sll2_udp_record(10, 0, f1, host, 1, 2, &[0; 40]);
    // flip IP protocol byte inside the SLL2 record (offset: 16 pcap + 20 sll2 + 9 ip)
    tcp[16 + 20 + 9] = 6;
    let shred = sll2_udp_record(11, 0, f1, host, 3, 8001, &[1; 100]);
    let mut bytes = pcap(&[tcp, shred]);
    bytes.truncate(bytes.len() - 20); // tear the last record
    let summary = carve_bytes(&bytes, "torn.pcap").expect("carve");
    assert_eq!(summary.packets.len(), 0); // TCP skipped, tail torn
}

#[test]
fn cli_packets_opt_in_keeps_real_datagrams_without_changing_summary() {
    let src = [10, 0, 0, 1];
    let dst = [10, 0, 0, 2];
    let records = [
        sll2_udp_record(1000, 42, src, dst, 40000, 8001, &[0, 128, 255]),
        sll2_udp_record(1001, 43, src, dst, 40000, 8001, &[0, 128, 255]),
        sll2_udp_record(1002, 44, dst, src, 9001, 8901, &[1, 2, 3, 4]),
    ];
    let capture = CaptureFile::new(&pcap(&records));
    let default = capture.run(false);
    let with_packets = capture.run(true);
    for output in [&default, &with_packets] {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(output.stdout.iter().filter(|&&b| b == b'\n').count(), 1);
    }
    let default: serde_json::Value = serde_json::from_slice(&default.stdout).unwrap();
    let mut detailed: serde_json::Value = serde_json::from_slice(&with_packets.stdout).unwrap();
    assert_eq!(default["packets"], serde_json::json!([]));
    assert_eq!(default["streams"]["Shred"]["packets"], 2);
    assert_eq!(default["streams"]["Shred"]["duplicate_payloads"], 1);
    assert_eq!(default["streams"]["Repair"]["packets"], 1);
    assert_eq!(
        detailed["packets"],
        serde_json::json!([
            {"stream": "Shred", "ts_us": 1_000_000_042u64, "src": src, "dst": dst,
             "src_port": 40000, "dst_port": 8001, "payload": [0, 128, 255]},
            {"stream": "Shred", "ts_us": 1_001_000_043u64, "src": src, "dst": dst,
             "src_port": 40000, "dst_port": 8001, "payload": [0, 128, 255]},
            {"stream": "Repair", "ts_us": 1_002_000_044u64, "src": dst, "dst": src,
             "src_port": 9001, "dst_port": 8901, "payload": [1, 2, 3, 4]},
        ])
    );
    detailed["packets"] = serde_json::json!([]);
    assert_eq!(default, detailed, "only the packet corpus changes");
}

#[test]
fn cli_requires_files_and_refuses_invalid_captures() {
    for args in [vec![], vec!["--packets"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_bm-carve"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr).unwrap().contains("usage:"));
    }
    let mut wrong_link = pcap(&[]);
    wrong_link[20..24].copy_from_slice(&1u32.to_be_bytes());
    let mut oversized = pcap(&[]);
    let mut record_header = [0u8; 16];
    record_header[8..12].copy_from_slice(&((1u32 << 24) + 1).to_be_bytes());
    oversized.extend_from_slice(&record_header);
    for (bytes, reason) in [
        (vec![0; 3], "truncated pcap: global header"),
        (vec![0; 24], "unsupported pcap magic"),
        (wrong_link, "unsupported link type 1"),
        (oversized, "implausible record length"),
    ] {
        let capture = CaptureFile::new(&bytes);
        for packets in [false, true] {
            let output = capture.run(packets);
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            assert!(output.stdout.is_empty());
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(stderr.contains(reason), "{stderr}");
            assert!(stderr.contains(capture.0.to_str().unwrap()), "{stderr}");
        }
    }
    let missing = CaptureFile::new(&[]);
    std::fs::remove_file(&missing.0).unwrap();
    for packets in [false, true] {
        let output = missing.run(packets);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains("io error:")
        );
    }
}
