//! Deep-carving CLI: decode Phase 0 passive captures into vote fixtures,
//! duplicate-shred proofs, and shred-version conflict candidates.
//!
//! `bm-parity-decode <pcap>... --out-dir DIR` writes per-input files:
//!
//! - `votes.ndjson` — recovered gossip votes with the FULL
//!   `(from, vote_account, slot, bank hash, root, wallclock)` state bm's
//!   runtime listener discards (unverified; signature-check offline);
//! - `dup_shreds.ndjson` — cluster-disseminated `DuplicateShred` CRDS
//!   proofs (evidence some validator observed two versions of a shred);
//! - `shred_conflicts.ndjson` — `(slot, shred index)` keys where the
//!   capture itself holds two distinct payloads (conflicting-version
//!   candidates from turbine/repair intake);
//! - `summary.ndjson` — packet/decode counters per stream.
//!
//! Bounded memory: shred conflict mining keeps one 64-bit digest per
//! distinct `(slot, index)`; vote/dup records stream to disk.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use bm_carve::{Stream, for_each_udp_packet};
use bm_parity::gossip_decode::{decode_gossip_packet, extract_records};
use solana_ledger::shred::Shred;

#[derive(Default)]
struct Counters {
    packets: u64,
    gossip_packets: u64,
    gossip_decoded: u64,
    gossip_decode_failed: u64,
    votes: u64,
    dup_shreds: u64,
    shred_packets: u64,
    shred_parsed: u64,
    shred_parse_failed: u64,
    shred_conflicts: u64,
    min_ts_us: Option<u64>,
    max_ts_us: Option<u64>,
}

fn main() {
    let mut out_dir = PathBuf::from(".");
    let mut files = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out-dir" => out_dir = PathBuf::from(args.next().expect("--out-dir needs a value")),
            _ => files.push(PathBuf::from(arg)),
        }
    }
    if files.is_empty() {
        eprintln!("usage: bm-parity-decode [--out-dir DIR] <pcap-file>...");
        std::process::exit(2);
    }
    std::fs::create_dir_all(&out_dir).expect("create out dir");
    // Append: repeated invocations over the same out-dir accumulate
    // summaries instead of clobbering earlier runs.
    let mut summary = BufWriter::new(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(out_dir.join("summary.ndjson"))
            .expect("open summary"),
    );
    for file in files {
        match decode_one(&file, &out_dir) {
            Ok(counters) => {
                let json = serde_json::json!({
                    "file": file.display().to_string(),
                    "packets": counters.packets,
                    "gossip_packets": counters.gossip_packets,
                    "gossip_decoded": counters.gossip_decoded,
                    "gossip_decode_failed": counters.gossip_decode_failed,
                    "votes": counters.votes,
                    "dup_shreds": counters.dup_shreds,
                    "shred_packets": counters.shred_packets,
                    "shred_parsed": counters.shred_parsed,
                    "shred_parse_failed": counters.shred_parse_failed,
                    "shred_conflicts": counters.shred_conflicts,
                    "min_ts_us": counters.min_ts_us,
                    "max_ts_us": counters.max_ts_us,
                });
                writeln!(summary, "{json}").ok();
            }
            Err(e) => {
                writeln!(
                    summary,
                    r#"{{"file": "{}", "error": "{e}"}}"#,
                    file.display()
                )
                .ok();
            }
        }
        summary.flush().ok();
    }
}

fn decode_one(file: &Path, out_dir: &Path) -> Result<Counters, Box<dyn std::error::Error>> {
    let stem = file
        .file_name()
        .map(|n| {
            n.to_string_lossy()
                .trim_end_matches(".pccap")
                .trim_end_matches(".pcap")
                .to_string()
        })
        .unwrap_or_else(|| "capture".into());
    let votes_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.votes.ndjson")),
    )?);
    let dups_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.dup_shreds.ndjson")),
    )?);
    let conflicts_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.shred_conflicts.ndjson")),
    )?);
    let mut votes_f = votes_f;
    let mut dups_f = dups_f;
    let mut conflicts_f = conflicts_f;

    let mut c = Counters::default();
    // One digest per distinct ShredId (slot, shred index, data/code); a
    // second distinct digest for the same identity is a
    // conflicting-version candidate.
    let mut seen: HashMap<(u64, u32, bool), u64> = HashMap::new();

    for_each_udp_packet(file, |p| {
        c.packets += 1;
        c.min_ts_us = Some(c.min_ts_us.map_or(p.ts_us, |m| m.min(p.ts_us)));
        c.max_ts_us = Some(c.max_ts_us.map_or(p.ts_us, |m| m.max(p.ts_us)));
        match p.stream {
            Stream::Gossip => {
                c.gossip_packets += 1;
                let Some(values) = decode_gossip_packet(&p.payload) else {
                    c.gossip_decode_failed += 1;
                    return;
                };
                c.gossip_decoded += 1;
                let (votes, dups) = extract_records(&values);
                for v in votes {
                    let root = v
                        .root
                        .map(|r| serde_json::json!(r))
                        .unwrap_or(serde_json::json!(null));
                    let line = serde_json::json!({
                        "ts_us": p.ts_us,
                        "from": v.from.to_string(),
                        "vote_account": v.vote_account.to_string(),
                        "slot": v.slot,
                        "hash": v.hash.to_string(),
                        "root": root,
                        "wallclock": v.wallclock,
                    });
                    writeln!(votes_f, "{line}").ok();
                    c.votes += 1;
                }
                for d in dups {
                    let line = serde_json::json!({
                        "ts_us": p.ts_us,
                        "from": d.from.to_string(),
                        "wallclock": d.wallclock,
                        "slot": d.slot,
                        "shred_index": d.shred_index,
                        "shred_type": d.shred_type,
                        "num_chunks": d.num_chunks,
                        "chunk_index": d.chunk_index,
                        "chunk_len": d.chunk.len(),
                    });
                    writeln!(dups_f, "{line}").ok();
                    c.dup_shreds += 1;
                }
            }
            Stream::Shred | Stream::Repair => {
                c.shred_packets += 1;
                let Ok(shred) = Shred::new_from_serialized_shred(p.payload.clone()) else {
                    c.shred_parse_failed += 1;
                    return;
                };
                c.shred_parsed += 1;
                // Agave's shred identity is ShredId(slot, index, ShredType)
                // (ledger/src/shred.rs); two payloads for one identity are
                // conflicting-version candidates.
                let is_data = shred.is_data();
                let key = (shred.slot(), shred.index(), is_data);
                let mut hasher = DefaultHasher::new();
                p.payload.hash(&mut hasher);
                let digest = hasher.finish();
                match seen.get(&key) {
                    Some(prev) if *prev != digest => {
                        let line = serde_json::json!({
                            "ts_us": p.ts_us,
                            "slot": key.0,
                            "shred_index": key.1,
                            "shred_type": if is_data { "data" } else { "code" },
                            "stream": format!("{:?}", p.stream),
                            "src": format!("{}.{}.{}.{}", p.src[0], p.src[1], p.src[2], p.src[3]),
                        });
                        writeln!(conflicts_f, "{line}").ok();
                        c.shred_conflicts += 1;
                    }
                    Some(_) => {}
                    None => {
                        seen.insert(key, digest);
                    }
                }
            }
            Stream::Other => {}
        }
    })?;
    votes_f.flush().ok();
    dups_f.flush().ok();
    conflicts_f.flush().ok();
    Ok(c)
}
