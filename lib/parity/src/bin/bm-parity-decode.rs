//! Deep-carving CLI: decode Phase 0 passive captures into vote fixtures,
//! duplicate-shred proofs, and variant/proof-size-classified shred-version
//! conflicts (see `bm_parity::conflict` for the classification contract).
//!
//! `bm-parity-decode [--host-ip HOST] <pcap>... --out-dir DIR` writes
//! per-input files:
//!
//! - `votes.ndjson` — recovered gossip votes with the FULL
//!   `(from, vote_account, slot, bank hash, root, wallclock)` state bm's
//!   runtime listener discards (unverified; signature-check offline);
//! - `dup_shreds.ndjson` — cluster-disseminated `DuplicateShred` CRDS
//!   proofs (evidence some validator observed two versions of a shred);
//! - `shred_conflicts.ndjson` — deduplicated conflicting-payload events
//!   keyed on Agave `ShredId(slot, index, type)`, each classified
//!   `data_conflict` / `code_same_fec` / `code_recomposed`;
//! - `conflict_slots.ndjson` — per-slot rollup joining conflict evidence
//!   with duplicate-shred proof stats;
//! - `summary.ndjson` — per-file counters (appended across invocations).
//!
//! Bounded memory: conflict mining keeps one 64-bit digest per distinct
//! `ShredId` plus one dedup entry per distinct conflicting digest (capped);
//! vote/dup records stream to disk.

use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::str::FromStr;

use bm_parity::conflict::{DecodeOptions, decode_capture_opts};

fn main() {
    let mut out_dir = PathBuf::from(".");
    let mut host: Option<[u8; 4]> = None;
    let mut files = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().expect("flag needs a value");
        match arg.as_str() {
            "--out-dir" => out_dir = PathBuf::from(value()),
            // Capture host's IPv4: direction-aware stream classification
            // (the host's own outbound packets are excluded from mining).
            "--host-ip" => {
                let ip = std::net::Ipv4Addr::from_str(&value())
                    .expect("--host-ip must be an IPv4 address");
                host = Some(ip.octets());
            }
            _ => files.push(PathBuf::from(arg)),
        }
    }
    if files.is_empty() {
        eprintln!("usage: bm-parity-decode [--out-dir DIR] [--host-ip HOST] <pcap-file>...");
        std::process::exit(2);
    }
    let opts = DecodeOptions { host };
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
        match decode_capture_opts(&file, &out_dir, &opts) {
            Ok(counters) => {
                let mut row = serde_json::Map::new();
                row.insert(
                    "file".into(),
                    serde_json::Value::String(file.display().to_string()),
                );
                if let serde_json::Value::Object(map) =
                    serde_json::to_value(&counters).expect("counters serialize")
                {
                    row.extend(map);
                }
                writeln!(summary, "{}", serde_json::Value::Object(row)).ok();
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
