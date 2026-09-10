//! Carving CLI: summarize Phase 0 passive captures.
//!
//! `bm-carve [--packets] <pcap-file>...` prints one JSON `CarveSummary` per
//! file (per-stream stats only; `--packets` includes every parsed datagram).
//! Run where the captures live; summaries are small enough to copy anywhere.
//! `--packets` retains all parsed payloads and serializes the full JSON in memory;
//! memory and output grow with the capture, without a packet limit. The default
//! bounds packet buffering, but peer/digest sets grow with distinct inputs.

use std::path::PathBuf;

use bm_carve::{CarveOptions, carve_file_opts};

fn main() {
    let mut with_packets = false;
    let mut files = Vec::new();
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--packets" => with_packets = true,
            _ => files.push(PathBuf::from(arg)),
        }
    }
    if files.is_empty() {
        eprintln!("usage: bm-carve [--packets] <pcap-file>...");
        std::process::exit(2);
    }
    let mut failed = false;
    for file in files {
        match carve_file_opts(
            &file,
            CarveOptions {
                keep_packets: with_packets,
            },
        ) {
            Ok(summary) => match serde_json::to_string(&summary) {
                Ok(json) => println!("{json}"),
                Err(e) => {
                    failed = true;
                    eprintln!("{}: serialize: {e}", file.display());
                }
            },
            Err(e) => {
                failed = true;
                eprintln!("{}: {e}", file.display());
            }
        }
    }
    if failed {
        std::process::exit(1);
    }
}
