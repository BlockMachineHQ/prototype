//! Carving CLI: summarize Phase 0 passive captures.
//!
//! `bm-parity <pcap-file>...` prints one JSON `CarveSummary` per file
//! (packet-level records omitted from stdout; per-stream stats only) and,
//! with `--packets`, includes every parsed datagram. Run where the captures
//! live; summaries are small enough to copy anywhere.

use std::path::PathBuf;

use bm_parity::carve::carve_file;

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
        eprintln!("usage: bm-parity [--packets] <pcap-file>...");
        std::process::exit(2);
    }
    let mut failed = false;
    for file in files {
        match carve_file(&file) {
            Ok(mut summary) => {
                if !with_packets {
                    summary.packets.clear();
                }
                match serde_json::to_string(&summary) {
                    Ok(json) => println!("{json}"),
                    Err(e) => {
                        failed = true;
                        eprintln!("{}: serialize: {e}", file.display());
                    }
                }
            }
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
