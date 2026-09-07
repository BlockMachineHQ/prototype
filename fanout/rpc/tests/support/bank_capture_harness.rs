//! Standalone rustc --test include harness. Uses existing release/locked
//! dependency artifacts so neither bm nor bridge acquires a parity/JSON edge.
#![allow(dead_code)]

#[path = "../../../../bin/bm/src/bank_capture.rs"]
mod bank_capture;
#[path = "../../../../lib/parity/src/trace.rs"]
mod trace;

use bm_bridge::{
    AccountReadError, BankAccountReader, BankBlockhash, BankIdentity, BankSnapshot, Bridge,
    BridgeAccount, Commitment,
};
use std::sync::Arc;

struct Empty;
impl BankAccountReader for Empty {
    fn get(&self, _: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        Ok(None)
    }
}

fn publish(bridge: &Bridge, level: Commitment, slot: u64, byte: u8) {
    bridge
        .publish_bank(
            level,
            Arc::new(
                BankSnapshot::new(
                    BankIdentity {
                        slot,
                        bank_hash: [byte; 32],
                    },
                    Some(slot - 2),
                    slot,
                    1_000,
                    vec![BankBlockhash {
                        hash: [byte; 32],
                        last_valid_block_height: slot + 150,
                    }],
                    Arc::new(Empty),
                )
                .unwrap(),
            ),
            None,
        )
        .unwrap();
}

#[test]
fn production_file_is_accepted_by_actual_strict_parser_and_truncation_is_not() {
    let bridge = Bridge::new();
    publish(&bridge, Commitment::Processed, 10, 1);
    publish(&bridge, Commitment::Confirmed, 8, 2);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capture.ndjson");
    let revision = "3e516432e5d4029c16ee88c59a9bda02e997cb5a";
    let window = "window-\"\\\n\t\0\u{007f}\u{2028}";
    let config = bank_capture::Config {
        path: Some(path.clone()),
        revision: Some(revision.into()),
        window_id: Some(window.into()),
    };
    let capture = bank_capture::start(&bridge, &config).unwrap().unwrap();
    for (level, slot, byte) in [
        (Commitment::Processed, 10, 3),
        (Commitment::Processed, 7, 4),
        (Commitment::Processed, 10, 1),
        (Commitment::Confirmed, 12, 5),
    ] {
        publish(&bridge, level, slot, byte);
    }
    publish(&bridge, Commitment::Processed, 10, 1); // no identity change
    publish(&bridge, Commitment::Finalized, 6, 6); // outside strict schema
    capture.finish(true).unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    let rows: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0]["window_id"], window);
    assert_eq!(rows[0]["initial"]["processed"]["slot"], 10);
    assert_eq!(rows[0]["initial"]["confirmed"]["slot"], 8);
    for (index, row) in rows[1..].iter().enumerate() {
        assert_eq!(row["seq"], index as u64 + 1);
    }
    assert_eq!(rows[1]["slot"], 10);
    assert_eq!(rows[2]["slot"], 7);
    assert_eq!(rows[3]["slot"], 10);
    assert_ne!(rows[1]["bank_hash"], rows[3]["bank_hash"]);
    let reference = text.replacen("\"node\":\"bm\"", "\"node\":\"agave\"", 1);
    // A schema/producer test, not independent-reference runtime evidence.
    let report =
        trace::compare_strict_traces("producer", &text, "schema-fixture", &reference, revision);
    assert_eq!(
        report.status,
        trace::TraceStatus::Pass,
        "{:?}",
        report.issues
    );
    for broken in [
        text.trim_end().to_owned(),
        rows[..5].iter().map(|row| format!("{row}\n")).collect(),
    ] {
        assert_eq!(
            trace::compare_strict_traces("broken", &broken, "fixture", &reference, revision).status,
            trace::TraceStatus::Incomplete
        );
    }
}
