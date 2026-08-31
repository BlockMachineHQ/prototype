//! Node-tier trace tests: poller ndjson normalization, bank-frozen log
//! parsing, and sequence diffing on synthetic inputs shaped like the sahil
//! observer artifacts.

use bm_parity::trace::{
    Commitment, TransitionTrace, diff_sequences, parse_bank_frozen_log, parse_poller_ndjson,
};
use std::io::Write;

fn write_temp(name: &str, text: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(text.as_bytes()).unwrap();
    path
}

fn row(ts: &str, processed: Option<u64>, confirmed: Option<u64>, finalized: Option<u64>) -> String {
    let fmt = |v: Option<u64>| v.map(|s| s.to_string()).unwrap_or_else(|| "null".into());
    format!(
        "{{\"ts\":\"{ts}\",\"processed\":{},\"confirmed\":{},\"finalized\":{}}}\n",
        fmt(processed),
        fmt(confirmed),
        fmt(finalized)
    )
}

#[test]
fn poller_rows_compact_to_first_seen_sequences() {
    let text = [
        row("t0", Some(10), Some(10), Some(8)),
        row("t1", Some(11), Some(11), Some(8)), // finalized repeats: compacted
        row("t2", Some(11), Some(11), Some(9)),
        "{\"ts\":\"t3\",\"processed\":null,\"confirmed\":null,\"finalized\":null}\n".to_string(), // restart gap skipped
        row("t4", Some(14), Some(13), Some(9)),
    ]
    .concat();
    let path = write_temp("bm_parity_poller.ndjson", &text);
    let trace = parse_poller_ndjson(&path).unwrap();
    let slots = |t: &TransitionTrace, c: Commitment| {
        t.commitment(c).iter().map(|s| s.slot).collect::<Vec<_>>()
    };
    assert_eq!(slots(&trace, Commitment::Processed), vec![10, 11, 14]);
    assert_eq!(slots(&trace, Commitment::Confirmed), vec![10, 11, 13]);
    assert_eq!(slots(&trace, Commitment::Finalized), vec![8, 9]);
}

#[test]
fn bank_frozen_lines_parse_with_hashes() {
    // Shaped like agave runtime/src/bank.rs freeze logging (ANSI-stripped).
    let text = "\
[2026-08-31T15:50:01.123456789Z INFO  solana_runtime::bank] bank frozen: 443182500 hash: 4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi signature_count: 142 last_blockhash: 9xQej... capitalization: 603000000000000000
unrelated line
[2026-08-31T15:50:02.987654321Z INFO  solana_runtime::bank] bank frozen: 443182501 hash: 8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR signature_count: 61 last_blockhash: ...
";
    let banks = parse_bank_frozen_log(text);
    assert_eq!(banks.len(), 2);
    assert_eq!(banks[0].slot, 443182500);
    assert_eq!(
        banks[0].hash.to_string(),
        "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
    );
    assert_eq!(banks[0].ts, "2026-08-31T15:50:01.123456789Z");
    assert_eq!(banks[1].slot, 443182501);
}

#[test]
fn sequence_diff_finds_divergence_and_missing_slots() {
    let mk = |name: &str, processed: Vec<u64>| TransitionTrace {
        source: name.into(),
        transitions: [(
            "processed".to_string(),
            processed
                .into_iter()
                .map(|slot| bm_parity::trace::SlotTransition {
                    ts: format!("t{slot}"),
                    slot,
                })
                .collect(),
        )]
        .into_iter()
        .collect(),
    };
    let a = mk("bm", vec![1, 2, 3, 4, 6]);
    let b = mk("agave", vec![1, 2, 3, 5, 6]);
    let d = diff_sequences(&a, &b, Commitment::Processed);
    assert_eq!(d.common_prefix, 3);
    assert_eq!(d.a_divergence.unwrap().slot, 4);
    assert_eq!(d.b_divergence.unwrap().slot, 5);
    assert_eq!(d.missing_from_b, vec![4]);
    assert_eq!(d.missing_from_a, vec![5]);
}
