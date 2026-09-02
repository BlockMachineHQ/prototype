//! Node-tier trace tests: poller ndjson normalization, bank-frozen log
//! parsing, bm `slot replayed` parsing, and sequence diffing on synthetic
//! inputs shaped like the sahil observer artifacts and bm soak logs.

use bm_parity::trace::{
    Commitment, TransitionTrace, diff_sequences, parse_bank_frozen_log, parse_bm_slot_replayed_log,
    parse_poller_ndjson,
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

#[test]
fn bm_slot_replayed_lines_parse_with_ansi_and_field_order() {
    // Shaped like the A1 soak log through `tee`: ANSI-wrapped timestamp,
    // message first, then tracing fields (lib/replay/src/feed.rs).
    let text = "\
\u{1b}[2m2026-09-01T12:49:00.123456Z\u{1b}[0m \u{1b}[32m INFO\u{1b}[0m \u{1b}[2mbm_replay::feed:\u{1b}[0m\u{1b}[2m:\u{1b}[0m slot replayed \u{1b}[3mslot\u{1b}[0m\u{1b}[2m=\u{1b}[0m443155334 \u{1b}[3mentries\u{1b}[0m\u{1b}[2m=\u{1b}[0m1 \u{1b}[3mtransactions\u{1b}[0m\u{1b}[2m=\u{1b}[0m142
unrelated shred window line
2026-09-01T12:49:00.5Z INFO  bm_replay::feed: slot replayed slot=443155335 entries=1 transactions=3
2026-09-01T12:49:01.0Z INFO  bm_replay::feed: slot replayed slot=443155336 entries=2 transactions=88
";
    let seq = parse_bm_slot_replayed_log(text);
    assert_eq!(
        seq.iter().map(|t| t.slot).collect::<Vec<_>>(),
        vec![443155334u64, 443155335, 443155336]
    );
    assert_eq!(seq[0].ts, "2026-09-01T12:49:00.123456Z");
    assert_eq!(seq[1].ts, "2026-09-01T12:49:00.5Z");
}

#[test]
fn bm_sequence_diffs_against_reference_levels() {
    // bm's single 52%-gate sequence compared as one commitment level
    // against the reference poller sequences.
    let text = "\
2026-09-01T12:00:00Z INFO  bm_replay::feed: slot replayed slot=10 entries=1 transactions=1
2026-09-01T12:00:01Z INFO  bm_replay::feed: slot replayed slot=11 entries=1 transactions=1
2026-09-01T12:00:02Z INFO  bm_replay::feed: slot replayed slot=12 entries=1 transactions=1
";
    let bm_seq = parse_bm_slot_replayed_log(text);
    let bm_trace = TransitionTrace::single("bm.log", bm_seq.clone(), Commitment::Processed);
    assert_eq!(bm_trace.commitment(Commitment::Processed).len(), 3);
    assert!(bm_trace.commitment(Commitment::Confirmed).is_empty());

    let poller_text = [
        row("2026-09-01T12:00:00Z", Some(10), Some(10), Some(8)),
        row("2026-09-01T12:00:01Z", Some(11), Some(11), Some(9)),
        row("2026-09-01T12:00:02Z", Some(12), Some(12), Some(10)),
    ]
    .concat();
    let path = write_temp("bm_parity_poller_match.ndjson", &poller_text);
    let reference = parse_poller_ndjson(&path).unwrap();

    let d = diff_sequences(&bm_trace, &reference, Commitment::Processed);
    assert_eq!(d.common_prefix, 3);
    assert_eq!(
        d.common_prefix,
        bm_trace.commitment(Commitment::Processed).len()
    );

    // bm's gate lags confirmed by construction today; the diff must see
    // the divergence rather than paper over it.
    let bm_confirmed = TransitionTrace::single("bm.log", bm_seq, Commitment::Confirmed);
    let d2 = diff_sequences(&bm_confirmed, &reference, Commitment::Confirmed);
    assert_eq!(d2.common_prefix, 3);
    assert!(d2.a_divergence.is_none() && d2.b_divergence.is_none());
}

#[test]
fn bm_commitments_log_parses_all_three_sequences() {
    use bm_parity::trace::parse_bm_commitments_log;
    let text = [
        "2026-09-02T00:00:01Z INFO bm_replay::feed: slot replayed slot=100 entries=4 transactions=3\n",
        "2026-09-02T00:00:01Z INFO bm_replay::feed: cluster optimistically confirmed (exact hash >2/3) slot=99\n",
        "2026-09-02T00:00:02Z INFO bm_replay::feed: slot replayed slot=101 entries=4 transactions=3\n",
        "2026-09-02T00:00:02Z INFO bm_replay::feed: cluster finalized (supermajority root) slot=64\n",
        "2026-09-02T00:00:03Z INFO bm_replay::feed: cluster optimistically confirmed (exact hash >2/3) slot=101\n",
    ]
    .concat();
    let trace = parse_bm_commitments_log("test", &text);
    let slots = |c: Commitment| {
        trace
            .commitment(c)
            .iter()
            .map(|t| t.slot)
            .collect::<Vec<_>>()
    };
    assert_eq!(slots(Commitment::Processed), vec![100, 101]);
    assert_eq!(slots(Commitment::Confirmed), vec![99, 101]);
    assert_eq!(slots(Commitment::Finalized), vec![64]);
}
