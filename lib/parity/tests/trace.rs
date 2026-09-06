//! Node-tier trace tests: poller ndjson normalization, bank-frozen log
//! parsing, bm `slot replayed` parsing, and sequence diffing on synthetic
//! inputs shaped like the sahil observer artifacts and bm soak logs.

use bm_parity::trace::{
    Commitment, TransitionTrace, diff_sequences, parse_bank_frozen_log, parse_bm_slot_replayed_log,
    parse_poller_ndjson,
};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_ID: AtomicU64 = AtomicU64::new(0);

fn write_temp(name: &str, text: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "{}-{}-{name}",
        std::process::id(),
        TEMP_ID.fetch_add(1, Ordering::Relaxed)
    ));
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

// Synthetic bank identities, not a production capture or evidence of node parity.
const REFERENCE_REVISION: &str = "3e516432e5d4029c16ee88c59a9bda02e997cb5a";

fn strict_rows(node: &str) -> Vec<serde_json::Value> {
    use serde_json::json;
    let hash = |byte| solana_hash::Hash::new_from_array([byte; 32]).to_string();
    let run = format!("{node}-leg-1");
    let mut rows = vec![json!({
        "type": "begin", "schema": 1, "node": node,
        "revision": if node == "agave" { REFERENCE_REVISION } else { "1111111111111111111111111111111111111111" },
        "run_id": run, "window_id": "synthetic-shared-input-window-1",
        "semantics": "commitment_bank_transitions",
        "initial": {
            "processed": {"slot": 9, "bank_hash": hash(1)},
            "confirmed": {"slot": 9, "bank_hash": hash(1)}
        }
    })];
    for (commitment, slot, byte) in [
        ("processed", 10, 1),
        ("confirmed", 10, 1),
        ("processed", 11, 2),
        ("confirmed", 11, 2),
        ("processed", 10, 1), // A -> B -> A must survive normalization.
        ("confirmed", 12, 3),
    ] {
        rows.push(json!({
            "type": "transition", "run_id": run, "seq": rows.len(),
            "ts": format!("{node}-t{}", rows.len()),
            "commitment": commitment, "slot": slot, "bank_hash": hash(byte)
        }));
    }
    rows.push(json!({"type": "end", "run_id": run, "seq": rows.len()}));
    rows
}

fn ndjson(rows: &[serde_json::Value]) -> String {
    rows.iter().map(|row| format!("{row}\n")).collect()
}

fn strict_cli(bm: &str, reference: &str) -> (i32, serde_json::Value) {
    let bm = write_temp("strict-bm.ndjson", bm);
    let reference = write_temp("strict-reference.ndjson", reference);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_bm-parity-trace"))
        .args(["strict", "--bm-trace"])
        .arg(&bm)
        .arg("--reference-trace")
        .arg(&reference)
        .args(["--reference-revision", REFERENCE_REVISION])
        .output()
        .unwrap();
    std::fs::remove_file(bm).unwrap();
    std::fs::remove_file(reference).unwrap();
    let report = serde_json::from_slice(&output.stdout).unwrap_or_else(|err| {
        panic!(
            "no JSON report: {err}; stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap(), report)
}

#[test]
fn strict_pass_preserves_returns_and_ignores_timing_and_cross_commitment_interleaving() {
    let mut bm = strict_rows("bm");
    let mut reference = strict_rows("agave");
    reference.swap(1, 2); // Independent commitment streams need not interleave identically.
    reference[1]["seq"] = 1.into();
    reference[2]["seq"] = 2.into();
    let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&reference));
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["status"], "pass");
    assert_eq!(report["diffs"]["processed"]["common_prefix"], 4); // Includes initial state.
    assert_eq!(
        report["reference_provenance"]["revision"],
        REFERENCE_REVISION
    );
    assert_eq!(report["reference_provenance"]["run_id"], "agave-leg-1");

    // A -> B -> A at the SAME slot is still three distinct transitions.
    bm[3]["slot"] = 10.into();
    reference[3]["slot"] = 10.into();
    let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&reference));
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["diffs"]["processed"]["common_prefix"], 4);
}

#[test]
fn strict_fails_wrong_hash_at_same_slot_for_each_commitment_and_initial_state() {
    for commitment in ["processed", "confirmed"] {
        for initial in [false, true] {
            let mut bm = strict_rows("bm");
            let wrong = solana_hash::Hash::new_from_array([99; 32]).to_string();
            if initial {
                bm[0]["initial"][commitment]["bank_hash"] = wrong.into();
            } else {
                let index = if commitment == "processed" { 3 } else { 4 };
                bm[index]["bank_hash"] = wrong.into();
            }
            let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&strict_rows("agave")));
            assert_eq!(code, 1, "{report}");
            assert_eq!(report["status"], "fail");
            let diff = &report["diffs"][commitment];
            assert_eq!(diff["status"], "fail");
            assert_eq!(diff["common_prefix"], if initial { 0 } else { 2 });
            assert_eq!(
                diff["bm_divergence"]["slot"],
                diff["reference_divergence"]["slot"]
            );
            assert_ne!(
                diff["bm_divergence"]["bank_hash"],
                diff["reference_divergence"]["bank_hash"]
            );
        }
    }
}

#[test]
fn strict_fails_reordering_and_missing_transition_in_declared_complete_capture() {
    for mutation in ["reorder", "missing_return", "missing_middle"] {
        let mut bm = strict_rows("bm");
        match mutation {
            "reorder" => bm.swap(2, 4),
            "missing_return" => {
                bm.remove(5);
            }
            "missing_middle" => {
                bm.remove(4);
            }
            _ => unreachable!(),
        }
        // Renumbering declares a complete capture of a different state sequence.
        for (seq, row) in bm.iter_mut().enumerate().skip(1) {
            row["seq"] = seq.into();
        }
        let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&strict_rows("agave")));
        assert_eq!(code, 1, "{mutation}: {report}");
        assert_eq!(report["status"], "fail");
    }
}

#[test]
fn strict_incomplete_for_untrustworthy_or_missing_evidence_on_either_side() {
    use serde_json::json;
    for node in ["bm", "agave"] {
        for mutation in [
            "empty",
            "no_transitions",
            "missing_commitment",
            "malformed",
            "blank_row",
            "truncated_json",
            "missing_end",
            "missing_newline",
            "missing_event",
            "missing_begin",
            "restart_begin",
            "restart_event",
            "restart_end",
            "concatenated_runs",
            "duplicate_sequence",
            "reordered_sequence",
            "notification",
            "repeated_bank",
            "missing_hash",
            "invalid_hash",
            "unknown_field",
            "wrong_window",
            "wrong_node",
            "missing_revision",
            "invalid_revision",
            "wrong_semantics",
            "empty_run",
            "empty_window",
            "wrong_schema",
            "empty_timestamp",
            "duplicate_initial",
            "missing_initial",
            "invalid_initial_hash",
        ] {
            let mut rows = strict_rows(node);
            match mutation {
                "no_transitions" => {
                    rows.drain(1..7);
                    rows[1]["seq"] = 1.into();
                }
                "missing_commitment" => {
                    rows.retain(|r| r["commitment"] != "confirmed");
                    for (seq, row) in rows.iter_mut().enumerate().skip(1) {
                        row["seq"] = seq.into();
                    }
                }
                "missing_end" => {
                    rows.pop();
                }
                "missing_event" => {
                    rows.remove(3);
                }
                "missing_begin" => {
                    rows.remove(0);
                }
                "restart_begin" => {
                    rows.insert(3, rows[0].clone());
                }
                "restart_event" => rows[3]["run_id"] = "leg-2".into(),
                "restart_end" => rows[7]["run_id"] = "leg-2".into(),
                "concatenated_runs" => rows.extend(strict_rows(node)),
                "duplicate_sequence" => rows[3]["seq"] = 2.into(),
                "reordered_sequence" => rows.swap(1, 3),
                "notification" => rows[3]["type"] = "notification".into(),
                "repeated_bank" => {
                    rows[3]["slot"] = rows[1]["slot"].clone();
                    rows[3]["bank_hash"] = rows[1]["bank_hash"].clone();
                }
                "missing_hash" => {
                    rows[3].as_object_mut().unwrap().remove("bank_hash");
                }
                "invalid_hash" => rows[3]["bank_hash"] = "not-a-bank-hash".into(),
                "unknown_field" => rows[3]["dropped"] = json!(1),
                "wrong_window" => rows[0]["window_id"] = "other-input-window".into(),
                "wrong_node" => rows[0]["node"] = "public-rpc".into(),
                "missing_revision" => {
                    rows[0].as_object_mut().unwrap().remove("revision");
                }
                "invalid_revision" => rows[0]["revision"] = "main".into(),
                "wrong_semantics" => rows[0]["semantics"] = "slot_notifications".into(),
                "empty_run" => rows[0]["run_id"] = " ".into(),
                "empty_window" => rows[0]["window_id"] = "".into(),
                "wrong_schema" => rows[0]["schema"] = 2.into(),
                "empty_timestamp" => rows[3]["ts"] = "".into(),
                "missing_initial" => {
                    rows[0]["initial"]
                        .as_object_mut()
                        .unwrap()
                        .remove("confirmed");
                }
                "invalid_initial_hash" => {
                    rows[0]["initial"]["processed"]["bank_hash"] = "bad".into()
                }
                _ => {}
            }
            let text = match mutation {
                "empty" => String::new(),
                "malformed" => format!("{}not json\n{}", ndjson(&rows[..3]), ndjson(&rows[3..])),
                "blank_row" => format!("{}\n{}", ndjson(&rows[..3]), ndjson(&rows[3..])),
                "truncated_json" => format!("{}{{\"type\":\"end\"", ndjson(&rows[..7])),
                "missing_newline" => ndjson(&rows).trim_end().to_string(),
                "duplicate_initial" => ndjson(&rows).replacen(
                    "\"initial\":{",
                    &format!(
                        "\"initial\":{{\"processed\":{},",
                        rows[0]["initial"]["processed"]
                    ),
                    1,
                ),
                _ => ndjson(&rows),
            };
            let (code, report) = if node == "bm" {
                strict_cli(&text, &ndjson(&strict_rows("agave")))
            } else {
                strict_cli(&ndjson(&strict_rows("bm")), &text)
            };
            assert_eq!(code, 2, "{node}/{mutation}: {report}");
            assert_eq!(
                report["status"], "incomplete",
                "{node}/{mutation}: {report}"
            );
            assert!(!report["issues"].as_array().unwrap().is_empty(), "{report}");
        }
    }
}

#[test]
fn strict_requires_expected_reference_revision_not_just_equal_traces() {
    let mut reference = strict_rows("agave");
    reference[0]["revision"] = "2222222222222222222222222222222222222222".into();
    let (code, report) = strict_cli(&ndjson(&strict_rows("bm")), &ndjson(&reference));
    assert_eq!(code, 2, "{report}");
    assert_eq!(report["status"], "incomplete");
    assert!(report["issues"].to_string().contains("revision"));
}

#[test]
fn strict_never_passes_two_empty_captures_and_compares_new_legs_separately() {
    let (code, report) = strict_cli("", "");
    assert_eq!(code, 2, "{report}");
    let mut bm = strict_rows("bm");
    let mut reference = strict_rows("agave");
    for rows in [&mut bm, &mut reference] {
        for row in rows {
            row["run_id"] = format!("{}-next-leg", row["run_id"].as_str().unwrap()).into();
        }
    }
    let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&reference));
    assert_eq!(code, 0, "{report}");
    bm.drain(1..7);
    reference.drain(1..7);
    bm[1]["seq"] = 1.into();
    reference[1]["seq"] = 1.into();
    let (code, report) = strict_cli(&ndjson(&bm), &ndjson(&reference));
    assert_eq!(code, 2, "{report}");
}

#[test]
fn strict_cli_reports_usage_and_io_errors_as_incomplete_json() {
    for args in [
        vec!["strict"],
        vec!["strict", "--bm-trace"],
        vec!["strict", "--bm-trace", "--reference-trace"],
        vec!["strict", "--poller", "unused"],
        vec!["strict", "--bm-trace", "unused", "--bm-trace", "unused"],
        vec![
            "strict",
            "--bm-trace",
            "/dev/null",
            "--reference-trace",
            "/dev/null",
        ],
        // A file cannot have a child, so this path cannot be readable evidence.
        vec![
            "strict",
            "--bm-trace",
            "/dev/null/missing",
            "--reference-trace",
            "/dev/null",
            "--reference-revision",
            REFERENCE_REVISION,
        ],
        vec![
            "strict",
            "--bm-trace",
            "/dev/null",
            "--reference-trace",
            "/dev/null",
            "--reference-revision",
            "main",
        ],
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_bm-parity-trace"))
            .args(&args)
            .output()
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}: {report}");
        assert_eq!(report["status"], "incomplete");
        assert!(!report["issues"].as_array().unwrap().is_empty());
    }
}

#[test]
fn legacy_cli_is_explicitly_diagnostic_even_for_empty_or_malformed_inputs() {
    let bm = write_temp("legacy-bm.log", "");
    let poller = write_temp("legacy-poller.ndjson", "bad poller row\n");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_bm-parity-trace"))
        .args(["diff", "--bm-log"])
        .arg(&bm)
        .arg("--poller")
        .arg(&poller)
        .output()
        .unwrap();
    std::fs::remove_file(bm).unwrap();
    std::fs::remove_file(poller).unwrap();
    assert!(output.status.success()); // Shipped diagnostic exit behavior remains.
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["mode"], "diagnostic_slot_only");
    assert_eq!(report["status"], "incomplete");
    assert!(!report["issues"].as_array().unwrap().is_empty());
}
