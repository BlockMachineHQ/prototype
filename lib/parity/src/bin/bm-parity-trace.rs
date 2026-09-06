//! Node-tier trace CLI: strict bank-identity evidence or legacy slot diagnostics.
//!
//! `bm-parity-trace strict --bm-trace FILE --reference-trace FILE
//! --reference-revision FULL_SHA` compares the strict NDJSON v1 contract in
//! `bm_parity::trace`. JSON status and exit code: pass=0, fail=1, incomplete=2
//! (also for invalid arguments/unreadable evidence). Only processed/confirmed
//! are in scope. No timestamp clipping, hash inference, or restart stitching.
//!
//! `bm-parity-trace diff --bm-log FILE --poller FILE [--bank-frozen FILE]
//! [--since-ts TS] [--until-ts TS]` retains shipped slot-only diagnostics and
//! successful-execution exit code 0. Its JSON always says `incomplete`, never
//! parity pass/fail. `processed` is a legacy label for replay events, not bank
//! selection. Frozen-bank logs are inventory only and are never joined to slots.
//!
//! The `--since-ts`/`--until-ts` window is a coarse lexicographic RFC3339
//! bound applied to both sides before comparison (equal-length prefixes
//! compare correctly at the sub-second level for these formats; use minute
//! granularity for safety).

use std::path::PathBuf;

use bm_parity::trace::{
    Commitment, SequenceDiff, StrictTraceReport, TransitionTrace, compare_strict_traces,
    diff_sequences, parse_bank_frozen_log, parse_bm_commitments_log, parse_poller_ndjson,
};
use serde::Serialize;

#[derive(Serialize)]
struct SeqStats {
    transitions: usize,
    first_slot: Option<u64>,
    last_slot: Option<u64>,
    discontinuities: usize,
    first_ts: Option<String>,
    last_ts: Option<String>,
}

fn seq_stats(seq: &[bm_parity::trace::SlotTransition]) -> SeqStats {
    let discontinuities = seq
        .windows(2)
        .filter(|w| w[1].slot != w[0].slot + 1)
        .count();
    SeqStats {
        transitions: seq.len(),
        first_slot: seq.first().map(|t| t.slot),
        last_slot: seq.last().map(|t| t.slot),
        discontinuities,
        first_ts: seq.first().map(|t| t.ts.clone()),
        last_ts: seq.last().map(|t| t.ts.clone()),
    }
}

fn in_window(ts: &str, since: &Option<String>, until: &Option<String>) -> bool {
    if let Some(since) = since
        && ts < since.as_str()
    {
        return false;
    }
    if let Some(until) = until
        && ts >= until.as_str()
    {
        return false;
    }
    true
}

fn strict_report(mut args: impl Iterator<Item = String>) -> Result<StrictTraceReport, String> {
    let mut flags = std::collections::BTreeMap::new();
    while let Some(flag) = args.next() {
        if !matches!(
            flag.as_str(),
            "--bm-trace" | "--reference-trace" | "--reference-revision"
        ) {
            return Err(format!("unknown strict argument: {flag}"));
        }
        let value = args
            .next()
            .filter(|v| !v.starts_with("--"))
            .ok_or_else(|| format!("{flag} needs a value"))?;
        if flags.insert(flag.clone(), value).is_some() {
            return Err(format!("duplicate strict argument: {flag}"));
        }
    }
    let required = |flag| flags.get(flag).ok_or_else(|| format!("missing {flag}"));
    let bm = required("--bm-trace")?;
    let reference = required("--reference-trace")?;
    let revision = required("--reference-revision")?;
    let bm_text = std::fs::read_to_string(bm).map_err(|e| format!("{bm}: {e}"))?;
    let reference_text =
        std::fs::read_to_string(reference).map_err(|e| format!("{reference}: {e}"))?;
    Ok(compare_strict_traces(
        bm,
        &bm_text,
        reference,
        &reference_text,
        revision,
    ))
}

fn main() {
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().is_some_and(|a| a == "strict") {
        args.next();
        let (code, report) = match strict_report(args) {
            Ok(report) => (
                report.status.exit_code(),
                serde_json::to_value(report).expect("report serializes"),
            ),
            Err(issue) => (
                2,
                serde_json::json!({
                    "mode": "strict_processed_confirmed", "status": "incomplete", "issues": [issue]
                }),
            ),
        };
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("report serializes")
        );
        std::process::exit(code);
    }
    if args.peek().is_some_and(|a| a == "--help" || a == "-h") {
        println!(
            "bm-parity-trace strict --bm-trace FILE --reference-trace FILE --reference-revision FULL_SHA\n\
            Strict NDJSON v1: begin (provenance + initial processed/confirmed banks), transition (run_id, seq, ts, commitment, slot, bank_hash), end (run_id, seq).\n\
            Requires lossless actual commitment-bank changes, not notifications or poll samples. See lib/parity/src/trace.rs for the exact contract.\n\
            Exit: pass=0, fail=1, incomplete=2. Finalized is not compared.\n\n\
            bm-parity-trace diff --bm-log FILE --poller FILE [--bank-frozen FILE] [--since-ts TS] [--until-ts TS]\n\
            Diagnostic slot-only report; status always incomplete, exit 0 means execution only."
        );
        return;
    }
    let mut bm_log: Option<PathBuf> = None;
    let mut poller: Option<PathBuf> = None;
    let mut bank_frozen: Option<PathBuf> = None;
    let mut since_ts: Option<String> = None;
    let mut until_ts: Option<String> = None;
    while let Some(arg) = args.next() {
        let mut value = || args.next().expect("flag needs a value");
        match arg.as_str() {
            "diff" => {}
            "--bm-log" => bm_log = Some(PathBuf::from(value())),
            "--poller" => poller = Some(PathBuf::from(value())),
            "--bank-frozen" => bank_frozen = Some(PathBuf::from(value())),
            "--since-ts" => since_ts = Some(value()),
            "--until-ts" => until_ts = Some(value()),
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    let bm_log = bm_log.unwrap_or_else(|| {
        eprintln!("usage: bm-parity-trace diff --bm-log FILE --poller FILE [--bank-frozen FILE] [--since-ts TS] [--until-ts TS]");
        std::process::exit(2);
    });
    let poller = poller.unwrap_or_else(|| {
        eprintln!("usage: bm-parity-trace diff --bm-log FILE --poller FILE [--bank-frozen FILE] [--since-ts TS] [--until-ts TS]");
        std::process::exit(2);
    });

    eprintln!(
        "diagnostic only: slot observations/notifications are not bank-transition parity evidence; use strict with lossless hash-qualified captures"
    );

    let bm_text = std::fs::read_to_string(&bm_log).expect("read bm log");
    let bm_trace = parse_bm_commitments_log(&bm_log.display().to_string(), &bm_text);
    let bm_trace = TransitionTrace {
        source: bm_trace.source,
        transitions: bm_trace
            .transitions
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    v.into_iter()
                        .filter(|t| in_window(&t.ts, &since_ts, &until_ts))
                        .collect(),
                )
            })
            .collect(),
    };
    let bm_stats = seq_stats(bm_trace.commitment(Commitment::Processed));

    let parsed = parse_poller_ndjson(&poller).expect("parse poller ndjson");
    let ref_trace = TransitionTrace {
        source: parsed.source,
        transitions: parsed
            .transitions
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    v.into_iter()
                        .filter(|t| in_window(&t.ts, &since_ts, &until_ts))
                        .collect(),
                )
            })
            .collect(),
    };
    let ref_stats = [
        (
            Commitment::Processed,
            seq_stats(ref_trace.commitment(Commitment::Processed)),
        ),
        (
            Commitment::Confirmed,
            seq_stats(ref_trace.commitment(Commitment::Confirmed)),
        ),
        (
            Commitment::Finalized,
            seq_stats(ref_trace.commitment(Commitment::Finalized)),
        ),
    ];

    let frozen = bank_frozen.map(|p| {
        let text = std::fs::read_to_string(&p).expect("read bank-frozen log");
        let banks = parse_bank_frozen_log(&text);
        let banks: Vec<_> = banks
            .into_iter()
            .filter(|b| in_window(&b.ts, &since_ts, &until_ts))
            .collect();
        serde_json::json!({
            "source": p.display().to_string(),
            "count": banks.len(),
            "first_slot": banks.first().map(|b| b.slot),
            "last_slot": banks.last().map(|b| b.slot),
        })
    });

    let mut diffs = serde_json::Map::new();
    for commitment in [
        Commitment::Processed,
        Commitment::Confirmed,
        Commitment::Finalized,
    ] {
        let diff: SequenceDiff = diff_sequences(&bm_trace, &ref_trace, commitment);
        eprintln!(
            "{}: common_prefix={} bm={} ref={} missing_from_ref={} missing_from_bm={}",
            commitment.key(),
            diff.common_prefix,
            bm_trace.commitment(commitment).len(),
            ref_trace.commitment(commitment).len(),
            diff.missing_from_b.len(),
            diff.missing_from_a.len(),
        );
        diffs.insert(
            commitment.key().to_string(),
            serde_json::to_value(&diff).expect("diff serializes"),
        );
    }

    let report = serde_json::json!({
        "mode": "diagnostic_slot_only",
        "status": "incomplete",
        "issues": [
            "Slot-only diagnostics cannot establish bank-transition parity; malformed/missing rows and run gaps may be skipped.",
            "The legacy bm processed label means slot replayed, not selected processed bank; commitment notifications need not change the served bank.",
            "Poll samples can miss transitions. Frozen banks are inventory, never evidence of selected bank identity."
        ],
        "bm": {
            "source": bm_log.display().to_string(),
            "stats": bm_stats,
        },
        "reference": {
            "source": poller.display().to_string(),
            "stats": ref_stats,
        },
        "frozen_banks": frozen,
        "diffs": diffs,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("report serializes")
    );
}
