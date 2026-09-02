//! Node-tier trace comparison CLI for the Phase 0 differential oracle.
//!
//! `bm-parity-trace diff --bm-log FILE --poller FILE [--bank-frozen FILE]
//! [--since-ts TS] [--until-ts TS]` normalizes both sides of a matched
//! window and emits a JSON report on stdout: per-side sequence stats
//! (length, slot range, discontinuities), the reference frozen-bank
//! inventory when given, and one [`SequenceDiff`] per commitment level —
//! bm's single 52%-gate commit sequence (from `slot replayed` lines)
//! against the reference's processed/confirmed/finalized first-seen
//! sequences. Timing is tolerated to differ; ordering carries the meaning.
//!
//! The `--since-ts`/`--until-ts` window is a coarse lexicographic RFC3339
//! bound applied to both sides before comparison (equal-length prefixes
//! compare correctly at the sub-second level for these formats; use minute
//! granularity for safety).

use std::path::PathBuf;

use bm_parity::trace::{
    Commitment, SequenceDiff, TransitionTrace, diff_sequences, parse_bank_frozen_log,
    parse_bm_commitments_log, parse_poller_ndjson,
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

fn main() {
    let mut bm_log: Option<PathBuf> = None;
    let mut poller: Option<PathBuf> = None;
    let mut bank_frozen: Option<PathBuf> = None;
    let mut since_ts: Option<String> = None;
    let mut until_ts: Option<String> = None;
    let mut args = std::env::args().skip(1);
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
