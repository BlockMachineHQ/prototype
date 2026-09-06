//! Capacity report: per-level SLO evaluation and the markdown + JSON
//! renderings the operator reads. The SLO defines "handles N users": a
//! level passes when every criterion for its active VU kinds holds.

use crate::capacity::profiles::{FleetMix, Profile};
use crate::capacity::stats::{SamplesSnapshot, ms, percentile};
use crate::status::StatusKey;

/// Operator-visible SLO limits for one capacity run.
#[derive(Clone, Copy, Debug)]
pub struct SloLimits {
    pub lag_p99_ms: f64,
    pub gap_p99_slots: f64,
    pub rpc_p99_ms: f64,
    pub grpc_p99_ms: f64,
    /// Max combined error rate (percent) across rpc + unary-grpc pollers.
    pub max_error_pct: f64,
}

/// Why a level failed its SLO (empty + `passed` = clean pass).
#[derive(Clone, Debug, Default)]
pub struct SloVerdict {
    pub passed: bool,
    pub failures: Vec<String>,
}

/// One evaluated level.
pub struct LevelResult {
    pub level: usize,
    pub profile: Profile,
    pub mix: FleetMix,
    pub snapshot: SamplesSnapshot,
    pub verdict: SloVerdict,
    pub metrics_before: Option<Vec<String>>,
    pub metrics_after: Option<Vec<String>>,
}

/// Evaluate one snapshot against the SLO for the kinds actually present.
pub fn evaluate(
    mix: &FleetMix,
    snapshot: &SamplesSnapshot,
    limits: &SloLimits,
    primary: StatusKey,
) -> SloVerdict {
    let mut failures = Vec::new();
    let subscribers = mix.subscriber_count();

    if subscribers > 0 {
        if snapshot.evictions > 0 {
            failures.push(format!(
                "{} evictions (bridge dropped slow clients)",
                snapshot.evictions
            ));
        }
        if snapshot.stream_ended_other > 0 {
            failures.push(format!(
                "{} streams ended outside the SLO (errors/refusals)",
                snapshot.stream_ended_other
            ));
        }
        if snapshot.live_subscribers < subscribers {
            failures.push(format!(
                "{}/{} subscribers live at snapshot (connect failures: {})",
                snapshot.live_subscribers, subscribers, snapshot.connect_failures
            ));
        }
        let has_slot_subs = mix.slots + mix.slots_interslot > 0;
        if has_slot_subs {
            if let Some(p99) = percentile(&snapshot.slot_lag_sorted, 99.0)
                && p99 > limits.lag_p99_ms
            {
                failures.push(format!(
                    "{primary} fan-out lag p99 {p99:.0} ms > {} ms",
                    limits.lag_p99_ms
                ));
            }
            if let Some(p99) = percentile(&snapshot.slot_gaps_sorted, 99.0)
                && p99 > limits.gap_p99_slots
            {
                failures.push(format!(
                    "{primary} slot gap p99 {p99:.0} > {} slots behind fleet",
                    limits.gap_p99_slots
                ));
            }
        }
    }

    if mix.grpc_pollers > 0 {
        if let Some(p99) = percentile(&snapshot.grpc_lat_sorted, 99.0)
            && p99 > limits.grpc_p99_ms
        {
            failures.push(format!(
                "unary gRPC p99 {p99:.0} ms > {} ms",
                limits.grpc_p99_ms
            ));
        }
        let total = snapshot.grpc_completed + snapshot.grpc_errors;
        if total > 0 {
            let error_pct = snapshot.grpc_errors as f64 * 100.0 / total as f64;
            if error_pct > limits.max_error_pct {
                failures.push(format!(
                    "unary gRPC error rate {error_pct:.1}% > {:.1}%",
                    limits.max_error_pct
                ));
            }
        }
    }

    if mix.rpc_pollers > 0 {
        if let Some(p99) = percentile(&snapshot.rpc_lat_sorted, 99.0)
            && p99 > limits.rpc_p99_ms
        {
            failures.push(format!(
                "JSON-RPC p99 {p99:.0} ms > {} ms",
                limits.rpc_p99_ms
            ));
        }
        let total = snapshot.rpc_completed + snapshot.rpc_errors;
        if total > 0 {
            let error_pct = snapshot.rpc_errors as f64 * 100.0 / total as f64;
            if error_pct > limits.max_error_pct {
                failures.push(format!(
                    "JSON-RPC error rate {error_pct:.1}% > {:.1}%",
                    limits.max_error_pct
                ));
            }
        }
    }

    SloVerdict {
        passed: failures.is_empty(),
        failures,
    }
}

fn status_updates(snapshot: &SamplesSnapshot, key: StatusKey) -> u64 {
    snapshot.slot_updates[key.idx()]
}

/// Render the full markdown report.
pub fn render_markdown(
    results: &[LevelResult],
    header: &str,
    limits: &SloLimits,
    primary: StatusKey,
    generator: &str,
) -> String {
    let mut out = String::new();
    out.push_str("# bm-bench capacity\n\n");
    out.push_str(header);
    out.push_str(&format!(
        "\n- SLO: evictions = 0, {primary} lag p99 ≤ {:.0} ms, {primary} gap p99 ≤ {:.0} slots, \
         unary gRPC p99 ≤ {:.0} ms, JSON-RPC p99 ≤ {:.0} ms, poller errors ≤ {:.1}%\n",
        limits.lag_p99_ms,
        limits.gap_p99_slots,
        limits.grpc_p99_ms,
        limits.rpc_p99_ms,
        limits.max_error_pct
    ));

    out.push_str(
        "\n| level | subs live | evict | slot upd/s P/C/F (+dup/s) | acct upd/s | MB/s | lag p50/p95/p99 ms | gap p99 | grpc p99 ms | rpc p99 ms | rpc err | verdict |\n",
    );
    out.push_str("|---|---|---|---|---|---|---|---|---|---|---|---|\n");
    for result in results {
        let s = &result.snapshot;
        let secs = s.observed_secs.max(1.0);
        let p = status_updates(s, StatusKey::Processed);
        let c = status_updates(s, StatusKey::Confirmed);
        let f = status_updates(s, StatusKey::Finalized);
        let lag = |q: f64| ms(percentile(&s.slot_lag_sorted, q));
        out.push_str(&format!(
            "| {} | {}/{} | {} | {:.0}/{:.0}/{:.0} (+{:.0}) | {:.0} | {:.1} | {}/{}/{} | {} | {} | {} | {}/{} | {} |\n",
            result.level,
            s.live_subscribers,
            result.mix.subscriber_count(),
            s.evictions,
            p as f64 / secs,
            c as f64 / secs,
            f as f64 / secs,
            s.slot_duplicates as f64 / secs,
            s.account_updates as f64 / secs,
            s.account_bytes as f64 / secs / (1024.0 * 1024.0),
            lag(50.0),
            lag(95.0),
            lag(99.0),
            ms(percentile(&s.slot_gaps_sorted, 99.0)),
            ms(percentile(&s.grpc_lat_sorted, 99.0)),
            ms(percentile(&s.rpc_lat_sorted, 99.0)),
            s.rpc_errors,
            s.rpc_errors + s.rpc_completed,
            if result.verdict.passed { "PASS" } else { "FAIL" },
        ));
    }

    // Capacity verdict: the largest passing level.
    let passing: Vec<&LevelResult> = results.iter().filter(|r| r.verdict.passed).collect();
    out.push_str("\n## Verdict\n\n");
    if let Some(best) = passing.iter().max_by_key(|r| r.level) {
        out.push_str(&format!(
            "- Capacity: profile **{}** holds **{} clients** at the configured SLO.\n",
            best.profile.name(),
            best.level
        ));
    } else {
        out.push_str(
            "- Capacity: **no level passed** — even the smallest level breached the SLO.\n",
        );
    }
    if let Some(first_fail) = results.iter().find(|r| !r.verdict.passed) {
        out.push_str(&format!(
            "- Saturation evidence: level {} failed: {}\n",
            first_fail.level,
            first_fail.verdict.failures.join("; ")
        ));
    }
    for result in results.iter().filter(|r| !r.verdict.passed) {
        out.push_str(&format!(
            "- level {} failures: {}\n",
            result.level,
            result.verdict.failures.join("; ")
        ));
    }
    out.push_str(&format!("\n## Generator self-check\n\n{generator}\n"));

    // Raw stream error samples (capped in Samples).
    let mut printed_errors = 0;
    for result in results {
        for error in &result.snapshot.stream_errors {
            if printed_errors >= 6 {
                break;
            }
            out.push_str(&format!("- error sample: {error}\n"));
            printed_errors += 1;
        }
    }
    out
}

/// Serialize the run to JSON (report artifacts + machine-readable levels).
pub fn render_json(results: &[LevelResult], header: &str) -> String {
    use serde_json::json;
    let levels: Vec<serde_json::Value> = results
        .iter()
        .map(|result| {
            let s = &result.snapshot;
            json!({
                "level": result.level,
                "profile": result.profile.name(),
                "mix": {
                    "slots": result.mix.slots,
                    "slots_interslot": result.mix.slots_interslot,
                    "accounts_owner": result.mix.accounts_owner,
                    "accounts_memcmp": result.mix.accounts_memcmp,
                    "accounts_one": result.mix.accounts_one,
                    "grpc_pollers": result.mix.grpc_pollers,
                    "rpc_pollers": result.mix.rpc_pollers,
                },
                "passed": result.verdict.passed,
                "failures": result.verdict.failures,
                "observed_secs": s.observed_secs,
                "live_subscribers": s.live_subscribers,
                "evictions": s.evictions,
                "stream_ended_other": s.stream_ended_other,
                "connect_attempts": s.connect_attempts,
                "connect_failures": s.connect_failures,
                "slot_updates_processed": status_updates(s, StatusKey::Processed),
                "slot_updates_confirmed": status_updates(s, StatusKey::Confirmed),
                "slot_updates_finalized": status_updates(s, StatusKey::Finalized),
                "slot_duplicates": s.slot_duplicates,
                "slot_lag_ms": {
                    "samples": s.slot_lag_sorted.len(),
                    "p50": percentile(&s.slot_lag_sorted, 50.0),
                    "p95": percentile(&s.slot_lag_sorted, 95.0),
                    "p99": percentile(&s.slot_lag_sorted, 99.0),
                },
                "slot_gap_p99": percentile(&s.slot_gaps_sorted, 99.0),
                "account_updates": s.account_updates,
                "account_bytes": s.account_bytes,
                "grpc": {
                    "completed": s.grpc_completed,
                    "errors": s.grpc_errors,
                    "p50": percentile(&s.grpc_lat_sorted, 50.0),
                    "p95": percentile(&s.grpc_lat_sorted, 95.0),
                    "p99": percentile(&s.grpc_lat_sorted, 99.0),
                },
                "rpc": {
                    "completed": s.rpc_completed,
                    "errors": s.rpc_errors,
                    "p50": percentile(&s.rpc_lat_sorted, 50.0),
                    "p95": percentile(&s.rpc_lat_sorted, 95.0),
                    "p99": percentile(&s.rpc_lat_sorted, 99.0),
                },
                "churn": {
                    "ok": s.churn_ok,
                    "fail": s.churn_fail,
                    "ttfu_p50": percentile(&s.churn_ttfu_sorted, 50.0),
                    "ttfu_p99": percentile(&s.churn_ttfu_sorted, 99.0),
                },
                "stream_errors": s.stream_errors,
                "metrics_before": result.metrics_before,
                "metrics_after": result.metrics_after,
            })
        })
        .collect();
    json!({
        "tool": "bm-bench capacity",
        "header": header,
        "levels": levels,
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::sync::atomic::{AtomicBool, AtomicU64};

    fn snapshot_with(evictions: u64, live: usize, subscribers: usize) -> SamplesSnapshot {
        let mut vu_slots = Vec::new();
        for index in 0..subscribers {
            vu_slots.push(crate::capacity::stats::VuSlot {
                latest: AtomicU64::new(100),
                live: AtomicBool::new(index < live),
                slot_based: true,
                last_slot_by_status: std::sync::Mutex::new([0; 8]),
            });
        }
        SamplesSnapshot {
            observed_secs: 60.0,
            slot_updates: Default::default(),
            slot_duplicates: 0,
            slot_lag_sorted: vec![10.0; 90],
            slot_gaps_sorted: vec![1.0; live.max(1)],
            live_subscribers: live,
            evictions,
            stream_ended_other: 0,
            connect_attempts: subscribers as u64,
            connect_failures: 0,
            stream_errors: Vec::new(),
            account_updates: 0,
            account_bytes: 0,
            grpc_lat_sorted: vec![20.0; 50],
            grpc_completed: 100,
            grpc_errors: 0,
            rpc_lat_sorted: vec![30.0; 50],
            rpc_completed: 100,
            rpc_errors: 0,
            churn_ok: 0,
            churn_fail: 0,
            churn_ttfu_sorted: Vec::new(),
        }
    }

    fn limits() -> SloLimits {
        SloLimits {
            lag_p99_ms: 500.0,
            gap_p99_slots: 4.0,
            rpc_p99_ms: 250.0,
            grpc_p99_ms: 100.0,
            max_error_pct: 0.5,
        }
    }

    #[test]
    fn clean_level_passes() {
        let mix = FleetMix {
            slots: 10,
            ..FleetMix::ZERO
        };
        let snapshot = snapshot_with(0, 10, 10);
        let verdict = evaluate(&mix, &snapshot, &limits(), StatusKey::Confirmed);
        assert!(verdict.passed, "{:?}", verdict.failures);
    }

    #[test]
    fn evictions_and_lag_fail_loudly() {
        let mix = FleetMix {
            slots: 10,
            ..FleetMix::ZERO
        };
        let mut snapshot = snapshot_with(2, 8, 10);
        snapshot.slot_lag_sorted = vec![900.0; 20];
        let verdict = evaluate(&mix, &snapshot, &limits(), StatusKey::Confirmed);
        assert!(!verdict.passed);
        assert!(verdict.failures.iter().any(|f| f.contains("2 evictions")));
        assert!(verdict.failures.iter().any(|f| f.contains("lag p99")));
        assert!(
            verdict
                .failures
                .iter()
                .any(|f| f.contains("8/10 subscribers live"))
        );
        let _ = Ordering::Relaxed;
    }

    #[test]
    fn rpc_only_level_ignores_slot_checks() {
        let mix = FleetMix {
            rpc_pollers: 10,
            ..FleetMix::ZERO
        };
        let snapshot = snapshot_with(0, 0, 0);
        let verdict = evaluate(&mix, &snapshot, &limits(), StatusKey::Processed);
        assert!(verdict.passed, "{:?}", verdict.failures);
    }
}
