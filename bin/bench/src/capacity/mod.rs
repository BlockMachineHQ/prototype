//! `bm-bench capacity` — the concurrent-user capacity bench. Staircase
//! load levels against one bm host's Yellowstone gRPC (`--grpc-endpoint`)
//! and JSON-RPC (`--rpc-endpoint`) surfaces; every level holds a fresh
//! fleet for a fixed window and is SLO-gated. The largest passing level is
//! the sellable "this host handles N users of profile X" answer.

pub mod fleet;
pub mod minihttp;
pub mod profiles;
pub mod report;
pub mod stats;

use std::time::Duration;

use anyhow::{Context, bail};

use crate::capacity::fleet::{LevelConfig, run_level, spawn_watchdog};
use crate::capacity::minihttp::HttpEndpoint;
use crate::capacity::profiles::{Profile, SubscriptionKind};
use crate::capacity::report::{LevelResult, SloLimits, evaluate, render_json, render_markdown};
use crate::endpoint::EndpointTarget;

/// Everything the capacity run needs, resolved from CLI args.
pub struct CapacityOpts {
    pub grpc: Option<EndpointTarget>,
    pub rpc: Option<EndpointTarget>,
    pub metrics: Option<EndpointTarget>,
    pub profile: Profile,
    pub levels: Vec<usize>,
    pub hold: Duration,
    pub settle: Duration,
    pub rate: f64,
    pub churn_rate: f64,
    pub owner: String,
    pub account: String,
    pub x_token: Option<String>,
    pub limits: SloLimits,
    pub continue_on_fail: bool,
    pub out: Option<std::path::PathBuf>,
    pub connect_timeout: Duration,
}

/// Parse a comma-separated ascending-ish level list ("10,25,50").
pub fn parse_levels(raw: &str) -> anyhow::Result<Vec<usize>> {
    let mut levels = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let level: usize = part
            .parse()
            .with_context(|| format!("level {part:?} is not a positive integer"))?;
        if level == 0 {
            bail!("levels must be ≥ 1");
        }
        levels.push(level);
    }
    // De-duplicate and sort ascending so the staircase is monotone.
    levels.sort_unstable();
    levels.dedup();
    if levels.is_empty() {
        bail!("no levels in --levels");
    }
    Ok(levels)
}

/// Run the full staircase. Returns (markdown, json) report bodies.
pub async fn run(opts: CapacityOpts) -> anyhow::Result<(String, String)> {
    // Endpoint validation per profile.
    if opts.profile.wants_grpc() && opts.grpc.is_none() {
        bail!("profile {} needs --grpc-endpoint", opts.profile.name());
    }
    if opts.profile.wants_rpc() && opts.rpc.is_none() {
        bail!("profile {} needs --rpc-endpoint", opts.profile.name());
    }
    let grpc_uri = opts.grpc.as_ref().map(|endpoint| endpoint.uri.clone());
    let rpc = opts
        .rpc
        .as_ref()
        .map(|e| HttpEndpoint::parse(&e.uri))
        .transpose()?;
    let metrics = opts
        .metrics
        .as_ref()
        .map(|e| HttpEndpoint::parse(&e.uri))
        .transpose()?;
    if let Some(rpc) = &rpc {
        let mut probe = minihttp::MiniHttpClient::new(rpc.clone(), opts.connect_timeout);
        probe
            .request(
                "POST",
                Some("application/json"),
                r#"{"jsonrpc":"2.0","id":0,"method":"getHealth"}"#,
            )
            .await
            .context("JSON-RPC endpoint probe failed")?;
    }

    let primary = opts.profile.primary_status();
    let header = format!(
        "- profile: {} | grpc: {} | rpc: {} | metrics: {}\n- levels: {} | settle: {}s | hold: {}s | poller rate: {}/s each | churn: {}/s\n- generated: {}",
        opts.profile.name(),
        opts.grpc
            .as_ref()
            .map(|e| e.display.clone())
            .unwrap_or_else(|| "-".into()),
        opts.rpc
            .as_ref()
            .map(|e| e.display.clone())
            .unwrap_or_else(|| "-".into()),
        opts.metrics
            .as_ref()
            .map(|e| e.display.clone())
            .unwrap_or_else(|| "-".into()),
        opts.levels
            .iter()
            .map(|l| l.to_string())
            .collect::<Vec<_>>()
            .join(","),
        opts.settle.as_secs(),
        opts.hold.as_secs(),
        opts.rate,
        opts.churn_rate,
        humantime_stamp(),
    );

    let (watchdog, max_stall) = spawn_watchdog(&tokio::runtime::Handle::current());
    let mut results: Vec<LevelResult> = Vec::new();

    for level in opts.levels {
        let mix = opts.profile.mix(level);
        let mut subscribers = Vec::with_capacity(mix.subscriber_count());
        for _ in 0..mix.slots {
            subscribers.push(SubscriptionKind::Slots { interslot: false });
        }
        for _ in 0..mix.slots_interslot {
            subscribers.push(SubscriptionKind::Slots { interslot: true });
        }
        for _ in 0..mix.accounts_owner {
            subscribers.push(SubscriptionKind::AccountsOwner {
                owner: opts.owner.clone(),
            });
        }
        for _ in 0..mix.accounts_memcmp {
            subscribers.push(SubscriptionKind::AccountsMemcmp {
                owner: opts.owner.clone(),
            });
        }
        for _ in 0..mix.accounts_one {
            subscribers.push(SubscriptionKind::AccountsOne {
                pubkey: opts.account.clone(),
            });
        }

        eprintln!(
            "=== level {level}: {} subs ({} slots, {} interslot, {} owner, {} memcmp, {} one), {} grpc pollers, {} rpc pollers ===",
            subscribers.len(),
            mix.slots,
            mix.slots_interslot,
            mix.accounts_owner,
            mix.accounts_memcmp,
            mix.accounts_one,
            mix.grpc_pollers,
            mix.rpc_pollers,
        );
        let config = LevelConfig {
            grpc_uri: grpc_uri.clone(),
            x_token: opts.x_token.clone(),
            rpc: rpc.clone(),
            metrics: metrics.clone(),
            subscribers,
            grpc_pollers: mix.grpc_pollers,
            rpc_pollers: mix.rpc_pollers,
            account: opts.account.clone(),
            rate: opts.rate,
            churn_rate: opts.churn_rate,
            settle: opts.settle,
            hold: opts.hold,
            connect_timeout: opts.connect_timeout,
            progress_every: Duration::from_secs(10),
        };
        let (_, snapshot, metrics_before, metrics_after) = run_level(&config, level).await?;
        let verdict = evaluate(&mix, &snapshot, &opts.limits, primary);
        eprintln!(
            "=== level {level}: {} ({} live, {} evict, lag p99 {} ms, gap p99 {})",
            if verdict.passed { "PASS" } else { "FAIL" },
            snapshot.live_subscribers,
            snapshot.evictions,
            stats::ms(stats::percentile(&snapshot.slot_lag_sorted, 99.0)),
            stats::ms(stats::percentile(&snapshot.slot_gaps_sorted, 99.0)),
        );
        let passed = verdict.passed;
        results.push(LevelResult {
            level,
            profile: opts.profile,
            mix,
            snapshot,
            verdict,
            metrics_before,
            metrics_after,
        });
        if !passed && !opts.continue_on_fail {
            eprintln!("=== SLO breached at level {level}; stopping staircase ===");
            break;
        }
    }
    watchdog.abort();

    let generator = format!(
        "- watchdog max scheduler stall: {} ms (sustained high values mean the generator, not the target, saturated)\n- generator rss: {}",
        max_stall.load(std::sync::atomic::Ordering::Relaxed),
        generator_rss_kb()
            .map(|kb| format!("{:.0} MB", kb as f64 / 1024.0))
            .unwrap_or_else(|| "n/a (no /proc)".into()),
    );

    let markdown = render_markdown(&results, &header, &opts.limits, primary, &generator);
    let json = render_json(&results, &header);

    if let Some(out) = &opts.out {
        std::fs::create_dir_all(out).context("create --out directory")?;
        std::fs::write(out.join("report.md"), &markdown).context("write report.md")?;
        std::fs::write(out.join("results.json"), pretty_json(&json)?)
            .context("write results.json")?;
        eprintln!(
            "wrote {}/report.md and {}/results.json",
            out.display(),
            out.display()
        );
    }
    Ok((markdown, json))
}

fn pretty_json(raw: &str) -> anyhow::Result<String> {
    let value: serde_json::Value = serde_json::from_str(raw).context("re-serialize report json")?;
    serde_json::to_string_pretty(&value).context("pretty report json")
}

fn humantime_stamp() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    // ISO-ish UTC stamp without pulling chrono: days since epoch are enough
    // precision for report provenance; seconds are exact.
    let days = now.as_secs() / 86_400;
    let secs_of_day = now.as_secs() % 86_400;
    let (year, month, day) = civil_from_days(days as i64);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60
    )
}

/// Howard Hinnant's civil-from-days algorithm (public domain).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn generator_rss_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest.split_whitespace().next()?.parse().ok();
        }
    }
    None
}

/// Default `--levels` string.
pub const DEFAULT_LEVELS: &str = "10,25,50,100,200,400,800";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_parse_sort_and_dedupe() {
        assert_eq!(parse_levels("10,25,50").unwrap(), vec![10, 25, 50]);
        assert_eq!(parse_levels("50, 10, 25, 10").unwrap(), vec![10, 25, 50]);
        assert_eq!(parse_levels("1").unwrap(), vec![1]);
        assert!(parse_levels("").is_err());
        assert!(parse_levels("0,5").is_err());
        assert!(parse_levels("10,x").is_err());
    }

    #[test]
    fn utc_stamp_shape() {
        let stamp = humantime_stamp();
        assert_eq!(stamp.len(), 20);
        assert!(stamp.ends_with('Z'));
        assert_eq!(&stamp[4..5], "-");
        // Spot-check a known instant: 2026-09-06 is day 20702.
        assert_eq!(civil_from_days(20_702), (2026, 9, 6));
    }
}
