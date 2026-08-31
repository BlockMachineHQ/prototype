//! `bm-bench` binary entry: parse arguments, run one observation window,
//! print the head-to-head report. See `src/lib.rs` for the fairness
//! contract.

use std::time::Duration;

use anyhow::{Context, bail};
use bm_bench::collect::{BenchOpts, EndpointConfig, Side, run_bench};
use bm_bench::endpoint::EndpointTarget;
use bm_bench::report::Report;
use bm_bench::status::StatusKey;
use clap::Parser;

/// Window-length guard: keeps `Instant + Duration` arithmetic away from
/// overflow. A week is far beyond any sane bench window.
const MAX_DURATION_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Parser)]
#[command(
    name = "bm-bench",
    version,
    about = "Head-to-head Yellowstone slot-stream bench: subscribe to slots on two geyser.Geyser endpoints, observe for a window, print per-status results and the winner"
)]
struct Args {
    /// Endpoint A, grpc://host:port or host:port (plaintext only)
    #[arg(long, env = "A_ENDPOINT")]
    a_endpoint: EndpointTarget,
    /// Optional x-token header for A
    #[arg(long, env = "A_X_TOKEN")]
    a_x_token: Option<String>,
    /// Endpoint B, grpc://host:port or host:port (plaintext only)
    #[arg(long, env = "B_ENDPOINT")]
    b_endpoint: EndpointTarget,
    /// Optional x-token header for B
    #[arg(long, env = "B_X_TOKEN")]
    b_x_token: Option<String>,
    /// Display label for A (table columns and winner line)
    #[arg(long, default_value = "A")]
    a_label: String,
    /// Display label for B (table columns and winner line)
    #[arg(long, default_value = "B")]
    b_label: String,
    /// Observation seconds once both streams are live
    #[arg(long, default_value_t = 60)]
    duration: u64,
    /// Status deciding the winner: processed|confirmed|completed|finalized
    #[arg(long, default_value = "processed")]
    primary_status: StatusKey,
    /// |delta| at or below this counts as a tie, milliseconds
    #[arg(long, default_value_t = 1)]
    tie_ms: u64,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    if args.duration == 0 || args.duration > MAX_DURATION_SECS {
        bail!("--duration must be 1..={MAX_DURATION_SECS} seconds");
    }
    let a = EndpointConfig {
        side: Side::A,
        label: args.a_label.clone(),
        display: args.a_endpoint.display.clone(),
        uri: args.a_endpoint.uri.clone(),
        x_token: args.a_x_token.clone(),
    };
    let b = EndpointConfig {
        side: Side::B,
        label: args.b_label.clone(),
        display: args.b_endpoint.display.clone(),
        uri: args.b_endpoint.uri.clone(),
        x_token: args.b_x_token.clone(),
    };
    let duration = Duration::from_secs(args.duration);
    let opts = BenchOpts {
        duration,
        progress_every: Some(progress_cadence(duration)),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build tokio runtime")?;
    let run = runtime.block_on(run_bench(a, b, opts))?;
    let report = Report::compare(&run, args.tie_ms as f64);
    print!("{}", report.render(args.primary_status));
    Ok(())
}

/// Roughly six lines per window, but at least one second apart so short
/// windows stay readable on stderr.
fn progress_cadence(duration: Duration) -> Duration {
    (duration / 6).max(Duration::from_secs(1))
}
