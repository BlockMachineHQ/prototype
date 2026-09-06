//! `bm-bench` binary entry: `head-to-head` (two-endpoint slot-stream
//! comparison) or `capacity` (concurrent-user staircase against one bm
//! host). See `src/lib.rs` for the fairness contract and the `capacity`
//! module for the SLO model.

use std::time::Duration;

use anyhow::{Context, bail};
use bm_bench::capacity::profiles::{DEFAULT_ACCOUNT, DEFAULT_OWNER, Profile};
use bm_bench::capacity::report::SloLimits;
use bm_bench::capacity::{self, CapacityOpts, DEFAULT_LEVELS, parse_levels};
use bm_bench::collect::{BenchOpts, EndpointConfig, Side, run_bench};
use bm_bench::endpoint::EndpointTarget;
use bm_bench::report::Report;
use bm_bench::status::StatusKey;
use clap::{Parser, Subcommand};

/// Window-length guard: keeps `Instant + Duration` arithmetic away from
/// overflow. A week is far beyond any sane bench window.
const MAX_DURATION_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Parser)]
#[command(
    name = "bm-bench",
    version,
    about = "Yellowstone-facing bench: head-to-head slot-stream comparison or concurrent-user capacity staircase"
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Head-to-head slot-stream comparison between two geyser endpoints
    #[command(name = "head-to-head")]
    HeadToHead(HeadToHeadArgs),
    /// Concurrent-user capacity staircase against one bm host
    #[command(name = "capacity")]
    Capacity(CapacityArgs),
}

#[derive(clap::Args)]
struct HeadToHeadArgs {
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

#[derive(clap::Args)]
struct CapacityArgs {
    /// bm gRPC endpoint (Yellowstone geyser.Geyser), grpc://host:port or
    /// host:port. Required for every profile except rpc-poll.
    #[arg(long, env = "BM_BENCH_GRPC")]
    grpc_endpoint: Option<EndpointTarget>,
    /// bm JSON-RPC endpoint, http://host:port. Required for rpc-poll/mixed.
    #[arg(long, env = "BM_BENCH_RPC")]
    rpc_endpoint: Option<EndpointTarget>,
    /// Optional bm /metrics endpoint (http://host:9100) scraped per level.
    #[arg(long, env = "BM_BENCH_METRICS")]
    metrics_endpoint: Option<EndpointTarget>,
    /// Load profile: slots|slots-interslot|accounts-owner|accounts-memcmp|
    /// accounts-one|grpc-poll|rpc-poll|mixed
    #[arg(long)]
    profile: String,
    /// Staircase client counts, comma-separated
    #[arg(long, default_value = DEFAULT_LEVELS)]
    levels: String,
    /// Measurement seconds per level
    #[arg(long, default_value_t = 120)]
    hold_secs: u64,
    /// Warm-up seconds per level (not measured)
    #[arg(long, default_value_t = 30)]
    settle_secs: u64,
    /// Requests/second per unary/JSON-RPC poller
    #[arg(long, default_value_t = 2.0)]
    rate: f64,
    /// Background connect/disconnect clients per second (0 = off)
    #[arg(long, default_value_t = 0.0)]
    churn_rate: f64,
    /// Owner pubkey for account-subscription profiles
    #[arg(long, default_value = DEFAULT_OWNER)]
    owner: String,
    /// Account pubkey for single-account watches and RPC reads
    #[arg(long, default_value = DEFAULT_ACCOUNT)]
    account: String,
    /// Optional x-token header for gRPC
    #[arg(long)]
    x_token: Option<String>,
    /// SLO: slot fan-out lag p99 limit, ms
    #[arg(long, default_value_t = 500.0)]
    slo_lag_p99_ms: f64,
    /// SLO: per-client slot-gap p99 limit (slots behind the fleet)
    #[arg(long, default_value_t = 4.0)]
    slo_gap_p99_slots: f64,
    /// SLO: unary gRPC p99 limit, ms
    #[arg(long, default_value_t = 100.0)]
    slo_grpc_p99_ms: f64,
    /// SLO: JSON-RPC p99 limit, ms
    #[arg(long, default_value_t = 250.0)]
    slo_rpc_p99_ms: f64,
    /// SLO: max poller error rate, percent
    #[arg(long, default_value_t = 0.5)]
    slo_max_error_pct: f64,
    /// Keep climbing after an SLO failure instead of stopping
    #[arg(long)]
    continue_on_fail: bool,
    /// Write report.md + results.json into this directory
    #[arg(long)]
    out: Option<std::path::PathBuf>,
    /// Connect timeout for every client connection, seconds
    #[arg(long, default_value_t = 10)]
    connect_timeout_secs: u64,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build tokio runtime")?;
    match args.command {
        Command::HeadToHead(args) => runtime.block_on(run_head_to_head(args)),
        Command::Capacity(args) => runtime.block_on(run_capacity(args)),
    }
}

async fn run_head_to_head(args: HeadToHeadArgs) -> anyhow::Result<()> {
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
    let run = run_bench(a, b, opts).await?;
    let report = Report::compare(&run, args.tie_ms as f64);
    print!("{}", report.render(args.primary_status));
    Ok(())
}

async fn run_capacity(args: CapacityArgs) -> anyhow::Result<()> {
    let profile =
        Profile::parse(&args.profile).map_err(|error| anyhow::anyhow!("--profile: {error}"))?;
    if args.rate <= 0.0 {
        bail!("--rate must be > 0");
    }
    if args.churn_rate < 0.0 {
        bail!("--churn-rate must be >= 0");
    }
    if args.hold_secs == 0 || args.hold_secs > MAX_DURATION_SECS {
        bail!("--hold-secs must be 1..={MAX_DURATION_SECS}");
    }
    let opts = CapacityOpts {
        grpc: args.grpc_endpoint,
        rpc: args.rpc_endpoint,
        metrics: args.metrics_endpoint,
        profile,
        levels: parse_levels(&args.levels)?,
        hold: Duration::from_secs(args.hold_secs),
        settle: Duration::from_secs(args.settle_secs),
        rate: args.rate,
        churn_rate: args.churn_rate,
        owner: args.owner,
        account: args.account,
        x_token: args.x_token,
        limits: SloLimits {
            lag_p99_ms: args.slo_lag_p99_ms,
            gap_p99_slots: args.slo_gap_p99_slots,
            rpc_p99_ms: args.slo_rpc_p99_ms,
            grpc_p99_ms: args.slo_grpc_p99_ms,
            max_error_pct: args.slo_max_error_pct,
        },
        continue_on_fail: args.continue_on_fail,
        out: args.out,
        connect_timeout: Duration::from_secs(args.connect_timeout_secs),
    };
    let (markdown, _) = capacity::run(opts).await?;
    print!("{markdown}");
    Ok(())
}

/// Roughly six lines per window, but at least one second apart so short
/// windows stay readable on stderr.
fn progress_cadence(duration: Duration) -> Duration {
    (duration / 6).max(Duration::from_secs(1))
}
