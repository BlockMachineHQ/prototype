//! Virtual-user tasks and the per-level runner. One level spawns a fresh
//! fleet (every VU measures only within its level), holds it for the
//! configured window, then lets the VUs self-terminate at the level
//! deadline and joins them — no cross-level state survives.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail};
use bm_stream::proto::geyser::geyser_client::GeyserClient;
use bm_stream::proto::geyser::subscribe_update::UpdateOneof;
use bm_stream::proto::geyser::{
    GetBlockHeightRequest, GetLatestBlockhashRequest, GetSlotRequest, PingRequest, SubscribeRequest,
};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tokio_stream::iter as stream_iter;
use tonic::metadata::Ascii;
use tonic::metadata::MetadataValue;
use tonic::{Code, Request};

use crate::capacity::minihttp::{HttpEndpoint, MiniHttpClient};
use crate::capacity::profiles::SubscriptionKind;
use crate::capacity::stats::Samples;
use crate::status::StatusKey;

/// How a subscriber's stream ended (everything except a clean level end).
#[derive(Debug, PartialEq, Eq)]
enum StreamEnd {
    /// Server answered `resource_exhausted` — the bridge evicted this
    /// subscription for backlog. Terminal for the level: no reconnect.
    Evicted,
    /// Any other end: server-closed stream, transport error, refused
    /// subscription. Also terminal for the level.
    Ended(String),
}

/// One level's full configuration, resolved from the CLI by the caller.
pub struct LevelConfig {
    /// Tonic URI (`http://host:port`) when the profile uses gRPC.
    pub grpc_uri: Option<String>,
    pub x_token: Option<String>,
    /// Parsed HTTP endpoint when the profile uses JSON-RPC.
    pub rpc: Option<HttpEndpoint>,
    /// Parsed HTTP endpoint for optional `/metrics` scrapes.
    pub metrics: Option<HttpEndpoint>,
    /// Subscriber kinds for this level, in VU-index order.
    pub subscribers: Vec<SubscriptionKind>,
    /// Unary gRPC poller count.
    pub grpc_pollers: usize,
    /// JSON-RPC poller count.
    pub rpc_pollers: usize,
    /// Target account for RPC getAccountInfo/getBalance pollers.
    pub account: String,
    /// Per-poller target request rate (req/s each).
    pub rate: f64,
    /// Background churn clients per second (0 = off).
    pub churn_rate: f64,
    /// Warm-up window before the hold window.
    pub settle: Duration,
    /// Measurement window.
    pub hold: Duration,
    pub connect_timeout: Duration,
    /// Progress line cadence during the hold window.
    pub progress_every: Duration,
}

/// Rough per-account protocol overhead on top of `data` (SubscribeUpdate
/// framing, pubkey/owner hashes, timestamps) for MB/s accounting.
const ACCOUNT_UPDATE_OVERHEAD_BYTES: u64 = 256;

async fn connect_stream(
    grpc_uri: &str,
    x_token: Option<&str>,
    request: SubscribeRequest,
    timeout: Duration,
) -> anyhow::Result<tonic::Streaming<bm_stream::proto::geyser::SubscribeUpdate>> {
    let connect = async {
        let mut client = GeyserClient::connect(grpc_uri.to_owned()).await?;
        let mut grpc_request = Request::new(stream_iter(std::iter::once(request)));
        if let Some(token) = x_token {
            grpc_request
                .metadata_mut()
                .insert("x-token", MetadataValue::try_from(token)?);
        }
        let stream = client.subscribe(grpc_request).await?.into_inner();
        anyhow::Ok(stream)
    };
    tokio::time::timeout(timeout, connect)
        .await
        .map_err(|_| anyhow!("subscribe connect timeout"))?
}

/// One subscriber VU: connect (retrying until the level deadline), then
/// deliver updates into `samples` until the deadline or the stream ends.
async fn subscriber_task(
    vu: usize,
    kind: SubscriptionKind,
    grpc_uri: String,
    x_token: Option<String>,
    samples: Arc<Samples>,
    deadline: Instant,
    connect_timeout: Duration,
) {
    let retry_backoff = Duration::from_secs(2);
    let level_start = samples.started_at;
    while Instant::now() < deadline {
        samples.connect_attempts.fetch_add(1, Ordering::Relaxed);
        let connect_started = Instant::now();
        match connect_stream(
            &grpc_uri,
            x_token.as_deref(),
            kind.request(),
            connect_timeout,
        )
        .await
        {
            Ok(mut inbound) => {
                let connected = connect_started.elapsed();
                let mut first_update: Option<Duration> = None;
                loop {
                    let message = tokio::select! {
                        biased;
                        _ = sleep_until(deadline) => return,
                        message = inbound.message() => message,
                    };
                    match message {
                        Ok(Some(update)) => {
                            let now = Instant::now();
                            if first_update.is_none() {
                                first_update = Some(level_start.elapsed());
                                eprintln!(
                                    "[vu {vu}] connected in {ms:.0} ms, first update at {first:.0} ms",
                                    ms = connected.as_secs_f64() * 1e3,
                                    first = first_update.unwrap().as_secs_f64() * 1e3,
                                );
                            }
                            match update.update_oneof {
                                Some(UpdateOneof::Slot(slot)) => {
                                    if let Some(key) = StatusKey::from_wire(slot.status) {
                                        samples.note_slot(vu, slot.slot, key, now);
                                    }
                                }
                                Some(UpdateOneof::Account(account)) => {
                                    let bytes = account
                                        .account
                                        .as_ref()
                                        .map(|info| info.data.len() as u64)
                                        .unwrap_or(0)
                                        + ACCOUNT_UPDATE_OVERHEAD_BYTES;
                                    samples.note_account(vu, bytes);
                                }
                                _ => {}
                            }
                        }
                        Err(status) => {
                            let end = if status.code() == Code::ResourceExhausted {
                                samples.evictions.fetch_add(1, Ordering::Relaxed);
                                StreamEnd::Evicted
                            } else {
                                samples.stream_ended_other.fetch_add(1, Ordering::Relaxed);
                                StreamEnd::Ended(format!("stream error: {status}"))
                            };
                            samples.note_stream_error(format!("vu {vu}: {end:?}"));
                            return;
                        }
                        Ok(None) => {
                            samples.stream_ended_other.fetch_add(1, Ordering::Relaxed);
                            samples.note_stream_error(format!("vu {vu}: stream closed"));
                            return;
                        }
                    }
                }
            }
            Err(error) => {
                samples.connect_failures.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!("vu {vu}: connect: {error}"));
                sleep(retry_backoff).await;
            }
        }
    }
}

/// Stamp the optional token on one request's metadata.
fn stamp_token<T>(request: &mut Request<T>, token: Option<&MetadataValue<Ascii>>) {
    if let Some(value) = token {
        request.metadata_mut().insert("x-token", value.clone());
    }
}

/// One unary gRPC poller VU: rotating get_slot / get_block_height /
/// get_latest_blockhash / ping at `rate` requests/s.
async fn grpc_poller_task(
    grpc_uri: String,
    x_token: Option<String>,
    samples: Arc<Samples>,
    deadline: Instant,
    rate: f64,
    connect_timeout: Duration,
) {
    let retry_backoff = Duration::from_secs(2);
    let mut client = loop {
        if Instant::now() >= deadline {
            return;
        }
        samples.connect_attempts.fetch_add(1, Ordering::Relaxed);
        let connect =
            tokio::time::timeout(connect_timeout, GeyserClient::connect(grpc_uri.clone())).await;
        match connect {
            Ok(Ok(client)) => break client,
            Ok(Err(error)) => {
                samples.connect_failures.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!("grpc poller connect: {error}"));
                sleep(retry_backoff).await;
            }
            Err(_) => {
                samples.connect_failures.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error("grpc poller connect: timeout".to_owned());
                sleep(retry_backoff).await;
            }
        }
    };
    let token: Option<MetadataValue<Ascii>> = x_token
        .as_deref()
        .and_then(|token| MetadataValue::try_from(token).ok());
    let period = Duration::from_secs_f64(1.0 / rate.max(0.01));
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rotation = 0u8;
    loop {
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => return,
            _ = tick.tick() => {}
        }
        let started = Instant::now();
        let call = match rotation % 4 {
            0 => {
                let mut request = Request::new(GetSlotRequest::default());
                stamp_token(&mut request, token.as_ref());
                client.get_slot(request).await.map(|_| ())
            }
            1 => {
                let mut request = Request::new(GetBlockHeightRequest::default());
                stamp_token(&mut request, token.as_ref());
                client.get_block_height(request).await.map(|_| ())
            }
            2 => {
                let mut request = Request::new(GetLatestBlockhashRequest::default());
                stamp_token(&mut request, token.as_ref());
                client.get_latest_blockhash(request).await.map(|_| ())
            }
            _ => {
                let mut request = Request::new(PingRequest { count: 1 });
                stamp_token(&mut request, token.as_ref());
                client.ping(request).await.map(|_| ())
            }
        };
        match call {
            Ok(()) => samples.note_grpc_lat(started.elapsed().as_secs_f64() * 1e3),
            Err(status) => {
                samples.grpc_errors.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!("grpc poller call: {status}"));
            }
        }
        rotation = rotation.wrapping_add(1);
    }
}

/// One JSON-RPC poller VU: rotating getSlot / getLatestBlockhash /
/// getBlockHeight / getAccountInfo(base64+zstd) / getBalance at `rate`.
async fn rpc_poller_task(
    endpoint: HttpEndpoint,
    account: String,
    samples: Arc<Samples>,
    deadline: Instant,
    rate: f64,
    connect_timeout: Duration,
) {
    let mut client = MiniHttpClient::new(endpoint, connect_timeout);
    let period = Duration::from_secs_f64(1.0 / rate.max(0.01));
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rotation = 0u8;
    loop {
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => return,
            _ = tick.tick() => {}
        }
        let body = match rotation % 5 {
            0 => r#"{"jsonrpc":"2.0","id":1,"method":"getSlot","params":[]}"#.to_owned(),
            1 => r#"{"jsonrpc":"2.0","id":1,"method":"getLatestBlockhash","params":[]}"#.to_owned(),
            2 => r#"{"jsonrpc":"2.0","id":1,"method":"getBlockHeight","params":[]}"#.to_owned(),
            3 => format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"getAccountInfo","params":["{account}",{{"encoding":"base64+zstd"}}]}}"#
            ),
            _ => format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"getBalance","params":["{account}"]}}"#
            ),
        };
        let started = Instant::now();
        match client
            .request("POST", Some("application/json"), &body)
            .await
        {
            Ok(response) if response.status == 200 && !response.body.contains("\"error\"") => {
                samples.note_rpc_lat(started.elapsed().as_secs_f64() * 1e3);
            }
            Ok(response) => {
                samples.rpc_errors.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!(
                    "rpc status {}: {}",
                    response.status, response.body
                ));
            }
            Err(error) => {
                samples.rpc_errors.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!("rpc: {error}"));
            }
        }
        rotation = rotation.wrapping_add(1);
    }
}

/// One churn client: connect, subscribe interslot slots, wait for the first
/// update (bounded), disconnect. Measures connect + time-to-first-update.
async fn churn_client(
    grpc_uri: String,
    x_token: Option<String>,
    samples: Arc<Samples>,
    first_update_timeout: Duration,
    connect_timeout: Duration,
) {
    let request = SubscriptionKind::Slots { interslot: true }.request();
    samples.connect_attempts.fetch_add(1, Ordering::Relaxed);
    let mut inbound =
        match connect_stream(&grpc_uri, x_token.as_deref(), request, connect_timeout).await {
            Ok(inbound) => inbound,
            Err(error) => {
                samples.connect_failures.fetch_add(1, Ordering::Relaxed);
                samples.churn_fail.fetch_add(1, Ordering::Relaxed);
                samples.note_stream_error(format!("churn connect: {error}"));
                return;
            }
        };
    let started = Instant::now();
    let first = tokio::time::timeout(first_update_timeout, inbound.message()).await;
    match first {
        Ok(Ok(Some(_))) => {
            samples.churn_ok.fetch_add(1, Ordering::Relaxed);
            samples.note_churn_ttfu(started.elapsed().as_secs_f64() * 1e3);
        }
        _ => {
            samples.churn_fail.fetch_add(1, Ordering::Relaxed);
        }
    }
    // Drop: the connection closes and the server lazily sweeps the
    // subscriber on its next publish.
}

/// Rate-limited churn spawner for one level.
async fn churn_task(
    grpc_uri: String,
    x_token: Option<String>,
    samples: Arc<Samples>,
    deadline: Instant,
    churn_rate: f64,
    connect_timeout: Duration,
) {
    let period = Duration::from_secs_f64(1.0 / churn_rate.max(0.01));
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => return,
            _ = tick.tick() => {}
        }
        let samples = Arc::clone(&samples);
        let uri = grpc_uri.clone();
        let token = x_token.clone();
        tokio::spawn(async move {
            churn_client(
                uri,
                token,
                samples,
                Duration::from_secs(10),
                connect_timeout,
            )
            .await
        });
    }
}

async fn sleep_until(deadline: Instant) {
    tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).await;
}

/// Counter pair for one progress line's rate math.
fn counter_pair(value: u64, previous: &mut u64) -> u64 {
    let delta = value.saturating_sub(*previous);
    *previous = value;
    delta
}

/// Run one staircase level: spawn the fleet, settle, hold with progress
/// lines, join, snapshot. Returns the frozen aggregates plus the raw
/// selected `/metrics` lines scraped at level start and end.
pub async fn run_level(
    config: &LevelConfig,
    level: usize,
) -> anyhow::Result<(
    Arc<Samples>,
    crate::capacity::stats::SamplesSnapshot,
    Option<Vec<String>>,
    Option<Vec<String>>,
)> {
    let metrics_before = scrape_selected(config.metrics.as_ref(), config.connect_timeout).await?;
    let slot_based: Vec<bool> = config
        .subscribers
        .iter()
        .map(|kind| matches!(kind, SubscriptionKind::Slots { .. }))
        .collect();
    let samples = Samples::new(&slot_based);
    let deadline = Instant::now() + config.settle + config.hold;
    let mut handles: Vec<JoinHandle<()>> = Vec::new();

    for (vu, kind) in config.subscribers.clone().into_iter().enumerate() {
        let Some(grpc_uri) = config.grpc_uri.clone() else {
            bail!("subscriber requested but no gRPC endpoint configured");
        };
        handles.push(tokio::spawn(subscriber_task(
            vu,
            kind,
            grpc_uri,
            config.x_token.clone(),
            Arc::clone(&samples),
            deadline,
            config.connect_timeout,
        )));
    }
    for _ in 0..config.grpc_pollers {
        let Some(grpc_uri) = config.grpc_uri.clone() else {
            bail!("grpc poller requested but no gRPC endpoint configured");
        };
        handles.push(tokio::spawn(grpc_poller_task(
            grpc_uri,
            config.x_token.clone(),
            Arc::clone(&samples),
            deadline,
            config.rate,
            config.connect_timeout,
        )));
    }
    for _ in 0..config.rpc_pollers {
        let Some(rpc) = config.rpc.clone() else {
            bail!("rpc poller requested but no JSON-RPC endpoint configured");
        };
        handles.push(tokio::spawn(rpc_poller_task(
            rpc,
            config.account.clone(),
            Arc::clone(&samples),
            deadline,
            config.rate,
            config.connect_timeout,
        )));
    }
    if config.churn_rate > 0.0 {
        let Some(grpc_uri) = config.grpc_uri.clone() else {
            bail!("churn requested but no gRPC endpoint configured");
        };
        handles.push(tokio::spawn(churn_task(
            grpc_uri,
            config.x_token.clone(),
            Arc::clone(&samples),
            deadline,
            config.churn_rate,
            config.connect_timeout,
        )));
    }

    // Settle window: connections establish; no measurement gating.
    sleep(config.settle).await;

    // Hold window with periodic progress lines.
    let hold_deadline = Instant::now() + config.hold;
    let mut last_slot_updates = 0u64;
    let mut last_account_updates = 0u64;
    let mut last_account_bytes = 0u64;
    let tick_secs = config.progress_every.as_secs_f64().max(1.0);
    while Instant::now() < hold_deadline {
        let next = (Instant::now() + config.progress_every).min(hold_deadline);
        tokio::time::sleep(next.saturating_duration_since(Instant::now())).await;
        let slot_updates: u64 = samples
            .slot_updates
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .sum();
        let accounts = samples.account_updates.load(Ordering::Relaxed);
        let bytes = samples.account_bytes.load(Ordering::Relaxed);
        let live = samples
            .vu_slots
            .iter()
            .filter(|vu| vu.live.load(Ordering::Relaxed))
            .count();
        eprintln!(
            "[level {level} +{:>4.0}s] live {}/{} evict {} | slot upd {:>6.0}/s | acct upd {:>7.0}/s {:>6.1} MB/s | rpc {} (err {}) | grpc {} (err {})",
            config.hold.as_secs_f64()
                - hold_deadline
                    .saturating_duration_since(Instant::now())
                    .as_secs_f64(),
            live,
            config.subscribers.len(),
            samples.evictions.load(Ordering::Relaxed),
            counter_pair(slot_updates, &mut last_slot_updates) as f64 / tick_secs,
            counter_pair(accounts, &mut last_account_updates) as f64 / tick_secs,
            counter_pair(bytes, &mut last_account_bytes) as f64 / tick_secs / (1024.0 * 1024.0),
            samples.rpc_completed.load(Ordering::Relaxed),
            samples.rpc_errors.load(Ordering::Relaxed),
            samples.grpc_completed.load(Ordering::Relaxed),
            samples.grpc_errors.load(Ordering::Relaxed),
        );
    }

    // Join the fleet: tasks self-terminate at the deadline; abort clears
    // any straggler stuck in a retry backoff or a hung connect.
    for handle in &handles {
        handle.abort();
    }
    for handle in handles {
        let _ = handle.await;
    }

    let metrics_after = scrape_selected(config.metrics.as_ref(), config.connect_timeout).await?;
    let snapshot = samples.snapshot();
    Ok((samples, snapshot, metrics_before, metrics_after))
}

/// Fetch `/metrics` and keep the families the capacity report cares about
/// (bridge/plugin saturation + replay health). None on any failure — the
/// scrape is optional evidence, never a gate.
async fn scrape_selected(
    endpoint: Option<&HttpEndpoint>,
    timeout: Duration,
) -> anyhow::Result<Option<Vec<String>>> {
    let Some(endpoint) = endpoint else {
        return Ok(None);
    };
    let mut client = MiniHttpClient::new(endpoint.clone(), timeout);
    let response = match client.request("GET", None, "").await {
        Ok(response) => response,
        Err(error) => {
            eprintln!("[metrics scrape failed: {error}]");
            return Ok(None);
        }
    };
    if response.status != 200 {
        eprintln!("[metrics scrape status {}]", response.status);
        return Ok(None);
    }
    const SELECTED: [&str; 10] = [
        "bm_bridge_",
        "bm_stream_",
        "bm_rpc_",
        "bm_replay_executed_frontier",
        "bm_replay_lag_slots",
        "bm_replay_slots_per_sec",
        "bm_tip_slots_per_sec",
        "bm_tip_slot",
        "bm_bank_slot",
        "bm_phase",
    ];
    Ok(Some(
        response
            .body
            .lines()
            .filter(|line| SELECTED.iter().any(|prefix| line.starts_with(prefix)))
            .map(str::to_owned)
            .collect(),
    ))
}

/// Spawn the generator self-check watchdog on the current runtime: sleeps
/// 1 s at a time and reports the worst observed scheduling stall. Returns
/// a handle to read the maximum stall (ms) after the run.
pub fn spawn_watchdog(handle: &Handle) -> (JoinHandle<()>, Arc<std::sync::atomic::AtomicU64>) {
    use std::sync::atomic::AtomicU64;
    let max_stall_ms = Arc::new(AtomicU64::new(0));
    let stall = Arc::clone(&max_stall_ms);
    let joined = handle.spawn(async move {
        loop {
            let before = Instant::now();
            sleep(Duration::from_secs(1)).await;
            let overrun = (before.elapsed().as_secs_f64() - 1.0).max(0.0) as u64;
            stall.fetch_max(overrun, Ordering::Relaxed);
        }
    });
    (joined, max_stall_ms)
}
