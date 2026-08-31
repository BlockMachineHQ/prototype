//! Subscription collection: connect to one endpoint, subscribe to slots
//! with the identical request, stamp bench-clock arrivals, and feed one
//! window loop that decides the winner's data.

use std::collections::HashMap;
use std::str::FromStr;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow};
use bm_stream::proto::geyser::geyser_client::GeyserClient;
use bm_stream::proto::geyser::subscribe_update::UpdateOneof;
use bm_stream::proto::geyser::{SubscribeRequest, SubscribeRequestFilterSlots};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_stream::iter as stream_iter;
use tonic::Request;
use tonic::metadata::MetadataValue;

use crate::status::StatusKey;

/// How long an endpoint has to connect and get its subscription accepted
/// before the bench fails loudly.
const LIVE_TIMEOUT: Duration = Duration::from_secs(15);
/// Grace for collectors to observe the stop signal and exit before the
/// bench aborts their tasks.
const STOP_GRACE: Duration = Duration::from_secs(10);
/// Backlog room on the collector-to-window channel. Mainnet cadence is a
/// few dozen slot updates per second per endpoint; this only smooths the
/// task handoff.
const EVENT_CHANNEL_CAPACITY: usize = 4096;

/// One benchmark side.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Side {
    A,
    B,
}

/// Connection/subscription config for one side.
#[derive(Clone, Debug)]
pub struct EndpointConfig {
    pub side: Side,
    pub label: String,
    pub display: String,
    pub uri: String,
    pub x_token: Option<String>,
}

/// First-arrival samples from one endpoint, keyed by `(slot, status)`.
#[derive(Debug, Default)]
pub struct EndpointSamples {
    pub label: String,
    pub endpoint: String,
    pub first: HashMap<(u64, StatusKey), Instant>,
    pub total_updates: u64,
}

impl EndpointSamples {
    pub fn slots_with(&self, status: StatusKey) -> impl Iterator<Item = u64> + '_ {
        self.first
            .keys()
            .filter(move |(_, key)| *key == status)
            .map(|(slot, _)| *slot)
    }

    pub fn max_slot(&self, status: StatusKey) -> Option<u64> {
        self.slots_with(status).max()
    }
}

/// Window parameters.
pub struct BenchOpts {
    pub duration: Duration,
    /// Progress line cadence on stderr; `None` stays quiet.
    pub progress_every: Option<Duration>,
}

/// Result of one observation window.
pub struct BenchRun {
    pub a: EndpointSamples,
    pub b: EndpointSamples,
    /// Connect-to-live latency per side, measured from bench start.
    pub a_live: Duration,
    pub b_live: Duration,
    /// Why a stream ended before the window closed, per side.
    pub a_ended: Option<String>,
    pub b_ended: Option<String>,
    /// Requested window length.
    pub requested: Duration,
    /// Observed window length (shorter if a stream died early).
    pub observed: Duration,
}

/// The identical request every endpoint gets. `interslot_updates: true` is
/// required for bm to forward `SLOT_PROCESSED`; Agave ignores the unknown
/// field. No commitment filter: every observed status flows.
fn slots_request() -> SubscribeRequest {
    SubscribeRequest {
        slots: HashMap::from([(
            "bench".to_owned(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: None,
                interslot_updates: Some(true),
            },
        )]),
        ..Default::default()
    }
}

enum Event {
    Live(Side),
    Sample(Side, (u64, StatusKey), Instant),
    Ended(Side, String),
}

/// Run one head-to-head window: both collectors live, observe for
/// `opts.duration`, then stop and collapse first arrivals.
pub async fn run_bench(
    a: EndpointConfig,
    b: EndpointConfig,
    opts: BenchOpts,
) -> anyhow::Result<BenchRun> {
    let mut meta = HashMap::new();
    meta.insert(a.side, (a.label.clone(), a.display.clone()));
    meta.insert(b.side, (b.label.clone(), b.display.clone()));

    let (tx, mut rx) = mpsc::channel::<Event>(EVENT_CHANNEL_CAPACITY);
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks = JoinSet::new();
    for config in [a, b] {
        let tx = tx.clone();
        let mut stop = stop_rx.clone();
        tasks.spawn(async move {
            let side = config.side;
            if let Err(error) = collect_stream(&config, &mut stop, &tx).await {
                let _ = tx.send(Event::Ended(side, format!("{error:#}"))).await;
            }
        });
    }
    drop(tx);

    // Phase 1: both endpoints must go live, or the bench fails loudly.
    let start = Instant::now();
    let live_deadline = start + LIVE_TIMEOUT;
    let mut live: HashMap<Side, Duration> = HashMap::new();
    while live.len() < 2 {
        let event = tokio::time::timeout_at(live_deadline.into(), rx.recv())
            .await
            .map_err(|_| {
                anyhow!(
                    "not all endpoints went live within {} s (live: A={}, B={})",
                    LIVE_TIMEOUT.as_secs(),
                    live.contains_key(&Side::A),
                    live.contains_key(&Side::B),
                )
            })?
            .ok_or_else(|| anyhow!("collectors exited before both streams went live"))?;
        match event {
            Event::Live(side) => {
                live.insert(side, start.elapsed());
            }
            // Pre-window samples are dropped by design: the window starts
            // only once both streams are live.
            Event::Sample(..) => {}
            Event::Ended(side, error) => {
                let (label, display) = &meta[&side];
                return Err(anyhow!(
                    "{side:?} ({label}, {display}) never went live: {error}"
                ));
            }
        }
    }

    // Phase 2: the observation window.
    let t0 = Instant::now();
    let window_end = t0 + opts.duration;
    let mut first: HashMap<(Side, (u64, StatusKey)), Instant> = HashMap::new();
    let mut totals: HashMap<Side, u64> = HashMap::new();
    let mut max_processed: HashMap<Side, u64> = HashMap::new();
    let mut ended: HashMap<Side, String> = HashMap::new();
    let progress_every = opts.progress_every;
    let mut progress_next = progress_every.map(|every| t0 + every);
    while Instant::now() < window_end && ended.len() < 2 {
        let wake = progress_next.map_or(window_end, |next| next.min(window_end));
        let event = match tokio::time::timeout_at(wake.into(), rx.recv()).await {
            Ok(Some(event)) => event,
            // All senders dropped: both collectors are done.
            Ok(None) => break,
            Err(_elapsed) => {
                if progress_next.is_some_and(|next| Instant::now() >= next) {
                    eprintln!(
                        "t+{:>5.1}s  A: {} updates (max processed {})  B: {} updates (max processed {})",
                        t0.elapsed().as_secs_f64(),
                        totals.get(&Side::A).copied().unwrap_or(0),
                        max_processed.get(&Side::A).copied().unwrap_or(0),
                        totals.get(&Side::B).copied().unwrap_or(0),
                        max_processed.get(&Side::B).copied().unwrap_or(0),
                    );
                    progress_next = progress_next.map(|next| {
                        let every = progress_every.unwrap_or_default();
                        let mut next = next + every;
                        while next <= Instant::now() {
                            next += every;
                        }
                        next
                    });
                }
                continue;
            }
        };
        match event {
            Event::Live(_) => {}
            Event::Sample(side, key, arrival) => {
                if arrival >= t0 {
                    *totals.entry(side).or_insert(0) += 1;
                    first
                        .entry((side, key))
                        .and_modify(|kept| {
                            if arrival < *kept {
                                *kept = arrival;
                            }
                        })
                        .or_insert(arrival);
                    if key.1 == StatusKey::Processed {
                        let seen = max_processed.entry(side).or_insert(0);
                        if key.0 > *seen {
                            *seen = key.0;
                        }
                    }
                }
            }
            Event::Ended(side, error) => {
                eprintln!(
                    "t+{:>5.1}s  {side:?} stream ended early: {error}",
                    t0.elapsed().as_secs_f64()
                );
                ended.insert(
                    side,
                    format!(
                        "at +{:.1}s into the window: {error}",
                        t0.elapsed().as_secs_f64()
                    ),
                );
            }
        }
    }

    let observed = Instant::now().saturating_duration_since(t0);
    stop_tx.send_replace(true);
    let join_deadline = tokio::time::Instant::from_std(Instant::now()) + STOP_GRACE;
    while let Some(joined) = tokio::time::timeout_at(join_deadline, tasks.join_next())
        .await
        .ok()
        .flatten()
    {
        if let Err(panic) = joined {
            return Err(anyhow!("collector task panicked: {panic}"));
        }
    }
    tasks.abort_all();

    let collapse = |side: Side| EndpointSamples {
        label: meta[&side].0.clone(),
        endpoint: meta[&side].1.clone(),
        first: first
            .iter()
            .filter(|((sampled_side, _), _)| *sampled_side == side)
            .map(|((_, key), arrival)| (*key, *arrival))
            .collect(),
        total_updates: totals.get(&side).copied().unwrap_or(0),
    };
    Ok(BenchRun {
        a: collapse(Side::A),
        b: collapse(Side::B),
        a_live: live[&Side::A],
        b_live: live[&Side::B],
        a_ended: ended.get(&Side::A).cloned(),
        b_ended: ended.get(&Side::B).cloned(),
        requested: opts.duration,
        observed,
    })
}

/// Connect one endpoint, subscribe, and stream samples until stopped or the
/// stream dies. On error the caller reports it as an early end for the side.
async fn collect_stream(
    config: &EndpointConfig,
    stop: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Event>,
) -> anyhow::Result<()> {
    let mut stream = tokio::time::timeout(LIVE_TIMEOUT, async {
        let mut client = GeyserClient::connect(config.uri.clone())
            .await
            .with_context(|| format!("connect {}", config.display))?;
        let mut request = Request::new(stream_iter(vec![slots_request()]));
        if let Some(token) = &config.x_token {
            let value = MetadataValue::from_str(token)
                .map_err(|_| anyhow!("x-token for {} is not valid ASCII", config.display))?;
            request.metadata_mut().insert("x-token", value);
        }
        let response = client
            .subscribe(request)
            .await
            .with_context(|| format!("subscribe {}", config.display))?;
        anyhow::Ok(response.into_inner())
    })
    .await
    .map_err(|_| {
        anyhow!(
            "{} did not connect and subscribe within {} s",
            config.display,
            LIVE_TIMEOUT.as_secs()
        )
    })??;

    if tx.send(Event::Live(config.side)).await.is_err() {
        return Ok(());
    }

    let mut stream_ended: Option<String> = None;
    loop {
        tokio::select! {
            changed = stop.changed() => {
                match changed {
                    Ok(()) if *stop.borrow() => break,
                    Err(_) => break,
                    Ok(()) => {}
                }
            }
            message = stream.message() => {
                match message {
                    Ok(Some(update)) => {
                        if let Some(UpdateOneof::Slot(slot)) = update.update_oneof
                            && let Some(status) = StatusKey::from_wire(slot.status)
                        {
                            let arrival = Instant::now();
                            if tx
                                .send(Event::Sample(config.side, (slot.slot, status), arrival))
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    }
                    Ok(None) => {
                        stream_ended = Some("stream ended".to_owned());
                        break;
                    }
                    Err(error) => {
                        stream_ended = Some(format!("stream error: {error}"));
                        break;
                    }
                }
            }
        }
    }
    if let Some(error) = stream_ended {
        let _ = tx.send(Event::Ended(config.side, error)).await;
    }
    Ok(())
}
