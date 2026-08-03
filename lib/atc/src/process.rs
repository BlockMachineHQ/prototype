use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::{AtcConfig, AtcError, RunOutcome, ShutdownToken, config, metrics};
use anyhow::anyhow;
use bm_gossip::{GossipServiceState, GossipTable, PeerWaitOutcome};
use bm_shred::{ShredStage, ShredWindow, WindowConfig};
use bm_snapshot::ManifestSeed;
use bm_store::AccountsStore;
use crossbeam_channel::Receiver;
use rayon::ThreadPoolBuilder;

use solana_clock::Slot;
use solana_epoch_schedule::EpochSchedule;

#[path = "pro.rs"]
mod pro;
pub(crate) use pro::run;

const SELECTED_BLOCK_RETAINED_BYTES: usize = 256 * 1024 * 1024;
const VERIFIED_VOTE_BATCH_CAPACITY: usize = 4;
const FORWARD_TIP_MARGIN: Slot = 1024;

#[derive(Clone, Copy, Debug)]
struct ShredRamBudget {
    total: u64,
    window: u64,
    identity: u64,
}

impl ShredRamBudget {
    fn split_evenly(total: u64) -> Self {
        let window = total / 2;
        Self {
            total,
            window,
            identity: window,
        }
    }

    fn window_config(self, identity_disk_bytes: u64) -> WindowConfig {
        // WindowConfig currently has one RAM field and applies it independently
        // to both stores. An even split is therefore the only aggregate budget
        // main can enforce until the lib API exposes identity_ram_bytes.
        debug_assert_eq!(self.total, self.window + self.identity);
        WindowConfig {
            ram_slots: 0,
            ram_bytes: self.window,
            identity_disk_bytes,
        }
    }
}

fn forward_prefilter_max(tip: Slot, frontier: Slot) -> Slot {
    tip.saturating_add(FORWARD_TIP_MARGIN)
        .max(frontier.saturating_add(FORWARD_TIP_MARGIN))
}

/// How long the spool bootstrap waits for the gossip vote-tip proxy's first
/// estimate before failing loud. Gossip has been alive since discovery, so
/// the CRDS table already holds recent votes — the proxy's first poll
/// normally lands an estimate in seconds. No estimate inside this window
/// means gossip isn't seeing cluster votes; spooling blind is not an option.
const SPOOL_TIP_WAIT: Duration = Duration::from_secs(60);
/// Cadence of the spool window slider (prefilter root/max tracking the gossip
/// tip). Matches the retired RPC tip tracker's 1 s poll.
const SPOOL_WINDOW_SLIDE_INTERVAL: Duration = Duration::from_secs(1);
const BOOTSTRAP_POLL_INTERVAL: Duration = Duration::from_millis(100);

enum BootstrapEvent {
    Manifest(bm_snapshot::CapturedManifest),
    FetchFinished,
    Shutdown,
    SpoolFailed(anyhow::Error),
}

enum StartSpoolOutcome {
    Ready(Box<Spool>),
    Shutdown,
}

enum GossipWait {
    Ready(GossipTable),
    Shutdown,
}

fn wait_for_gossip_peers(
    gossip: GossipTable,
    target: usize,
    timeout: Duration,
    failures: &FailureSignal,
) -> GossipWait {
    match gossip.wait_for_peers(target, timeout) {
        PeerWaitOutcome::Ready { .. } | PeerWaitOutcome::TimedOut { .. } => {
            GossipWait::Ready(gossip)
        }
        PeerWaitOutcome::Shutdown { .. } => {
            let result = gossip.shutdown_and_join();
            if let Err(error) = result {
                failures.report(anyhow!("gossip shutdown failed: {error}"));
            }
            GossipWait::Shutdown
        }
        PeerWaitOutcome::ServiceTerminated { .. } => {
            let result = gossip.join();
            match result {
                Ok(bm_gossip::GossipServiceExit::Shutdown) => GossipWait::Shutdown,
                Err(error) => {
                    failures.report(anyhow!("gossip terminated during peer discovery: {error}"));
                    GossipWait::Shutdown
                }
            }
        }
    }
}

fn required_service_error(
    _service: impl Into<String>,
    _reason: &'static str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> AtcError {
    AtcError::Runtime(Box::new(source))
}

#[derive(Clone)]
struct FailureSignal {
    exit: Arc<AtomicBool>,
    first: Arc<Mutex<Option<anyhow::Error>>>,
}

impl FailureSignal {
    fn new(exit: Arc<AtomicBool>) -> Self {
        Self {
            exit,
            first: Arc::new(Mutex::new(None)),
        }
    }

    fn report(&self, failure: anyhow::Error) {
        let mut first = self.first.lock().unwrap();
        if first.is_none() {
            ::metrics::gauge!(bm_replay::metrics::BM_FATAL).set(1.0);
            *first = Some(failure);
        }
        self.exit.store(true, Ordering::Release);
    }

    fn has_failure(&self) -> bool {
        self.first.lock().unwrap().is_some()
    }

    fn take(&self) -> Option<anyhow::Error> {
        self.first.lock().unwrap().take()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StartupGateState {
    Pending,
    Committed,
    Cancelled,
}

#[derive(Clone)]
struct StartupGate(Arc<(Mutex<StartupGateState>, Condvar)>);

impl StartupGate {
    fn new() -> Self {
        Self(Arc::new((
            Mutex::new(StartupGateState::Pending),
            Condvar::new(),
        )))
    }

    fn wait(&self) -> bool {
        let (state, wake) = &*self.0;
        let mut state = state.lock().unwrap();
        while *state == StartupGateState::Pending {
            state = wake.wait(state).unwrap();
        }
        *state == StartupGateState::Committed
    }

    fn commit(&self) {
        self.set(StartupGateState::Committed);
    }

    fn cancel(&self) {
        self.set(StartupGateState::Cancelled);
    }

    fn set(&self, next: StartupGateState) {
        let (state, wake) = &*self.0;
        let mut state = state.lock().unwrap();
        if *state == StartupGateState::Pending {
            *state = next;
            wake.notify_all();
        }
    }
}

/// ATC-owned execution and supervision policy for the required metrics
/// service. The hosted thread reports its own failure before requesting process
/// shutdown, while this handle guarantees every startup rollback joins it.
struct MetricsHttpHost {
    handle: Option<JoinHandle<()>>,
    exit: Arc<AtomicBool>,
    failures: FailureSignal,
}

impl MetricsHttpHost {
    fn start(
        server: bm_metrics::MetricsServer,
        exit: Arc<AtomicBool>,
        failures: FailureSignal,
    ) -> std::io::Result<Self> {
        let service_exit = exit.clone();
        let service_failures = failures.clone();
        let handle = std::thread::Builder::new()
            .name("bmMetricsHttp".into())
            .spawn(move || {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    server.run(&service_exit)
                }));
                let failure = match outcome {
                    Ok(Ok(bm_metrics::MetricsServerExit::Shutdown))
                        if service_exit.load(Ordering::Acquire) =>
                    {
                        return;
                    }
                    Ok(Ok(bm_metrics::MetricsServerExit::Shutdown)) => {
                        anyhow!("metrics HTTP service returned before shutdown")
                    }
                    Ok(Err(error)) => anyhow!("metrics HTTP service failed: {error}"),
                    Err(panic) => {
                        anyhow!("metrics HTTP service panicked: {}", panic_message(panic))
                    }
                };
                tracing::error!(error = %failure, "required metrics HTTP service exited");
                service_failures.report(failure);
            })?;
        Ok(Self {
            handle: Some(handle),
            exit,
            failures,
        })
    }

    fn shutdown_and_join(&mut self) {
        request_shutdown(&self.exit);
        let Some(handle) = self.handle.take() else {
            return;
        };
        match handle.join() {
            Ok(()) => {}
            Err(panic) => {
                let panic = panic_message(panic);
                tracing::error!(%panic, "metrics HTTP host thread panicked outside supervision");
                self.failures
                    .report(anyhow!("metrics HTTP host panicked: {panic}"));
            }
        }
    }
}

impl Drop for MetricsHttpHost {
    fn drop(&mut self) {
        if self.handle.is_some() {
            self.shutdown_and_join();
        }
    }
}

struct BootstrapWorker<T> {
    handle: Option<JoinHandle<T>>,
    shutdown: Arc<AtomicBool>,
}

impl<T> BootstrapWorker<T> {
    fn new(handle: JoinHandle<T>, shutdown: Arc<AtomicBool>) -> Self {
        Self {
            handle: Some(handle),
            shutdown,
        }
    }

    fn is_finished(&self) -> bool {
        self.handle.as_ref().is_none_or(JoinHandle::is_finished)
    }

    fn join(mut self) -> std::thread::Result<T> {
        self.handle.take().expect("bootstrap worker is live").join()
    }

    fn cancel_and_join(mut self) -> std::thread::Result<T> {
        request_shutdown(&self.shutdown);
        self.handle.take().expect("bootstrap worker is live").join()
    }
}

impl<T> Drop for BootstrapWorker<T> {
    fn drop(&mut self) {
        request_shutdown(&self.shutdown);
        if let Some(handle) = self.handle.take()
            && let Err(panic) = handle.join()
        {
            tracing::error!(?panic, "bootstrap worker panicked during rollback");
        }
    }
}

fn wait_bootstrap_event<T>(
    manifest_rx: Option<&Receiver<bm_snapshot::CapturedManifest>>,
    fetcher: &BootstrapWorker<T>,
    exit: &AtomicBool,
    mut supervise_spool: impl FnMut() -> Option<anyhow::Error>,
) -> BootstrapEvent {
    loop {
        if let Some(failure) = supervise_spool() {
            return BootstrapEvent::SpoolFailed(failure);
        }
        if exit.load(Ordering::Acquire) {
            return BootstrapEvent::Shutdown;
        }
        if let Some(manifest_rx) = manifest_rx {
            match manifest_rx.try_recv() {
                Ok(manifest) => return BootstrapEvent::Manifest(manifest),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                // The fetch result owns the root cause. Wait until its typed
                // handle is joinable rather than replacing it with disconnect.
                Err(crossbeam_channel::TryRecvError::Disconnected) => {}
            }
        }
        if fetcher.is_finished() {
            return BootstrapEvent::FetchFinished;
        }
        std::thread::sleep(BOOTSTRAP_POLL_INTERVAL);
    }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => match panic.downcast::<&'static str>() {
            Ok(message) => (*message).to_string(),
            Err(_) => "non-string panic payload".to_string(),
        },
    }
}

// Replaying vote transactions makes `solana_vote_program::vote_state` log a
// multi-KB WARN per dropped lockout — expected noise for a no-consensus replay,
// but it dwarfs everything else (observed ~290 GB of log in ~2.5 h at
// RUST_LOG=info). Force that one target to `error` unless the operator has
// explicitly set a directive for it in RUST_LOG.
fn request_shutdown(shutdown: &AtomicBool) {
    shutdown.store(true, Ordering::Release);
}

enum HostedShredThread {
    Owned(JoinHandle<Result<bm_shred::ShredServiceExit, bm_shred::ShredServiceError>>),
}

struct HostedShredService {
    identity: bm_shred::ShredService,
    thread: HostedShredThread,
}

/// ATC-owned execution policy for one shred aggregate. Library
/// initialization binds sockets and builds complete service values; this host
/// chooses thread names, preserves typed identity/results, supervises every
/// handle, and cancels/joins all previously started work on startup rollback.
struct HostedShredStage {
    stage: ShredStage,
    services: Vec<HostedShredService>,
    completed: Vec<(bm_shred::ShredService, bm_shred::ShredServiceResult)>,
    exit: Arc<AtomicBool>,
}

impl HostedShredStage {
    fn start(
        cluster_info: &GossipTable,
        ingress: bm_shred::TvuIngress,
        recv_buffer_size: Option<usize>,
        window: ShredWindow,
        exit: Arc<AtomicBool>,
        _failures: FailureSignal,
    ) -> std::io::Result<(Self, Receiver<()>)> {
        let (stage, services, readiness) =
            ShredStage::init(cluster_info, ingress, recv_buffer_size, window)?;
        let bm_shred::ShredServices {
            external_receivers,
            prefilter,
            sigverify,
            decode,
        } = services;
        let mut hosted = Self {
            stage,
            services: Vec::new(),
            completed: Vec::new(),
            exit: exit.clone(),
        };

        let prefilter_exit = exit.clone();
        hosted.host_owned(
            bm_shred::ShredService::Prefilter,
            "solBlockMShredPre",
            move || prefilter.run(&prefilter_exit),
        )?;
        let sigverify_pool = ThreadPoolBuilder::new()
            .num_threads(bm_shred::sigverify::SIGVERIFY_POOL_THREADS)
            .thread_name(|index| format!("solBlockMShredSv{index:02}"))
            .build()
            .map_err(|error| {
                std::io::Error::other(format!("build shred sigverify pool: {error}"))
            })?;
        let sigverify_exit = exit.clone();
        hosted.host_owned(
            bm_shred::ShredService::Sigverify,
            "solBlockMShredSv",
            move || sigverify.run(sigverify_pool, &sigverify_exit),
        )?;
        let decode_exit = exit.clone();
        hosted.host_owned(
            bm_shred::ShredService::Decode,
            "solBlockMShredDec",
            move || decode.run(&decode_exit),
        )?;

        // Agave does not expose a caller-runnable receiver loop. Start each
        // explicitly classified External service only after all bm-owned hosts
        // exist, retaining its handle before starting the next receiver.
        for receiver in external_receivers.into_receivers() {
            let index = receiver.index();
            let receiver_exit = exit.clone();
            let (handle_tx, handle_rx) = crossbeam_channel::bounded(1);
            let monitor = std::thread::Builder::new()
                .name(format!("bmShredRcvJoin{index:02}"))
                .spawn(move || {
                    let thread: JoinHandle<()> = handle_rx
                        .recv()
                        .expect("receiver handle producer lives until handoff");
                    match thread.join() {
                        Ok(()) if receiver_exit.load(Ordering::Acquire) => {
                            Ok(bm_shred::ShredServiceExit::Shutdown)
                        }
                        Ok(()) => Ok(bm_shred::ShredServiceExit::Shutdown),
                        Err(panic) => {
                            let message = panic_message(panic);
                            Err(bm_shred::ShredServiceError::ExternalReceiverPanic(message))
                        }
                    }
                })?;
            let handle = receiver.start(format!("solBlockMShredRcv{index:02}"), exit.clone());
            handle_tx
                .send(handle.thread)
                .expect("fresh receiver monitor must accept its handle");
            hosted.services.push(HostedShredService {
                identity: bm_shred::ShredService::Receiver(index),
                thread: HostedShredThread::Owned(monitor),
            });
        }

        Ok((hosted, readiness))
    }

    fn host_owned(
        &mut self,
        identity: bm_shred::ShredService,
        name: &str,
        run: impl FnOnce() -> Result<bm_shred::ShredServiceExit, bm_shred::ShredServiceError>
        + Send
        + 'static,
    ) -> std::io::Result<()> {
        let thread = std::thread::Builder::new().name(name.into()).spawn(run)?;
        self.services.push(HostedShredService {
            identity,
            thread: HostedShredThread::Owned(thread),
        });
        Ok(())
    }

    fn stage(&self) -> &ShredStage {
        &self.stage
    }

    fn join_finished(&mut self) -> Option<(bm_shred::ShredService, bm_shred::ShredServiceResult)> {
        let mut index = 0;
        while index < self.services.len() {
            if self.services[index].is_finished() {
                self.completed.push(self.services.remove(index).join());
            } else {
                index += 1;
            }
        }
        (!self.completed.is_empty()).then(|| self.completed.remove(0))
    }

    fn join_all(mut self) -> Vec<(bm_shred::ShredService, bm_shred::ShredServiceResult)> {
        self.completed
            .extend(self.services.drain(..).map(HostedShredService::join));
        std::mem::take(&mut self.completed)
    }
}

impl Drop for HostedShredStage {
    fn drop(&mut self) {
        if self.services.is_empty() && self.completed.is_empty() {
            return;
        }
        request_shutdown(&self.exit);
        for (identity, result) in self.completed.drain(..) {
            if !matches!(result, Ok(Ok(bm_shred::ShredServiceExit::Shutdown))) {
                tracing::error!(?identity, ?result, "shred service failed during rollback");
            }
        }
        for service in self.services.drain(..) {
            let (identity, result) = service.join();
            if !matches!(result, Ok(Ok(bm_shred::ShredServiceExit::Shutdown))) {
                tracing::error!(?identity, ?result, "shred service failed during rollback");
            }
        }
    }
}

impl HostedShredService {
    fn is_finished(&self) -> bool {
        match &self.thread {
            HostedShredThread::Owned(thread) => thread.is_finished(),
        }
    }

    fn join(self) -> (bm_shred::ShredService, bm_shred::ShredServiceResult) {
        let result = match self.thread {
            HostedShredThread::Owned(thread) => thread.join(),
        };
        (self.identity, result)
    }
}

/// Live TVU spool started during the snapshot download (network-fetch path
/// only). Carries the gossip table (kept alive so the bound TVU socket stays
/// advertised), the running shred stage + warm disk window, the decode receiver
/// for the replay hand-off, the gossip vote-tip proxy (spawned here, ADOPTED by
/// phase 5 — it runs on the global exit flag), and the spool-phase-only window
/// slider (prefilter tracks the gossip tip). The slider transfers privately into
/// steady-state startup and remains live through replay-controller open.
struct Spool {
    gossip_table: Option<GossipTable>,
    stage: Option<HostedShredStage>,
    window: Option<ShredWindow>,
    readiness_rx: Option<Receiver<()>>,
    window_slider: Option<JoinHandle<()>>,
    window_slider_stop: Arc<AtomicBool>,
    /// The gossip vote-tip proxy + its live tip estimate. Handed to phase 5 at
    /// hand-off (same thread keeps publishing into the same atomic), so the
    /// selection's forward window opens wide immediately — no re-warm, no discard.
    tip_proxy: Option<JoinHandle<bm_shred::tip::TipResult>>,
    tip_slot: Arc<AtomicU64>,
    epoch_stake_catalog: bm_epoch::EpochStakeCatalog,
    snapshot_slot: Slot,
    exit: Arc<AtomicBool>,
    failures: FailureSignal,
}

/// Private phase-boundary transfer. The spool retains rollback ownership until
/// this value is constructed; steady-state startup then adopts every
/// process-lifetime service, active port, and the still-running slider together.
struct SpoolHandoff {
    gossip_table: GossipTable,
    stage: HostedShredStage,
    window: ShredWindow,
    readiness_rx: Receiver<()>,
    tip_proxy: JoinHandle<bm_shred::tip::TipResult>,
    tip_slot: Arc<AtomicU64>,
    snapshot_slot: Slot,
    window_slider: JoinHandle<()>,
    window_slider_stop: Arc<AtomicBool>,
}

impl Spool {
    fn supervise(&mut self) -> Option<anyhow::Error> {
        if self
            .gossip_table
            .as_ref()
            .is_some_and(|gossip| gossip.service_state() == GossipServiceState::Terminated)
        {
            let result = self
                .gossip_table
                .take()
                .expect("terminated gossip service has a handle")
                .join();
            return match result {
                Ok(bm_gossip::GossipServiceExit::Shutdown) if self.exit.load(Ordering::Acquire) => {
                    None
                }
                Ok(bm_gossip::GossipServiceExit::Shutdown) => {
                    Some(anyhow!("gossip returned before shutdown"))
                }
                Err(error) => Some(anyhow!("gossip failed: {error}")),
            };
        }
        if let Some(result) = self
            .stage
            .as_mut()
            .and_then(HostedShredStage::join_finished)
        {
            let failure = shred_failure(result, self.exit.load(Ordering::Acquire));
            return failure;
        }
        if self.tip_proxy.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .tip_proxy
                .take()
                .expect("finished spool tip proxy has a handle")
                .join();
            let failure = tip_failure(result, self.exit.load(Ordering::Acquire));
            return failure;
        }
        None
    }

    fn shutdown(mut self) -> Option<anyhow::Error> {
        request_shutdown(&self.exit);
        let mut failure = self.join_services();
        if let Some(gossip_table) = self.gossip_table.take()
            && let Err(error) = gossip_table.shutdown_and_join()
        {
            if failure.is_none() {
                failure = Some(anyhow!("gossip shutdown failed: {error}"));
            } else {
                tracing::error!(%error, "gossip service also failed during spool shutdown");
            }
        }
        failure
    }

    fn join_services(&mut self) -> Option<anyhow::Error> {
        let mut failure = None;
        if let Some(slider) = self.window_slider.take()
            && let Err(panic) = retire_spool_slider(&self.window_slider_stop, slider)
        {
            failure = Some(anyhow!(
                "spool window slider panicked: {}",
                panic_message(panic)
            ));
        }
        if let Some(stage) = self.stage.take() {
            for result in stage.join_all() {
                failure = failure.or_else(|| shred_failure(result, true));
            }
        }
        if let Some(tip) = self.tip_proxy.take() {
            let tip_failure = tip_failure(tip.join(), true);
            if failure.is_none() {
                failure = tip_failure;
            }
        }
        failure
    }

    fn handoff(mut self) -> SpoolHandoff {
        SpoolHandoff {
            gossip_table: self.gossip_table.take().expect("spool owns gossip"),
            stage: self.stage.take().expect("spool owns shred stage"),
            window: self.window.take().expect("spool owns shred window"),
            readiness_rx: self.readiness_rx.take().expect("spool owns readiness port"),
            tip_proxy: self.tip_proxy.take().expect("spool owns tip proxy"),
            tip_slot: self.tip_slot.clone(),
            snapshot_slot: self.snapshot_slot,
            window_slider: self.window_slider.take().expect("spool owns window slider"),
            window_slider_stop: self.window_slider_stop.clone(),
        }
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        let has_live_services =
            self.stage.is_some() || self.tip_proxy.is_some() || self.window_slider.is_some();
        if !has_live_services {
            return;
        }

        self.exit.store(true, Ordering::Release);
        if let Some(error) = self.join_services() {
            tracing::error!(%error, "spool service failed during rollback");
            self.failures.report(error);
        }
        if let Some(gossip_table) = self.gossip_table.take()
            && let Err(error) = gossip_table.shutdown_and_join()
        {
            tracing::error!(%error, "gossip service failed during spool rollback");
            self.failures
                .report(anyhow!("bootstrap gossip shutdown failed: {error}"));
        }
    }
}

fn shred_failure(
    (service, result): (bm_shred::ShredService, bm_shred::ShredServiceResult),
    shutdown_requested: bool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(bm_shred::ShredServiceExit::Shutdown)) if shutdown_requested => None,
        Ok(Ok(bm_shred::ShredServiceExit::Shutdown)) => {
            Some(anyhow!("shred {service:?} returned before shutdown"))
        }
        Ok(Err(error)) => Some(anyhow!("shred {service:?} failed: {error}")),
        Err(panic) => Some(anyhow!(
            "shred {service:?} panicked: {}",
            panic_message(panic)
        )),
    }
}

fn tip_failure(
    result: std::thread::Result<bm_shred::tip::TipResult>,
    shutdown_requested: bool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(bm_shred::tip::TipExit::Shutdown)) if shutdown_requested => None,
        Ok(Ok(bm_shred::tip::TipExit::Shutdown)) => {
            Some(anyhow!("tip proxy returned before shutdown"))
        }
        Ok(Err(never)) => match never {},
        Err(panic) => Some(anyhow!("tip proxy panicked: {}", panic_message(panic))),
    }
}

fn host_tip_proxy(
    service: bm_shred::tip::TipProxy,
    exit: Arc<AtomicBool>,
    _failures: FailureSignal,
) -> std::io::Result<JoinHandle<bm_shred::tip::TipResult>> {
    std::thread::Builder::new()
        .name("bmTipGossip".into())
        .spawn(move || service.run(&exit))
}

fn retire_spool_slider(stop: &AtomicBool, slider: JoinHandle<()>) -> std::thread::Result<()> {
    stop.store(true, Ordering::Release);
    slider.join()
}

fn run_spool_slider(
    stop: &AtomicBool,
    tip_slot: &AtomicU64,
    interval: Duration,
    mut apply: impl FnMut(Slot),
) {
    while !stop.load(Ordering::Acquire) {
        std::thread::sleep(interval);
        let tip = tip_slot.load(Ordering::Relaxed);
        apply(tip);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FirstTipPoll {
    Ready(Slot),
    Shutdown,
    Waiting,
    TimedOut,
}

fn first_tip_poll(tip: Slot, shutdown: bool, elapsed: Duration) -> FirstTipPoll {
    if tip != 0 {
        FirstTipPoll::Ready(tip)
    } else if shutdown {
        FirstTipPoll::Shutdown
    } else if elapsed > SPOOL_TIP_WAIT {
        FirstTipPoll::TimedOut
    } else {
        FirstTipPoll::Waiting
    }
}

/// Bind TVU + bootstrap the spool entirely from the mid-stream manifest: the
/// frozen epoch stakes supply the shred-sigverify leader schedule (every epoch
/// the manifest carries from the snapshot's onward — N and the one-ahead N+1 —
/// installed whole for bootstrap; phase 5 later extends the same schedule with
/// generated epochs) AND the gossip vote-tip proxy's stake weights. No RPC. The
/// window opens at the snapshot slot `S` so
/// nothing below it is ignored; the far-ahead spool lead spills to disk as
/// Zone C prefetch overflow (RAM budget in `window_config`), while the
/// prefilter is anchored at the live gossip tip (not `S`) so live turbine
/// actually passes. `gossip_table` is moved in and kept alive for the duration
/// of the run.
#[allow(clippy::too_many_arguments)]
fn start_spool(
    gossip_table: GossipTable,
    snapshot_slot: Slot,
    shreds_dir: &std::path::Path,
    window_config: WindowConfig,
    tvu_ingress: bm_shred::TvuIngress,
    tvu_recv_buffer_bytes: Option<usize>,
    manifest_seed: &ManifestSeed,
    leader_window_behind: u64,
    leader_window_ahead: u64,
    exit: Arc<AtomicBool>,
    failures: FailureSignal,
) -> Result<StartSpoolOutcome, Box<dyn std::error::Error + Send + Sync>> {
    // The manifest's epoch schedule, needed before the store exists. All five
    // fields are carried verbatim in the seed; phase 2 later reloads the same
    // values from the store's EpochSchedule sysvar account (same bank).
    let es = &manifest_seed.epoch_schedule;
    let epoch_schedule = EpochSchedule {
        slots_per_epoch: es.slots_per_epoch,
        leader_schedule_slot_offset: es.leader_schedule_slot_offset,
        warmup: es.warmup,
        first_normal_epoch: es.first_normal_epoch,
        first_normal_slot: es.first_normal_slot,
    };
    let snapshot_epoch = epoch_schedule.get_epoch(snapshot_slot);
    let epoch_stake_catalog = crate::replay::manifest_epoch_catalog(
        &manifest_seed.epoch_vote_stakes,
        &manifest_seed.epoch_authorized_voters,
        &epoch_schedule,
    )?;

    // Sigverify leader schedule from the frozen epoch stakes — the exact
    // distribution the cluster used, so shreds verify (see leaders.rs). Build
    // WHOLE epochs for the snapshot's epoch + every later one the manifest
    // froze (N+1): ~25 MB/epoch buys zero leader-refresh machinery, and the
    // prefilter band (not this map) bounds what actually gets verified.
    // Earlier epochs are skipped — the window never looks below `S`.
    let mut epochs: Vec<u64> = manifest_seed
        .epoch_vote_stakes
        .keys()
        .copied()
        .filter(|&e| e >= snapshot_epoch)
        .collect();
    epochs.sort_unstable();
    if !epochs.contains(&snapshot_epoch) {
        let mut have: Vec<u64> = manifest_seed.epoch_vote_stakes.keys().copied().collect();
        have.sort_unstable();
        return Err(format!(
            "snapshot manifest has no frozen epoch-stakes for the snapshot epoch \
             {snapshot_epoch} (has {have:?}) — cannot build a cluster-matching \
             spool leader schedule",
        )
        .into());
    }
    let mut merged: bm_shred::SlotPubkeys = bm_shred::SlotPubkeys::default();
    for &epoch in &epochs {
        let vote_stakes = &manifest_seed.epoch_vote_stakes[&epoch];
        let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, _stats) =
            bm_epoch::leaders::build_from_epoch_stakes(epoch, slots_per_epoch, vote_stakes)?;
        let start = epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        merged.extend(bm_epoch::leaders::slot_pubkeys_for_range(
            &schedule,
            &epoch_schedule,
            epoch,
            start,
            end,
        ));
    }

    let window = ShredWindow::open(shreds_dir, window_config, snapshot_slot)?;
    let (stage, readiness_rx) = HostedShredStage::start(
        &gossip_table,
        tvu_ingress,
        tvu_recv_buffer_bytes,
        window.clone(),
        exit.clone(),
        failures.clone(),
    )
    .map_err(|error| required_service_error("bootstrap shred stage", "shred_init", error))?;

    // Gossip vote-tip proxy — the only tip source (no RPC). Weighted by the
    // snapshot epoch's frozen stakes, exactly what phase 5 would seed it with
    // (`driver.epoch_stake_weights()` reads the same manifest stakes). Spawned
    // on the global exit flag: phase 5 adopts it at hand-off.
    let tip_slot = Arc::new(AtomicU64::new(0));
    let window_slider_stop = Arc::new(AtomicBool::new(false));
    let mut spool = Spool {
        gossip_table: Some(gossip_table),
        stage: Some(stage),
        window: Some(window),
        readiness_rx: Some(readiness_rx),
        window_slider: None,
        window_slider_stop: window_slider_stop.clone(),
        tip_proxy: None,
        tip_slot: tip_slot.clone(),
        epoch_stake_catalog,
        snapshot_slot,
        exit: exit.clone(),
        failures: failures.clone(),
    };
    let spool_gossip = spool
        .gossip_table
        .as_ref()
        .expect("spool owns gossip table");
    let tip_proxy = bm_shred::tip::TipProxy::new(
        Arc::clone(&**spool_gossip),
        spool.epoch_stake_catalog.clone(),
        tip_slot.clone(),
    )
    .map_err(|error| required_service_error("bootstrap tip proxy", "tip_proxy_init", error))?;
    spool.tip_proxy = Some(
        host_tip_proxy(tip_proxy, exit.clone(), failures.clone()).map_err(|error| {
            required_service_error("bootstrap tip proxy host", "tip_proxy_spawn", error)
        })?,
    );

    // Anchor the prefilter at the live tip. CRDS has been accumulating votes
    // since gossip connect, so the proxy's first poll normally lands an
    // estimate in seconds; no estimate within SPOOL_TIP_WAIT is a hard error
    // (spooling blind would drop everything anyway).
    let wait_start = std::time::Instant::now();
    let tip = loop {
        if let Some(failure) = spool.supervise() {
            return Err(failure.into());
        }
        match first_tip_poll(
            tip_slot.load(Ordering::Relaxed),
            exit.load(Ordering::Acquire),
            wait_start.elapsed(),
        ) {
            FirstTipPoll::Ready(tip) => break tip,
            FirstTipPoll::Shutdown => return Ok(StartSpoolOutcome::Shutdown),
            FirstTipPoll::TimedOut => {
                return Err(format!(
                    "no gossip vote-tip estimate within {SPOOL_TIP_WAIT:?} — \
                 cannot anchor the spool prefilter",
                )
                .into());
            }
            FirstTipPoll::Waiting => {}
        }
        std::thread::sleep(Duration::from_millis(100));
    };

    let root = tip.saturating_sub(leader_window_behind);
    let max_slot = tip.saturating_add(leader_window_ahead);
    // The spool captures live turbine only — the prefilter tracks the live tip
    // band [root, max_slot]. (The deep [S, tip] gap is not backfilled during
    // the download; replay drains it from below post-hand-off — see
    // docs/design/continuous-spool-to-tip.md.)
    let map_len = merged.len();
    let stage = spool.stage.as_ref().expect("spool owns stage").stage();
    stage.slot_pubkeys.replace(merged);
    stage.filter.set_root(root);
    stage.filter.set_max_slot(max_slot);
    tracing::info!(
        tip,
        root,
        max_slot,
        snapshot_slot,
        snapshot_epoch,
        epochs = ?epochs,
        slot_pubkeys = map_len,
        advertised = %stage.advertised,
        ram_slots = window_config.ram_slots,
        ram_bytes = window_config.ram_bytes,
        "spool: TVU bound + advertised, manifest leader map installed, \
         prefilter anchored at gossip tip",
    );

    // The slider remains live after download and handoff while replay opens and
    // every steady-state service is initialized. Startup commit retires it only
    // when gated selection is ready to take over the same filter.
    let window_slider = {
        let filter = spool
            .stage
            .as_ref()
            .expect("spool owns stage")
            .stage()
            .filter
            .clone();
        let tip_slot = tip_slot.clone();
        let stop = window_slider_stop.clone();
        std::thread::Builder::new()
            .name("bmSpoolWindow".into())
            .spawn(move || {
                run_spool_slider(&stop, &tip_slot, SPOOL_WINDOW_SLIDE_INTERVAL, |tip| {
                    filter.set_root(tip.saturating_sub(leader_window_behind));
                    filter.set_max_slot(tip.saturating_add(leader_window_ahead));
                });
            })
            .map_err(|error| {
                required_service_error("spool window slider host", "spool_slider_spawn", error)
            })?
    };
    spool.window_slider = Some(window_slider);
    Ok(StartSpoolOutcome::Ready(Box::new(spool)))
}

/// ATC-owned transactional host for steady state. Field handles are installed
/// immediately after each successful spawn. Rollback and normal shutdown share
/// the same dependency order. ATC owns replay and publisher drain as one
/// required service; this controller retains thread placement and supervision.
struct SteadyStateController {
    exit: Arc<AtomicBool>,
    failures: FailureSignal,
    startup_gate: StartupGate,
    stage: Option<HostedShredStage>,
    spool_slider: Option<(Arc<AtomicBool>, JoinHandle<()>)>,
    repair: Option<JoinHandle<Result<bm_shred::repair::RepairExit, bm_shred::repair::RepairError>>>,
    tip: Option<JoinHandle<bm_shred::tip::TipResult>>,
    replay:
        Option<JoinHandle<Result<crate::replay::ReplayExit, crate::replay::ReplayControllerError>>>,
    replay_shutdown: Option<crate::replay::ReplayShutdown>,
    selection: Option<
        JoinHandle<
            Result<bm_shred::selection::SelectionExit, Box<bm_shred::selection::SelectionError>>,
        >,
    >,
    vote_listener: Option<JoinHandle<bm_shred::vote_listener::VoteListenerResult>>,
    clean_halt: bool,
    finished: bool,
}

impl SteadyStateController {
    fn new(
        exit: Arc<AtomicBool>,
        failures: FailureSignal,
        stage: HostedShredStage,
        spool_slider: Option<(Arc<AtomicBool>, JoinHandle<()>)>,
    ) -> Self {
        Self {
            exit,
            failures,
            startup_gate: StartupGate::new(),
            stage: Some(stage),
            spool_slider,
            repair: None,
            tip: None,
            replay: None,
            replay_shutdown: None,
            selection: None,
            vote_listener: None,
            clean_halt: false,
            finished: false,
        }
    }

    fn stage(&self) -> &ShredStage {
        self.stage
            .as_ref()
            .expect("Phase 5 shred stage is live")
            .stage()
    }

    fn startup_gate(&self) -> StartupGate {
        self.startup_gate.clone()
    }

    fn commit_startup(&mut self, frontier: Slot, tip: Slot) -> anyhow::Result<()> {
        self.retire_spool_slider()?;
        self.stage().filter.set_root(frontier);
        self.stage()
            .filter
            .set_max_slot(forward_prefilter_max(tip, frontier));
        self.startup_gate.commit();
        Ok(())
    }

    fn retire_spool_slider(&mut self) -> anyhow::Result<()> {
        let Some((stop, slider)) = self.spool_slider.take() else {
            return Ok(());
        };
        retire_spool_slider(&stop, slider)
            .map_err(|panic| anyhow!("spool window slider panicked: {}", panic_message(panic)))
    }

    fn attach_replay(
        &mut self,
        replay: JoinHandle<Result<crate::replay::ReplayExit, crate::replay::ReplayControllerError>>,
    ) {
        assert!(
            self.replay.replace(replay).is_none(),
            "ATC replay service attached twice"
        );
    }

    fn attach_replay_shutdown(&mut self, shutdown: crate::replay::ReplayShutdown) {
        assert!(
            self.replay_shutdown.replace(shutdown).is_none(),
            "ATC replay shutdown attached twice"
        );
    }

    fn attach_selection(
        &mut self,
        selection: JoinHandle<
            Result<bm_shred::selection::SelectionExit, Box<bm_shred::selection::SelectionError>>,
        >,
    ) {
        assert!(
            self.selection.replace(selection).is_none(),
            "selection attached twice"
        );
    }

    fn attach_vote_listener(
        &mut self,
        vote_listener: JoinHandle<bm_shred::vote_listener::VoteListenerResult>,
    ) {
        assert!(
            self.vote_listener.replace(vote_listener).is_none(),
            "vote listener attached twice"
        );
    }

    fn attach_repair(
        &mut self,
        repair: JoinHandle<Result<bm_shred::repair::RepairExit, bm_shred::repair::RepairError>>,
    ) {
        assert!(
            self.repair.replace(repair).is_none(),
            "repair attached twice"
        );
    }

    fn attach_tip(&mut self, tip: JoinHandle<bm_shred::tip::TipResult>) {
        assert!(self.tip.replace(tip).is_none(), "tip attached twice");
    }

    fn supervise_required(&mut self) -> bool {
        if let Some(result) = self
            .stage
            .as_mut()
            .expect("Phase 5 shred stage is live")
            .join_finished()
        {
            return self.record_failure(classify_shred_exit(result, &self.exit));
        }
        if self.repair.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .repair
                .take()
                .expect("finished repair has a handle")
                .join();
            return self.record_failure(classify_repair_exit(result, &self.exit));
        }
        if self.tip.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .tip
                .take()
                .expect("finished tip proxy has a handle")
                .join();
            return self.record_failure(classify_tip_exit(result, &self.exit));
        }
        if self.replay.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .replay
                .take()
                .expect("finished ATC replay service has a handle")
                .join();
            self.clean_halt = matches!(&result, Ok(Ok(crate::replay::ReplayExit::CleanHalt)));
            return self.record_failure(classify_replay_exit(result, &self.exit));
        }
        if self.selection.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .selection
                .take()
                .expect("finished selection has a handle")
                .join();
            return self.record_failure(classify_selection_exit(result, &self.exit));
        }
        if self
            .vote_listener
            .as_ref()
            .is_some_and(JoinHandle::is_finished)
        {
            let result = self
                .vote_listener
                .take()
                .expect("finished vote listener has a handle")
                .join();
            return self.record_failure(classify_vote_listener_exit(result, &self.exit));
        }
        false
    }

    fn join_producers(&mut self) -> bool {
        let mut failed = false;
        if let Some(repair) = self.repair.take() {
            failed |= self.record_failure(classify_repair_exit(repair.join(), &self.exit));
        }
        if let Some(tip) = self.tip.take() {
            failed |= self.record_failure(classify_tip_exit(tip.join(), &self.exit));
        }
        if let Some(selection) = self.selection.take() {
            failed |= self.record_failure(classify_selection_exit(selection.join(), &self.exit));
        }
        if let Some(vote_listener) = self.vote_listener.take() {
            failed |= self.record_failure(classify_vote_listener_exit(
                vote_listener.join(),
                &self.exit,
            ));
        }
        failed
    }

    fn join_replay(&mut self) -> bool {
        if let Some(shutdown) = self.replay_shutdown.take() {
            shutdown.producers_stopped();
        }
        let Some(replay) = self.replay.take() else {
            return false;
        };
        let result = replay.join();
        self.clean_halt |= matches!(&result, Ok(Ok(crate::replay::ReplayExit::CleanHalt)));
        self.record_failure(classify_replay_exit(result, &self.exit))
    }

    fn join_stage(&mut self) -> bool {
        let mut failed = false;
        if let Some(stage) = self.stage.take() {
            for result in stage.join_all() {
                failed |= self.record_failure(classify_shred_exit(result, &self.exit));
            }
        }
        failed
    }

    fn finish(&mut self) {
        self.finished = true;
    }

    fn record_failure(&self, failure: Option<anyhow::Error>) -> bool {
        let Some(failure) = failure else {
            return false;
        };
        self.failures.report(failure);
        true
    }

    fn rollback(&mut self) {
        self.exit.store(true, Ordering::Release);
        self.startup_gate.cancel();
        if let Err(error) = self.retire_spool_slider() {
            self.failures.report(error);
        }
        self.join_producers();
        self.join_stage();
        self.join_replay();
        self.finished = true;
    }
}

fn classify_gossip_exit(
    result: bm_gossip::GossipServiceResult,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    match result {
        Ok(bm_gossip::GossipServiceExit::Shutdown) if exit.load(Ordering::Acquire) => None,
        Ok(bm_gossip::GossipServiceExit::Shutdown) => {
            Some(anyhow!("gossip returned before shutdown"))
        }
        Err(error) => Some(anyhow!("gossip failed: {error}")),
    }
}

fn classify_replay_exit(
    result: std::thread::Result<
        Result<crate::replay::ReplayExit, crate::replay::ReplayControllerError>,
    >,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(crate::replay::ReplayExit::CleanHalt)) => None,
        Ok(Ok(crate::replay::ReplayExit::Shutdown)) if exit.load(Ordering::Acquire) => None,
        Ok(Ok(crate::replay::ReplayExit::Shutdown)) => {
            Some(anyhow!("replay returned before shutdown"))
        }
        Ok(Err(error)) => Some(anyhow!("replay failed: {error}")),
        Err(panic) => Some(anyhow!("replay panicked: {}", panic_message(panic))),
    }
}

fn classify_selection_exit(
    result: std::thread::Result<
        Result<bm_shred::selection::SelectionExit, Box<bm_shred::selection::SelectionError>>,
    >,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)) if exit.load(Ordering::Acquire) => {
            None
        }
        Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)) => {
            Some(anyhow!("selection returned before shutdown"))
        }
        Ok(Err(error)) => Some(anyhow!("selection failed: {error}")),
        Err(panic) => Some(anyhow!("selection panicked: {}", panic_message(panic))),
    }
}

fn classify_vote_listener_exit(
    result: std::thread::Result<bm_shred::vote_listener::VoteListenerResult>,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(bm_shred::vote_listener::VoteListenerExit::Shutdown))
            if exit.load(Ordering::Acquire) =>
        {
            None
        }
        Ok(Ok(bm_shred::vote_listener::VoteListenerExit::Shutdown)) => {
            Some(anyhow!("verified-vote producer returned before shutdown"))
        }
        Ok(Err(error)) => Some(anyhow!("verified-vote producer failed: {error}")),
        Err(panic) => Some(anyhow!(
            "verified-vote producer panicked: {}",
            panic_message(panic)
        )),
    }
}

fn classify_shred_exit(
    (service, result): (bm_shred::ShredService, bm_shred::ShredServiceResult),
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    shred_failure((service, result), exit.load(Ordering::Acquire))
}

fn classify_repair_exit(
    result: std::thread::Result<
        Result<bm_shred::repair::RepairExit, bm_shred::repair::RepairError>,
    >,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    match result {
        Ok(Ok(bm_shred::repair::RepairExit::Shutdown)) if exit.load(Ordering::Acquire) => None,
        Ok(Ok(bm_shred::repair::RepairExit::Shutdown)) => {
            Some(anyhow!("repair returned before shutdown"))
        }
        Ok(Err(error)) => Some(anyhow!("repair failed: {error}")),
        Err(panic) => Some(anyhow!("repair panicked: {}", panic_message(panic))),
    }
}

fn classify_tip_exit(
    result: std::thread::Result<bm_shred::tip::TipResult>,
    exit: &AtomicBool,
) -> Option<anyhow::Error> {
    tip_failure(result, exit.load(Ordering::Acquire))
}

impl Drop for SteadyStateController {
    fn drop(&mut self) {
        if !self.finished {
            self.rollback();
        }
    }
}

#[cfg(test)]
mod service_supervision_tests {
    use super::*;

    #[test]
    fn premature_selection_return_is_fatal() {
        let exit = AtomicBool::new(false);
        assert!(
            classify_selection_exit(Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)), &exit,)
                .is_some()
        );
    }

    #[test]
    fn typed_selection_link_error_is_fatal() {
        let exit = AtomicBool::new(false);
        assert!(
            classify_selection_exit(
                Ok(Err(Box::new(
                    bm_shred::selection::SelectionError::ReadinessDisconnected,
                ))),
                &exit,
            )
            .is_some()
        );
    }

    #[test]
    fn repair_early_return_and_panic_are_fatal() {
        for result in [
            std::thread::spawn(|| Ok(bm_shred::repair::RepairExit::Shutdown)).join(),
            std::thread::spawn(
                || -> Result<bm_shred::repair::RepairExit, bm_shred::repair::RepairError> {
                    panic!("repair test panic")
                },
            )
            .join(),
        ] {
            let exit = AtomicBool::new(false);
            assert!(classify_repair_exit(result, &exit).is_some());
        }
    }

    #[test]
    fn shred_stage_early_return_and_panic_are_fatal() {
        let early = std::thread::spawn(|| Ok(bm_shred::ShredServiceExit::Shutdown)).join();
        let panic = std::thread::spawn(
            || -> Result<bm_shred::ShredServiceExit, bm_shred::ShredServiceError> {
                panic!("decode test panic")
            },
        )
        .join();
        for result in [early, panic] {
            let exit = AtomicBool::new(false);
            assert!(
                classify_shred_exit((bm_shred::ShredService::Decode, result), &exit,).is_some()
            );
        }
    }

    #[test]
    fn shutdown_token_survives_startup_and_handoff() {
        let startup = Arc::new(AtomicBool::new(false));
        let spool = startup.clone();
        let phase_five = spool.clone();
        assert!(Arc::ptr_eq(&startup, &phase_five));

        // The process-global handler calls this same signal-independent action
        // for both SIGINT and SIGTERM; avoid sending process signals from the
        // parallel unit-test runner.
        request_shutdown(&startup);
        assert!(spool.load(Ordering::Acquire));
        assert!(phase_five.load(Ordering::Acquire));
    }

    #[test]
    fn spool_slider_stops_at_steady_state_commit() {
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let (started_tx, started_rx) = crossbeam_channel::bounded(1);
        let worker = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            while !worker_stop.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
        });
        started_rx.recv().unwrap();

        retire_spool_slider(&stop, worker).unwrap();
        assert!(stop.load(Ordering::Acquire));
    }

    #[test]
    fn gossip_shutdown_after_caller_request_is_clean_even_if_termination_wins_poll() {
        let exit = AtomicBool::new(true);
        assert!(classify_gossip_exit(Ok(bm_gossip::GossipServiceExit::Shutdown), &exit).is_none());
    }

    #[test]
    fn discovery_gossip_termination_preserves_service_root_cause() {
        let failure = classify_gossip_exit(
            Err(bm_gossip::GossipServiceError::PrematureTermination),
            &AtomicBool::new(false),
        )
        .unwrap();

        assert!(failure.to_string().contains("gossip failed"));
    }

    #[test]
    fn repair_initialization_precedes_replay_execution_commit() {
        let gate = StartupGate::new();
        let repair_initialized = Arc::new(AtomicBool::new(false));
        let replay_executed = Arc::new(AtomicBool::new(false));
        let thread_gate = gate.clone();
        let thread_repair = repair_initialized.clone();
        let thread_replay = replay_executed.clone();
        let replay = std::thread::spawn(move || {
            if thread_gate.wait() {
                assert!(thread_repair.load(Ordering::Acquire));
                thread_replay.store(true, Ordering::Release);
            }
        });

        std::thread::yield_now();
        assert!(!replay_executed.load(Ordering::Acquire));
        repair_initialized.store(true, Ordering::Release);
        gate.commit();
        replay.join().unwrap();
        assert!(replay_executed.load(Ordering::Acquire));
    }

    #[test]
    fn spool_admission_keeps_advancing_while_steady_state_is_pending() {
        let stop = Arc::new(AtomicBool::new(false));
        let tip = Arc::new(AtomicU64::new(10));
        let observed = Arc::new(AtomicU64::new(0));
        let worker_stop = stop.clone();
        let worker_tip = tip.clone();
        let worker_observed = observed.clone();
        let slider = std::thread::spawn(move || {
            run_spool_slider(
                &worker_stop,
                &worker_tip,
                Duration::from_millis(1),
                |slot| worker_observed.store(slot, Ordering::Release),
            );
        });

        tip.store(25, Ordering::Release);
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        while observed.load(Ordering::Acquire) < 25 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        retire_spool_slider(&stop, slider).unwrap();
        assert_eq!(observed.load(Ordering::Acquire), 25);
    }

    #[test]
    fn failure_signal_preserves_the_first_error() {
        let exit = Arc::new(AtomicBool::new(false));
        let failures = FailureSignal::new(exit.clone());
        failures.report(anyhow!("selection failed"));
        failures.report(anyhow!("later repair cascade"));

        assert!(exit.load(Ordering::Acquire));
        assert_eq!(failures.take().unwrap().to_string(), "selection failed");
    }

    #[test]
    fn shutdown_during_first_tip_wait_is_clean() {
        assert_eq!(
            first_tip_poll(0, true, Duration::ZERO),
            FirstTipPoll::Shutdown
        );
    }

    #[test]
    fn signal_interrupts_manifest_wait_and_fetch_is_joined() {
        let exit = Arc::new(AtomicBool::new(false));
        let worker_exit = exit.clone();
        let worker = BootstrapWorker::new(
            std::thread::spawn(move || {
                while !worker_exit.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
            }),
            exit.clone(),
        );
        let (_manifest_tx, manifest_rx) = crossbeam_channel::bounded(1);

        request_shutdown(&exit);
        assert!(matches!(
            wait_bootstrap_event(Some(&manifest_rx), &worker, &exit, || None),
            BootstrapEvent::Shutdown
        ));
        worker.cancel_and_join().unwrap();
    }

    #[test]
    fn spool_failure_wins_during_fetch_overlap() {
        let exit = Arc::new(AtomicBool::new(false));
        let worker_exit = exit.clone();
        let worker = BootstrapWorker::new(
            std::thread::spawn(move || {
                while !worker_exit.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
            }),
            exit.clone(),
        );
        let mut first = true;

        let event = wait_bootstrap_event(None, &worker, &exit, || {
            first.then(|| {
                first = false;
                anyhow!("tip proxy returned prematurely")
            })
        });
        assert!(matches!(event, BootstrapEvent::SpoolFailed(_)));
        worker.cancel_and_join().unwrap();
    }
}

/* Historical pre-controller initialization reference, retained only in the
repository diff while the shared migration is reviewed. It is not compiled.
mod retired_binary_replay_initialization {
    use super::*;

    /// Phases 2+3 verbatim: leader schedule from the persisted manifest (+ restored
    /// generated-epoch artifacts), the shared epoch-stake catalog, the driver-seed
    /// decision (mandatory RESUME on any persisted checkpoint), the stake-cache
    /// restore with its sidecar/section consistency refusals, and driver
    /// construction. One function so a production start, a warm resume, and the
    /// integrated boundary test's restart leg cannot diverge.
    fn archived_replay_initialization_reference(
        store: &Arc<AccountsStore>,
        extract_dir: &std::path::Path,
        manifest_seed: &ManifestSeed,
        bank_slot: Slot,
        read_cache_bytes: usize,
        checkpoint_interval_slots: u64,
        spool_catalog: Option<&bm_epoch::EpochStakeCatalog>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if store.checkpoint_slot().is_some() {
            for section in [
                bm_replay::BLOCK_ID_CHECKPOINT_SECTION,
                bm_replay::ORACLE_CHECKPOINT_SECTION,
                bm_epoch::stakes::CHECKPOINT_SECTION,
                bm_replay::INFLATION_CHECKPOINT_SECTION,
                bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION,
            ] {
                if store.checkpoint_section(section).is_none() {
                    return Err(format!(
                    "forward checkpoint at slot {bank_slot} lacks required paired section {section}"
                )
                .into());
                }
            }
        }
        // ---- Phase 2: leader schedule, direct from the in-process store.
        //
        // Fail fast if any step can't deliver — verified TVU ingest with an
        // empty SlotPubkeys map silently discards every shred, which is
        // invisible at the metric level.
        tracing::info!("phase 2: building leader schedule from store");
        let clock_view = store
            .get(&CLOCK_ID)?
            .ok_or("Clock sysvar missing from store")?;
        let clock: Clock = bincode::deserialize(&clock_view.data)?;

        let epoch_schedule_view = store
            .get(&EPOCH_SCHEDULE_ID)?
            .ok_or("EpochSchedule sysvar missing from store")?;
        let epoch_schedule: EpochSchedule = bincode::deserialize(&epoch_schedule_view.data)?;

        tracing::info!(
            clock_slot = clock.slot,
            clock_epoch = clock.epoch,
            unix_ts = clock.unix_timestamp,
            "clock + epoch_schedule loaded",
        );

        // The manifest (loaded by the caller) carries both the cluster's frozen
        // epoch stakes (the correct leader schedule) AND the bank-hash seed (lattice
        // hash, bank/parent hash, timing). bm is a confirmed-commitment replayer, so
        // the manifest is MANDATORY — without the frozen stakes the leader schedule
        // would not match the cluster (shreds fail sigverify) and there would be no
        // seed to verify bank hashes or run fork choice against.
        let restored_epoch_artifacts =
            bm_atc::epoch::load_epoch_artifacts(store, extract_dir, clock.epoch)?;
        let mut runtime_epoch_vote_stakes = manifest_seed.epoch_vote_stakes.clone();
        let mut runtime_epoch_authorized_voters = manifest_seed.epoch_authorized_voters.clone();
        for artifact in restored_epoch_artifacts.values() {
            if runtime_epoch_vote_stakes.contains_key(&artifact.epoch) {
                return Err(format!(
                    "generated epoch artifact {} overlaps the immutable manifest epoch window",
                    artifact.epoch
                )
                .into());
            }
            runtime_epoch_authorized_voters.insert(
                artifact.epoch,
                bm_epoch::leaders::authorized_voters_for_epoch(
                    artifact.epoch,
                    &artifact.vote_stakes,
                )?,
            );
            runtime_epoch_vote_stakes.insert(artifact.epoch, artifact.vote_stakes.clone());
        }
        let epoch_retention_bound =
            bm_epoch::artifacts::generated_epoch_retention_bound(clock.epoch.saturating_add(2));
        runtime_epoch_vote_stakes.retain(|&epoch, _| epoch >= epoch_retention_bound);
        runtime_epoch_authorized_voters.retain(|&epoch, _| epoch >= epoch_retention_bound);

        // A forward store paired with a stale manifest seed would diverge on the
        // first slot, so the driver-seed decision below (Phase 3) chooses between
        // RESUME (persisted checkpoint), PRISTINE (fresh manifest seed), and a
        // fail-fast for any forward store with no valid checkpoint. The leader
        // schedule itself is fine to (re)build from the manifest's frozen epoch
        // stakes whether we resume or start fresh (single-epoch resume).
        let (schedule, stats) =
            build_leader_schedule(&runtime_epoch_vote_stakes, &clock, &epoch_schedule)?;
        tracing::info!(
            epoch = clock.epoch,
            slots_per_epoch = stats.slots_per_epoch,
            vote_in_store = stats.vote_accounts_in_store,
            vote_with_stake = stats.vote_accounts_with_stake,
            total_stake = %stats.total_effective_stake,
            "leader schedule built",
        );

        // Install the current epoch from the durable frontier onward plus every
        // future epoch already frozen in the manifest (normally N+1). The future
        // schedule must be live before its shreds arrive; waiting until replay
        // selects the boundary child creates a circular sigverify stall.
        let epoch_end = epoch_schedule
            .get_first_slot_in_epoch(clock.epoch)
            .saturating_add(stats.slots_per_epoch);
        let mut slot_pubkeys = bm_epoch::leaders::slot_pubkeys_for_range(
            &schedule,
            &epoch_schedule,
            clock.epoch,
            bank_slot,
            epoch_end,
        );
        // Full (identity + vote address) per-slot leaders for the replay fee path
        // (SIMD-0232 needs the leader's vote address); same schedules, same range.
        let mut slot_leaders = bm_epoch::leaders::slot_leaders_for_range(
            &schedule,
            &epoch_schedule,
            clock.epoch,
            bank_slot,
            epoch_end,
        );
        let mut future_epochs: Vec<_> = runtime_epoch_vote_stakes
            .keys()
            .copied()
            .filter(|epoch| *epoch > clock.epoch)
            .collect();
        future_epochs.sort_unstable();
        for epoch in future_epochs {
            let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);
            let (schedule, _) = bm_epoch::leaders::build_from_epoch_stakes(
                epoch,
                slots_per_epoch,
                &runtime_epoch_vote_stakes[&epoch],
            )?;
            let start = epoch_schedule.get_first_slot_in_epoch(epoch);
            let end = start.saturating_add(slots_per_epoch);
            slot_pubkeys.extend(bm_epoch::leaders::slot_pubkeys_for_range(
                &schedule,
                &epoch_schedule,
                epoch,
                start,
                end,
            ));
            slot_leaders.extend(bm_epoch::leaders::slot_leaders_for_range(
                &schedule,
                &epoch_schedule,
                epoch,
                start,
                end,
            ));
        }
        if slot_pubkeys.is_empty() {
            return Err(
                "leader-slot map is empty for the requested window — refusing to ingest".into(),
            );
        }
        tracing::info!(
            size = slot_pubkeys.len(),
            snapshot_slot = bank_slot,
            epoch_end,
            covered_through = slot_pubkeys.keys().max().copied().unwrap_or(bank_slot),
            "current + future SlotPubkeys map ready",
        );

        // One immutable catalog is shared by every stake-sensitive consumer. On the
        // network path the tip proxy already owns the catalog built from the full
        // manifest captured mid-stream; reconcile the persisted freshest manifest
        // into that same object so hand-off never creates two stake contexts.
        let persisted_catalog = epoch_stake_catalog(
            &runtime_epoch_vote_stakes,
            &runtime_epoch_authorized_voters,
            &epoch_schedule,
        )?;
        let epoch_stake_catalog = if let Some(spool_catalog) = spool_catalog {
            for context in persisted_catalog.snapshot().values() {
                spool_catalog
                    .publish((**context).clone())
                    .map_err(|error| {
                        format!(
                            "spool and persisted manifest disagree on epoch {} stakes: {error}",
                            context.epoch()
                        )
                    })?;
            }
            spool_catalog.clone()
        } else {
            persisted_catalog
        };
        epoch_stake_catalog.prune_below(epoch_retention_bound);
        if epoch_stake_catalog.get(clock.epoch).is_none() {
            return Err(format!(
                "epoch stake catalog has no context for replay epoch {}",
                clock.epoch
            )
            .into());
        }

        // ---- Phase 3: replay driver. This is initialized before TVU gossip
        // reconnects so ingest can start immediately once the TVU sockets are
        // advertised.
        tracing::info!("phase 3: initializing replay driver");
        let epoch_total_stake = stats.total_effective_stake;

        // Slot → leader (identity = fee-deposit recipient, vote address = the
        // SIMD-0232 collector lookup key) map, shared by both the resume and
        // pristine seeds.
        let leaders: Arc<HashMap<Slot, solana_leader_schedule::SlotLeader>> =
            Arc::new(slot_leaders);
        let epoch_stakes = epoch_stakes_for(&runtime_epoch_vote_stakes, clock.epoch)?;

        // Driver-seed decision: any persisted checkpoint is a mandatory RESUME;
        // otherwise a pristine store starts from its matching manifest. The
        // checkpoint + accounts are persisted together in periodic checksummed COW
        // generations. A partial or corrupt checkpoint is refused, never ignored in
        // favor of the snapshot seed.
        let driver_seed = if let Some(resume_slot) = store.checkpoint_slot() {
            if resume_slot != bank_slot {
                return Err(format!(
                    "persisted checkpoint slot {resume_slot} does not match opened store slot \
                 {bank_slot}"
                )
                .into());
            }
            let (
                accounts_lt_hash_bytes,
                bank_hashes_bytes,
                recent_blockhashes_bytes,
                running_state,
            ) = resolve_resume_checkpoint(store, resume_slot)?;
            tracing::info!(
                resume_slot,
                "resuming replay from persisted checkpoint (no re-extract)",
            );
            bm_replay::DriverSeed::Resume(Box::new(bm_replay::ResumeSeed {
                resume_slot,
                accounts_lt_hash_bytes,
                bank_hashes_bytes,
                recent_blockhashes_bytes,
                ns_per_slot: manifest_seed.timing.ns_per_slot,
                ticks_per_slot: manifest_seed.timing.ticks_per_slot,
                hashes_per_tick: manifest_seed.timing.hashes_per_tick,
                epoch_stakes,
                leaders: leaders.clone(),
                // Restore the running capitalization + block height from the
                // checkpoint's `running_state` blob — mandatory under schema v8; a
                // checkpoint lacking it is refused, never reseeded from the manifest.
                running_state,
                // The running inflation curve: from the checkpoint section when
                // present (a crossed pico/full-inflation boundary moves it off the
                // manifest value, bank.rs:5652-5661). A legacy checkpoint without
                // the section is EXACT on the manifest value — every binary that
                // wrote such checkpoints refused inflation-transition boundaries.
                inflation: bincode::deserialize(
                    &store
                        .checkpoint_section(bm_replay::INFLATION_CHECKPOINT_SECTION)
                        .expect("forward section pairing validated above"),
                )
                .map_err(|error| {
                    format!(
                        "corrupt {} checkpoint section: {error}",
                        bm_replay::INFLATION_CHECKPOINT_SECTION
                    )
                })?,
                slots_per_year: manifest_seed.timing.slots_per_year,
                hard_forks: manifest_seed.hard_forks.clone(),
            }))
        } else if manifest_seed.bank_slot == bank_slot {
            let recent_blockhashes = manifest_seed
                .blockhash_queue
                .valid_window(MAX_PROCESSING_AGE)
                .map_err(|error| {
                    format!("invalid blockhash queue in manifest at slot {bank_slot}: {error:#}")
                })?;
            let last_blockhash = recent_blockhashes[0];
            bm_replay::DriverSeed::Manifest(Box::new(bm_replay::BankHashSeed {
                snapshot_slot: bank_slot,
                accounts_lt_hash: manifest_seed.accounts_lt_hash.0,
                bank_hash: manifest_seed.bank_hash,
                parent_hash: manifest_seed.parent_hash,
                parent_slot: manifest_seed.parent_slot,
                signature_count: manifest_seed.signature_count,
                last_blockhash,
                ns_per_slot: manifest_seed.timing.ns_per_slot,
                ticks_per_slot: manifest_seed.timing.ticks_per_slot,
                hashes_per_tick: manifest_seed.timing.hashes_per_tick,
                epoch_stakes,
                leaders: leaders.clone(),
                // Running-supply + block-height seed at the snapshot slot.
                capitalization: manifest_seed.capitalization,
                block_height: manifest_seed.timing.block_height,
                inflation: manifest_inflation(manifest_seed),
                slots_per_year: manifest_seed.timing.slots_per_year,
                // The real 151-entry blockhash-validity window (age <=
                // MAX_PROCESSING_AGE) from the manifest's blockhash_queue — NOT
                // the truncated 150-entry recent_blockhashes sysvar.
                recent_blockhashes,
                hard_forks: manifest_seed.hard_forks.clone(),
            }))
        } else {
            return Err(format!(
                "extracted store is at slot {bank_slot} but the snapshot manifest froze at slot \
             {} and no valid resume checkpoint exists at {bank_slot} — refusing to pair a \
             forward store with a stale manifest seed (replay would diverge on the first \
             slot). Clear {}/db to re-extract a pristine store (from a local snapshot archive \
             if one is still on disk — the streaming-fetch path keeps none — else a fresh \
             download).",
                manifest_seed.bank_slot,
                extract_dir.display(),
            )
            .into());
        };

        let stakes_cache = build_replay_stakes_cache(store, manifest_seed, extract_dir)?;
        let stakes_checkpoint = store.checkpoint_section(bm_epoch::stakes::CHECKPOINT_SECTION);
        if stakes_cache.is_none() && stakes_checkpoint.is_some() {
            return Err(format!(
                "checkpoint contains {} but the required stake-capture sidecar is absent",
                bm_epoch::stakes::CHECKPOINT_SECTION,
            )
            .into());
        }
        // The inverse is equally inconsistent: every checkpoint written by a
        // capture-capable build carries the stakes section (the cache is ready
        // before the feed starts), and a pre-capture build cannot run on a store
        // with a v2 sidecar (its loader refuses the version). A forward checkpoint
        // on a sidecar store that LACKS the section is therefore a stripped or
        // corrupt checkpoint — resuming it would silently discard the
        // exception-override repairs and diverge restart cache membership.
        if stakes_cache.is_some()
            && store.checkpoint_slot().is_some()
            && stakes_checkpoint.is_none()
        {
            return Err(format!(
            "store carries a stake-capture sidecar and a resume checkpoint at slot {bank_slot}, \
             but the checkpoint lacks the required {} section — refusing the resume (re-extract \
             to recover)",
            bm_epoch::stakes::CHECKPOINT_SECTION,
        )
        .into());
        }
        let durable_stake_delta = if stakes_cache.is_some() {
            Some(
                store
                    .delta_accounts()
                    .map_err(|error| format!("scan durable stake-cache delta: {error}"))?,
            )
        } else {
            None
        };

        store.set_read_cache_bytes(read_cache_bytes);
        let (publisher, publication_service) = store.publication(bm_store::PublicationConfig {
            checkpoint_interval_slots,
            max_candidate_bytes: 3 * 1024 * 1024 * 1024,
            max_dirty_suffix_bytes: 512 * 1024 * 1024,
        })?;
        let driver = bm_replay::ReplayDriver::new(
            bm_svm::SvmExecutor::new(),
            store.clone(),
            clock.clone(),
            epoch_schedule.clone(),
            epoch_stake_catalog.clone(),
            stakes_cache,
            driver_seed,
        );
        if let Some(delta) = durable_stake_delta {
            let live_count = delta.live.len();
            let tombstone_count = delta.tombstones.len();
            driver.initialize_stakes_cache_from_durable_delta(
                delta
                    .live
                    .into_iter()
                    .map(|(pubkey, view)| (pubkey, account_from_view(view))),
                delta.tombstones,
                stakes_checkpoint.as_deref(),
            )?;
            let (vote_accounts, stake_accounts) = driver
                .stakes_cache_counts()
                .expect("initialized replay stake cache must report counts");
            tracing::info!(
                live_delta_accounts = live_count,
                delta_tombstones = tombstone_count,
                vote_accounts,
                stake_accounts,
                "replay stake cache restored from manifest base plus durable delta",
            );
        }
        bm_atc::epoch::install_initial_execution_data(
            &driver,
            &runtime_epoch_vote_stakes,
            &epoch_schedule,
        )?;
        driver.refresh_sysvar_cache();
        tracing::info!(
            bank_slot,
            epoch = clock.epoch,
            epoch_total_stake,
            max_hot_accounts = REPLAY_MAX_HOT_ACCOUNTS,
            read_cache_bytes,
            checkpoint_interval_slots,
            "replay driver ready",
        );

        let _ = (
            driver,
            publisher,
            publication_service,
            clock,
            epoch_schedule,
            runtime_epoch_vote_stakes,
            restored_epoch_artifacts,
            slot_pubkeys,
            epoch_stake_catalog,
            stats.total_effective_stake,
        );
        Ok(())
    }

    /// The frozen `(vote_pubkey → (delegated_stake, ()))` map for `epoch` from the
    /// manifest, shared by the pristine and resume driver seeds (stake-weighted
    /// timestamp + oracle weighting). Empty when the manifest lacks this epoch.
    /// Resolve the running `(capitalization, block_height)` for a resume from the
    /// checkpoint's persisted `running_state` blob (exact at the resume slot).
    ///
    /// No manifest fallback (audit P0-6, Backlog #3): the old fallback reseeded
    /// snapshot-slot values, which are wrong for any checkpoint whose running state
    /// has moved since the snapshot — a silent divergence. `running_state` is
    /// mandatory in every checkpoint under store schema v8 (pre-blob checkpoints
    /// are rejected at open by the version bump), so a missing/empty blob here is
    /// corruption: refuse the resume — the safe recovery is a pristine open or
    /// re-extract, not a guessed seed.
    fn resolve_resume_running_state(store: &AccountsStore) -> Result<(u64, u64), String> {
        decode_running_state(store.running_state_blob())
    }

    fn decode_running_state(blob: Option<Vec<u8>>) -> Result<(u64, u64), String> {
        let blob = blob.filter(|blob| !blob.is_empty()).ok_or_else(|| {
            "checkpoint has no running_state blob (capitalization + block height) — refusing \
         to resume from it (reseeding snapshot values would silently diverge). Recover \
         with a pristine open or re-extract."
                .to_string()
        })?;
        if blob.len() != std::mem::size_of::<(u64, u64)>() {
            return Err(format!(
                "checkpoint running_state blob is {} bytes; expected {}",
                blob.len(),
                std::mem::size_of::<(u64, u64)>()
            ));
        }
        bincode::deserialize::<(u64, u64)>(&blob)
            .map_err(|e| format!("deserialize running epoch-boundary state from checkpoint: {e}"))
    }

    /// Load and validate every checkpoint component before driver construction. A
    /// present checkpoint is indivisible under schema v8: malformed state or a
    /// blockhash window inconsistent with the persisted sysvar account is
    /// corruption, not permission to fall back to the manifest snapshot.
    type ResumeCheckpoint = (Vec<u8>, Vec<u8>, Vec<u8>, (u64, u64));

    fn resolve_resume_checkpoint(
        store: &AccountsStore,
        resume_slot: Slot,
    ) -> Result<ResumeCheckpoint, String> {
        // Block height determines the exact valid-window length, so this mandatory
        // state must be decoded before the blockhash checkpoint is validated.
        let running_state = resolve_resume_running_state(store)?;
        let recent_blockhashes_sysvar_id = sysvar::recent_blockhashes::id();
        let recent_blockhashes_sysvar_data = store
            .get(&recent_blockhashes_sysvar_id)
            .map_err(|error| {
                format!(
                    "read persisted RecentBlockhashes sysvar account \
                 {recent_blockhashes_sysvar_id}: {error}"
                )
            })?
            .ok_or_else(|| {
                format!(
                    "persisted RecentBlockhashes sysvar account \
                 {recent_blockhashes_sysvar_id} is missing"
                )
            })?
            .data;

        let accounts_lt_hash_bytes = store
            .lt_hash_blob()
            .ok_or_else(|| "checkpoint is missing its lt_hash blob".to_string())?;

        let bank_hashes_bytes = store
            .bank_hashes_blob()
            .ok_or_else(|| "checkpoint is missing its bank_hashes blob".to_string())?;
        let recent_blockhashes_bytes = store
            .recent_blockhashes_blob()
            .ok_or_else(|| "checkpoint is missing its recent_blockhashes blob".to_string())?;
        bm_replay::driver::validate_resume_checkpoint_blobs(
            resume_slot,
            &accounts_lt_hash_bytes,
            &bank_hashes_bytes,
            &recent_blockhashes_bytes,
            running_state.1,
            &recent_blockhashes_sysvar_data,
        )
        .map_err(|error| format!("invalid checkpoint at slot {resume_slot}: {error}"))?;

        Ok((
            accounts_lt_hash_bytes,
            bank_hashes_bytes,
            recent_blockhashes_bytes,
            running_state,
        ))
    }

    /// Build a `solana_inflation::Inflation` from the manifest's genesis inflation
    /// seed (identical 6-f64 curve).
    fn manifest_inflation(manifest: &ManifestSeed) -> solana_inflation::Inflation {
        let i = &manifest.inflation;
        // `__unused` is private; start from default and set the public curve fields.
        let mut inflation = solana_inflation::Inflation::default();
        inflation.initial = i.initial;
        inflation.terminal = i.terminal;
        inflation.taper = i.taper;
        inflation.foundation = i.foundation;
        inflation.foundation_term = i.foundation_term;
        inflation
    }

    fn epoch_stakes_for(
        epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
        epoch: Epoch,
    ) -> Result<HashMap<Pubkey, (u64, ())>, String> {
        let votes = epoch_vote_stakes
            .get(&epoch)
            .ok_or_else(|| format!("no required frozen vote stakes for epoch {epoch}"))?;
        // Mainnet `versioned_epoch_stakes` retains zero-stake vote accounts (agave
        // keeps them in the map and only skips them when deriving voter maps,
        // epoch_stakes.rs:319-324). The shared `EpochStakeCatalog` rejects
        // zero-stake records by construction, and `ReplayDriver::new` asserts the
        // seed matches the catalog exactly — so the seed must carry the same
        // positive-stake subset. Dropping a zero-stake entry is hash-neutral: it
        // contributes zero weight to the stake-weighted timestamp and zero stake
        // to every confirmation tally.
        Ok(votes
            .iter()
            .filter(|(_, stake, _)| *stake != 0)
            .map(|(pk, stake, _)| (*pk, (*stake, ())))
            .collect())
    }

    /// The UNfiltered `(vote_pubkey → stake)` map (zero-stake entries included) plus
    /// the effective total for `epoch` — the exact shape pre-catalog builds
    /// fingerprinted into their v1 oracle checkpoints (`Oracle::new(...,
    /// epoch_stake_weights())` hashed the full map). Needed only to verify a legacy
    /// v1 checkpoint on upgrade; new checkpoints fingerprint catalog contexts.
    fn legacy_oracle_stake_weights(
        epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
        epoch: Epoch,
        total_effective_stake: u64,
    ) -> Option<(HashMap<Pubkey, u64>, u64)> {
        let votes = epoch_vote_stakes.get(&epoch)?;
        Some((
            votes.iter().map(|(pk, stake, _)| (*pk, *stake)).collect(),
            total_effective_stake,
        ))
    }

    fn build_replay_stakes_cache(
        store: &AccountsStore,
        manifest: &ManifestSeed,
        extract_dir: &std::path::Path,
    ) -> Result<Option<Arc<bm_epoch::stakes::ReplayStakesCache>>, String> {
        let Some(captured) = bm_snapshot::load_stake_capture(extract_dir)
            .map_err(|error| format!("load extraction stake capture: {error:#}"))?
        else {
            tracing::warn!(
                path = %extract_dir.join("db/stake-capture.bin").display(),
                "store predates stake capture; replay remains intra-epoch and will halt cleanly at \
                 the boundary",
            );
            return Ok(None);
        };

        let seed = bm_epoch::stakes::ReplayStakesSeed {
            vote_accounts: manifest.live_stakes.vote_accounts.clone(),
            stake_delegations: manifest.live_stakes.stake_delegations.clone(),
            unused: manifest.live_stakes.unused,
            epoch: manifest.live_stakes.epoch,
            stake_history: manifest.live_stakes.stake_history.clone(),
        };
        let load_error = Mutex::new(None::<String>);
        let capture_fallbacks = AtomicU64::new(0);
        let cache = bm_epoch::stakes::ReplayStakesCache::from_seed(seed, |pubkey| {
            if let Some(account) = captured.get(pubkey) {
                let expected = (account.av_index, account.offset);
                if store.base_location(pubkey) == Some(expected) {
                    return Some(account.to_account_shared_data());
                }
                capture_fallbacks.fetch_add(1, Ordering::Relaxed);
            }

            match store.base_get(pubkey) {
                Ok(account) => account.map(account_from_view),
                Err(error) => {
                    let mut first = load_error.lock().unwrap();
                    if first.is_none() {
                        *first = Some(format!(
                            "read immutable base account {pubkey} while restoring stake cache: \
                         {error}"
                        ));
                    }
                    None
                }
            }
        });
        if let Some(error) = load_error.into_inner().unwrap() {
            return Err(error);
        }
        let cache =
            cache.map_err(|error| format!("restore replay stake cache from manifest: {error}"))?;

        tracing::info!(
            manifest_epoch = manifest.live_stakes.epoch,
            captured_accounts = captured.len(),
            capture_location_fallbacks = capture_fallbacks.load(Ordering::Relaxed),
            vote_accounts = cache.vote_account_count(),
            stake_accounts = cache.stake_account_count(),
            "manifest replay stake cache restored",
        );
        Ok(Some(Arc::new(cache)))
    }

    fn account_from_view(view: AccountView) -> AccountSharedData {
        AccountSharedData::from(Account {
            lamports: view.lamports,
            data: view.data,
            owner: view.owner,
            executable: view.executable,
            rent_epoch: view.rent_epoch,
        })
    }

    fn epoch_stake_catalog(
        epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
        epoch_authorized_voters: &HashMap<Epoch, HashMap<Pubkey, Pubkey>>,
        epoch_schedule: &EpochSchedule,
    ) -> Result<bm_epoch::EpochStakeCatalog, String> {
        let catalog = bm_epoch::EpochStakeCatalog::new(epoch_schedule.clone());
        let mut epochs: Vec<_> = epoch_vote_stakes.keys().copied().collect();
        epochs.sort_unstable();
        for epoch in epochs {
            let authorized = epoch_authorized_voters.get(&epoch).ok_or_else(|| {
                format!("manifest has no epoch-authorized-voter map for epoch {epoch}")
            })?;
            let records = epoch_vote_stakes[&epoch]
                .iter()
                .filter(|(_, stake, _)| *stake != 0)
                .map(|(vote_pubkey, stake, _)| {
                    let authorized_voter = authorized.get(vote_pubkey).copied().ok_or_else(|| {
                    format!(
                        "positive-stake vote account {vote_pubkey} has no authorized voter at \
                         epoch {epoch}"
                    )
                })?;
                    Ok(bm_epoch::EpochStakeRecord {
                        vote_pubkey: *vote_pubkey,
                        stake: *stake,
                        authorized_voter,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            let context = bm_epoch::EpochStakeContext::new(epoch, records).map_err(|error| {
                format!("invalid manifest epoch stakes for epoch {epoch}: {error}")
            })?;
            catalog.publish(context).map_err(|error| {
                format!("publish manifest epoch stakes for epoch {epoch}: {error}")
            })?;
        }
        Ok(catalog)
    }

    /// Build the leader schedule for `clock.epoch` from the cluster's frozen epoch
    /// stakes in the snapshot manifest — the exact distribution the cluster used, so
    /// the schedule matches and shreds verify. A missing epoch in the manifest is a
    /// hard error (there is no correct fallback: a live-stake rebuild yields a
    /// different shuffle whose shreds all fail sigverify).
    fn build_leader_schedule(
        epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
        clock: &Clock,
        epoch_schedule: &EpochSchedule,
    ) -> Result<
        (LeaderSchedule, bm_epoch::leaders::LeaderScheduleStats),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let slots_per_epoch = epoch_schedule.get_slots_in_epoch(clock.epoch);

        let Some(vote_stakes) = epoch_vote_stakes.get(&clock.epoch) else {
            let mut have: Vec<u64> = epoch_vote_stakes.keys().copied().collect();
            have.sort_unstable();
            return Err(format!(
            "snapshot manifest has no frozen epoch-stakes for the current epoch {} (has {:?}) — \
             cannot build a cluster-matching leader schedule",
            clock.epoch, have,
        )
        .into());
        };
        tracing::info!(
            epoch = clock.epoch,
            vote_accounts = vote_stakes.len(),
            "leader schedule from snapshot epoch-stakes",
        );
        Ok(bm_epoch::leaders::build_from_epoch_stakes(
            clock.epoch,
            slots_per_epoch,
            vote_stakes,
        )?)
    }

    #[cfg(test)]
    mod tests {
        use super::decode_running_state;

        /// P0-6 (Backlog #3): a resume must REFUSE a checkpoint without running
        /// state — the old manifest fallback silently reseeded snapshot-slot
        /// capitalization/block-height, wrong for any checkpoint whose running
        /// state had moved since the snapshot.
        #[test]
        fn resume_refuses_missing_or_empty_running_state() {
            assert!(decode_running_state(None).is_err());
            assert!(decode_running_state(Some(Vec::new())).is_err());
            // Truncated/corrupt blob is refused too, never guessed.
            assert!(decode_running_state(Some(vec![1, 2, 3])).is_err());
        }

        #[test]
        fn resume_decodes_a_valid_running_state_blob() {
            let blob = bincode::serialize(&(123_456_789u64, 42u64)).unwrap();
            assert_eq!(decode_running_state(Some(blob)).unwrap(), (123_456_789, 42));
        }
    }
}
*/
