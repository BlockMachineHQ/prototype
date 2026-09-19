#[cfg(all(
    feature = "jemalloc",
    not(any(target_env = "msvc", target_os = "freebsd"))
))]
#[global_allocator]
static GLOBAL: jemallocator::Jemalloc = jemallocator::Jemalloc;

mod bank_capture;
mod bootstrap;
#[cfg(test)]
mod boundary_test;
mod cli;
mod metrics;
mod shutdown;
mod tip;

use bm_replay::{
    driver::{DriverLimits, Execution},
    feed::Feed,
    live::{Live, LiveInputs, LiveLimits, RootIngress, WorkerGroup},
};
use clap::Parser;
use solana_signer::Signer;
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

// Resource admission limits, not protocol constants. Native Bank and original
// shred verification determine protocol validity within these bounded queues.
const SLOT_BYTES: usize = 64 * 1024 * 1024;
const CHECKPOINT_BYTES: usize = 1024 * 1024 * 1024;
const EVENTS_PER_TICK: usize = 4096;

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive resource limit")
}

/// Raise the process soft file-descriptor limit to its hard maximum, like an
/// Agave validator at startup. A mainnet base plus delta segments, TVU/gossip/
/// repair sockets and plugin listeners can exhaust a typical 1024 soft limit.
fn raise_fd_limit() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    let Some(hard) = limit.maximum else {
        return;
    };
    if limit.current.is_none_or(|current| current < hard)
        && let Err(error) = setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(hard),
                maximum: Some(hard),
            },
        )
    {
        tracing::warn!(%error, "could not raise RLIMIT_NOFILE");
    }
}

fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let rust_log = std::env::var("RUST_LOG").unwrap_or_default();
    for (target, directive) in [
        ("solana_vote_program", "solana_vote_program=error"),
        ("solana_metrics", "solana_metrics=warn"),
        (
            "solana_gossip::cluster_info",
            "solana_gossip::cluster_info=warn",
        ),
    ] {
        if !rust_log.contains(target) {
            filter = filter.add_directive(directive.parse().expect("static directive"));
        }
    }
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

// Gossip/network helpers require a synchronous caller, outside a Tokio runtime.
fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    init_tracing();
    raise_fd_limit();
    let args = cli::CliArgs::parse();
    let stop = Arc::new(AtomicBool::new(false));
    let fatal = Arc::new(AtomicBool::new(false));
    let previous = std::panic::take_hook();
    let panic_stop = stop.clone();
    let panic_fatal = fatal.clone();
    std::panic::set_hook(Box::new(move |info| {
        panic_fatal.store(true, Ordering::Release);
        panic_stop.store(true, Ordering::Release);
        previous(info);
    }));
    let (signal_tx, _signal_rx) = std::sync::mpsc::channel();
    let _signals = shutdown::install(stop.clone(), signal_tx)?;
    run(args, stop, fatal)
}

fn run(args: cli::CliArgs, stop: Arc<AtomicBool>, fatal: Arc<AtomicBool>) -> Result<()> {
    // Verify independent network identity before even acquiring the store lock.
    let (genesis, mut network) = bootstrap::prepare_genesis(&args, &stop)?;
    if args.account_view_bytes == 0 {
        return Err("--account-view-bytes must be positive".into());
    }
    let _metrics = bm_metrics::install(args.metrics_bind)?;
    metrics::describe();
    bm_replay::metrics::describe();
    bm_snapshot::metrics::describe();
    bm_shred::metrics::describe();
    metrics::init_stages();
    let extract_dir = args.ledger_dir.join("extracted");
    let _lifecycle = bm_snapshot::lock_store_lifecycle(&extract_dir)?;
    let runtime = solana_runtime::runtime_config::RuntimeConfig::default();
    let (bootstrap, warm) =
        bootstrap::acquire(&args, &genesis, &runtime, stop.clone(), &mut network)?;
    let bm_snapshot::acquisition::Bootstrap { backend, bank } = bootstrap;
    let slot = bank.slot();
    metrics::set_bank_slot(slot);
    metrics::set_phase(metrics::Phase::InitReplay);
    metrics::set_stage(metrics::stage::INIT_REPLAY, true);

    let shred_version =
        solana_shred_version::compute_shred_version(&genesis.hash(), Some(&bank.hard_forks()));
    let mut transport = match warm {
        Some(transport) => transport,
        None => bootstrap::Transport::cold(&args, slot, &mut network)?,
    };
    if transport.gossip().my_shred_version() != shred_version {
        return Err("gossip shred version differs from verified genesis/native hard forks".into());
    }
    let seed = transport.handoff(slot, SLOT_BYTES)?;
    // Root refresh replaces spool authority. Retain its shared catalog so the
    // adopted tip reader observes new native epochs without being restarted.
    let catalog = transport
        .catalog
        .take()
        .unwrap_or_else(|| bm_shred::EpochStakeCatalog::new(bank.epoch_schedule().clone()));
    if catalog.epoch_schedule() != bank.epoch_schedule() {
        return Err("spool and restored native Bank epoch schedules differ".into());
    }
    let applied_root = Arc::new(AtomicU64::new(slot));
    let stage = transport
        .stage
        .as_ref()
        .expect("transport owns shred stage");
    let ingress = RootIngress::new(
        catalog.clone(),
        applied_root.clone(),
        stage.filter.clone(),
        stage.slot_pubkeys.clone(),
    );
    let filter = stage.filter.clone();
    let handlers = nz(if args.replay_exec_threads == 0 {
        std::thread::available_parallelism()?
            .get()
            .saturating_sub(4)
            .max(1)
    } else {
        args.replay_exec_threads
    });
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(handlers.get())
            .thread_name(|i| format!("bmReplayVerify{i}"))
            .build()?,
    );
    // Blockstore is a session-local execution scratch database, never a resume
    // authority. Each run gets a new empty directory; prior stores are not opened
    // or repaired. Native Bank/status/account state is the restart contract.
    let ledger_scratch = tempfile::Builder::new()
        .prefix("native-ledger-")
        .tempdir_in(&args.ledger_dir)?;
    let ledger = solana_ledger::blockstore::Blockstore::open(ledger_scratch.path())?;
    let mut feed = Feed::new_with_execution(
        bank,
        ledger,
        Arc::new(transport.window.clone()),
        DriverLimits {
            banks: nz(512),
            slot_bytes: nz(SLOT_BYTES),
            ledger_payload_bytes: nz(1024 * 1024 * 1024),
            vote_channel: nz(1024),
            vote_transactions: nz(262_144),
            epoch_contexts: nz(8),
            pipeline: nz(args.replay_pipeline.max(1)),
        },
        args.identity.pubkey(),
        // Diagnostic escape hatch for execution-engine comparison on hosts;
        // the installed unified scheduler remains the production default.
        match std::env::var("BM_EXECUTION").as_deref() {
            Ok("rayon") => Execution::Rayon,
            _ => Execution::Unified { handlers },
        },
    )?;
    let bridge = bm_bridge::Bridge::new();
    feed.attach_bridge(bridge.clone(), backend.clone())?;
    let capture = bank_capture::start(&bridge, &args.bank_capture)?;
    let rpc = args
        .rpc_bind
        .map(|bind| bm_plugin_rpc::spawn(bind, stop.clone(), bridge.clone()))
        .transpose()?;
    let stream = args
        .stream_bind
        .map(|bind| bm_stream::spawn(bind, stop.clone(), bridge.clone()))
        .transpose()?;
    let (gossip_tx, gossip_rx) = crossbeam_channel::bounded(1024);
    let (vote_lifetime, vote_stop) = crossbeam_channel::bounded(0);
    // Construct first: Live refreshes native leaders, admission and all
    // epoch contexts synchronously before either verified input reader starts.
    let live = Live::new(
        feed,
        ingress,
        LiveInputs {
            completed: transport.completed.clone(),
            gossip: gossip_rx,
            replacements: crossbeam_channel::never(),
            stop: stop.clone(),
            fatal: fatal.clone(),
            tip: transport.tip.clone(),
            filter,
            shred_version,
        },
        LiveLimits {
            pending_versions: nz(131_072),
            events_per_tick: nz(EVENTS_PER_TICK),
            export_bytes: nz(SLOT_BYTES),
            pipeline: nz(args.replay_pipeline.max(1)),
            scan_hints_per_tick: nz(4096),
            idle: Duration::from_millis(10),
            drain_timeout: Duration::from_secs(600),
        },
        seed,
    )?;
    if transport.threads.is_empty() {
        transport.threads.push((
            "tip proxy",
            tip::spawn(
                Arc::clone(&**transport.gossip()),
                catalog.clone(),
                transport.tip.clone(),
                transport.exit.clone(),
            )?,
        ));
    }
    let cluster = Arc::clone(&**transport.gossip());
    let mut cursor = solana_gossip::crds::Cursor::default();
    transport.threads.push((
        "verified gossip",
        bm_replay::gossip::spawn(
            move || cluster.get_votes(&mut cursor),
            catalog,
            applied_root,
            gossip_tx,
            vote_stop,
            nz(EVENTS_PER_TICK),
        )?,
    ));
    if args.repair {
        let stage = transport.stage.as_ref().unwrap();
        transport.threads.push((
            "repair",
            bm_shred::repair::spawn(
                bm_shred::repair::RepairConfig::steady_state(
                    args.repair_port,
                    args.repair_validators.clone(),
                ),
                Arc::clone(&**transport.gossip()),
                args.identity.clone(),
                transport.window.clone(),
                stage.slot_pubkeys.clone(),
                stage.repair_insert_sender(),
                transport.exit.clone(),
            )?,
        ));
    }
    let mut workers = WorkerGroup::new(
        transport.stage.take().unwrap(),
        std::mem::take(&mut transport.threads),
        transport.exit.clone(),
        vote_lifetime,
    );
    metrics::set_stage(metrics::stage::INIT_REPLAY, false);
    metrics::set_stage(metrics::stage::REPLAY, true);
    metrics::set_phase(metrics::Phase::Replay);
    tracing::info!(slot, identity = %args.identity.pubkey(), shred_version, handlers = handlers.get(), "native replay running; nonvoting identity");

    // Process signals stop serving/replay scheduling, not its input producers.
    // The runner drains served-confirmed obligations, joins native execution,
    // then stops/joins every producer before returning persistence authority.
    let checkpoint = live.run_joined(&pool, &mut workers);
    stop.store(true, Ordering::Release);
    drop(rpc);
    drop(stream);
    // The CRDS service outlives its readers, but it must also be joined before
    // clean publication. Its panic hook still fences the checkpoint below.
    drop(transport);
    let outcome = match checkpoint {
        Ok(checkpoint) if !fatal.load(Ordering::Acquire) => checkpoint
            .persist(&backend, &genesis, &extract_dir, CHECKPOINT_BYTES)
            .map_err(Into::into),
        Ok(_) => Err("worker panic fenced native checkpoint".into()),
        Err(error) => Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>),
    };
    if let Some(capture) = capture {
        let capture_healthy = capture.check().is_ok();
        let captured = capture.finish(outcome.is_ok() && capture_healthy);
        outcome?;
        captured?;
    } else {
        outcome?;
    }
    tracing::info!(
        bank_slot = backend.durable_slot(),
        "native store checkpoint persisted (clean exit)"
    );
    Ok(())
}
