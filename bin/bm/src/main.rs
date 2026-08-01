#[cfg(all(
    feature = "jemalloc",
    not(any(target_env = "msvc", target_os = "freebsd"))
))]
use jemallocator::Jemalloc;

#[cfg(all(
    feature = "jemalloc",
    not(any(target_env = "msvc", target_os = "freebsd"))
))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[cfg(test)]
mod boundary_test;
mod cli;
mod epoch_source;
mod leaders;
mod metrics;
mod tip;
mod vote_listener;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_replay::ports::{BlockId, BlockRef};
use bm_shred::{ShredStage, ShredWindow, WindowConfig};
use bm_snapshot::ManifestSeed;
use bm_store::{AccountView, AccountsStore};
use clap::Parser;
use crossbeam_channel::Receiver;
use epoch_source::{attach_epoch_source, authorized_voters_for_epoch, load_epoch_artifacts};

use solana_account::{Account, AccountSharedData};
use solana_clock::{Clock, Epoch, MAX_PROCESSING_AGE, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_leader_schedule::LeaderSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::sysvar;

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");
const REPLAY_MAX_HOT_ACCOUNTS: usize = 1_000_000;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoordinatorExit {
    Shutdown,
    CleanHalt,
}

#[derive(Debug, thiserror::Error)]
enum CoordinatorError {
    #[error("selected-block producer disconnected while coordinator was live")]
    SelectedDisconnected,
    #[error("selection acknowledgement receiver disconnected while coordinator was live")]
    AppliedDisconnected,
    #[error("coordinator processing failed: {0}")]
    Process(String),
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

// Replaying vote transactions makes `solana_vote_program::vote_state` log a
// multi-KB WARN per dropped lockout — expected noise for a no-consensus replay,
// but it dwarfs everything else (observed ~290 GB of log in ~2.5 h at
// RUST_LOG=info). Force that one target to `error` unless the operator has
// explicitly set a directive for it in RUST_LOG.
fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let vote_configured = std::env::var("RUST_LOG")
        .map(|v| v.contains("solana_vote_program"))
        .unwrap_or(false);
    if !vote_configured {
        filter = filter.add_directive(
            "solana_vote_program=error"
                .parse()
                .expect("static directive parses"),
        );
    }
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

// Plain sync entry. The substrate is thread-based — gossip, snapshot
// fetch/unpack, shred receivers, prefilter, sigverify, decode — all OS
// threads. No tokio anywhere in this binary; `solana-net-utils` sync
// helpers panic when called from inside a runtime.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    init_tracing();
    tracing::info!(
        allocator = if cfg!(all(
            feature = "jemalloc",
            not(any(target_env = "msvc", target_os = "freebsd"))
        )) {
            "jemalloc"
        } else {
            "system"
        },
        "memory allocator selected",
    );

    let cli::CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        snapshot_archives_dir,
        ledger_dir,
        snapshot_connect_timeout,
        snapshot_probe_timeout,
        snapshot_min_peer_kbps,
        ingress,
        jito_bind,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        shreds_dir,
        shred_ram_slots,
        shred_ram_bytes,
        identity_spill_bytes,
        repair,
        repair_port,
        repair_validators,
        replay_exec_threads,
        read_cache_bytes,
        checkpoint_interval_slots,
        leader_window_behind,
        leader_window_ahead,
        metrics_bind,
    } = cli::CliArgs::parse();

    // The TVU ingress source, resolved once and shared by the spool-phase and
    // steady-state shred stages. `turbine` binds + advertises; `jito` binds the
    // private loopback port the proxy forwards to and never advertises TVU.
    let tvu_ingress = match ingress {
        cli::Ingress::Turbine => bm_shred::TvuIngress::Turbine {
            port_range: tvu_port_range,
            num_sockets: tvu_num_sockets,
        },
        cli::Ingress::Jito => bm_shred::TvuIngress::Jito {
            bind_addr: jito_bind,
            num_sockets: tvu_num_sockets,
        },
    };
    let shred_ram_budget = ShredRamBudget::split_evenly(shred_ram_bytes);

    // Install the metrics recorder + /metrics server first so every phase is
    // observable from the start. Held in scope for the life of the process; its
    // Drop stops the HTTP thread. Register HELP/TYPE for every instrumented
    // crate after the recorder lands (descriptions before install are dropped).
    let _metrics = bm_metrics::install(metrics_bind)?;
    metrics::describe();
    bm_snapshot::metrics::describe();
    bm_shred::metrics::describe();
    bm_replay::metrics::describe();
    metrics::set_phase(metrics::Phase::Idle);
    // Zero every stage lane so the parallel-stage timeline shows all lanes from
    // t0 (spool/gossip overlap extract/base-index/store-open during bootstrap).
    metrics::init_stages();
    ::metrics::gauge!(metrics::SHRED_RAM_BUDGET_BYTES).set(shred_ram_budget.total as f64);
    ::metrics::gauge!(metrics::SHRED_WINDOW_RAM_BUDGET_BYTES).set(shred_ram_budget.window as f64);
    ::metrics::gauge!(metrics::IDENTITY_RAM_BUDGET_BYTES).set(shred_ram_budget.identity as f64);

    let extract_dir = ledger_dir.join("extracted");
    let shreds_dir = shreds_dir.unwrap_or_else(|| ledger_dir.join("shreds"));
    let repair_enabled = repair;

    // Held through probe, optional destructive bootstrap, and steady-state use.
    // AccountsStore's inner db lock cannot cover the fresh-bootstrap gap because
    // extraction replaces db/ after dropping the empty probe.
    let _store_lifecycle_lock = bm_snapshot::lock_store_lifecycle(&extract_dir)?;

    // Shared shutdown flag — created up front so the parallel-bootstrap spool
    // threads (started during the snapshot download) and the post-store replay
    // threads observe the same flag.
    let exit = Arc::new(AtomicBool::new(false));
    let fatal = Arc::new(AtomicBool::new(false));

    // ---- Phase 1: snapshot acquisition (reuse / unpack / fetch+unpack).
    //
    // Probe: if an existing store at extract_dir/db/ already has a non-zero
    // bank_slot, reuse it. AccountsStore::open creates an empty store on first
    // call, so we open + check + (maybe) drop before unpack reopens the same
    // path.
    tracing::info!("phase 1: snapshot acquisition");
    // The existence probe mmaps the base append-vecs on the reuse path (the
    // 2026-06-30 cold-start culprit, now parallelized) — mark + time it so that
    // formerly-silent window is visible. On a fresh start the dir is empty and
    // this is instant.
    metrics::set_phase(metrics::Phase::StoreOpen);
    metrics::set_stage(metrics::stage::STORE_OPEN, true);
    let probe_open = std::time::Instant::now();
    let probe = AccountsStore::open(&extract_dir.join("db"))?;
    metrics::set_stage(metrics::stage::STORE_OPEN, false);
    let (store, spool): (AccountsStore, Option<Spool>) = if probe.bank_slot() != 0 {
        ::metrics::gauge!(bm_snapshot::metrics::BASE_MMAP_MS)
            .set(probe_open.elapsed().as_millis() as f64);
        tracing::info!(
            bank_slot = probe.bank_slot(),
            accounts = probe.len(),
            reopen_ms = probe_open.elapsed().as_millis() as u64,
            "store populated; skipping gossip + download + unpack",
        );
        (probe, None)
    } else if let Some(archive_paths) = bm_snapshot::find_archive(&snapshot_archives_dir) {
        drop(probe);
        tracing::info!(
            archives = archive_paths.len(),
            "matching snapshot archive pair present; skipping gossip + download",
        );
        metrics::set_phase(metrics::Phase::Extract);
        (bm_snapshot::unpack(&archive_paths, &extract_dir)?, None)
    } else {
        drop(probe);
        metrics::set_phase(metrics::Phase::Gossip);
        // Gossip stays alive through the whole bootstrap (spool needs the
        // advertised socket); its lane is closed at hand-off.
        metrics::set_stage(metrics::stage::GOSSIP, true);
        tracing::info!(?entrypoints, "joining gossip for snapshot discovery");

        let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host)?;
        gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
        gossip_table.print_peers();

        metrics::set_phase(metrics::Phase::Discover);
        metrics::set_stage(metrics::stage::DISCOVER, true);
        let snapshot_pair = bm_snapshot::discover(&gossip_table, snapshot_probe_timeout)?;
        metrics::set_stage(metrics::stage::DISCOVER, false);

        let full_slot = snapshot_pair.full_slot;
        let full_hash = snapshot_pair.full_hash;
        let incremental_slot = snapshot_pair.incremental_slot;
        let incremental_hash = snapshot_pair.incremental_hash;

        metrics::set_phase(metrics::Phase::Extract);
        tracing::info!(
            full_slot,
            full_hash = %full_hash,
            incremental_slot,
            incremental_hash = %incremental_hash,
            "streaming snapshot extract (compressed archive never lands on disk)",
        );
        // Pipe the download straight into extract on its own thread: decode/
        // land/scatter overlap the download, the ~70 GB compressed archive
        // never touches the disk, and main is free to bootstrap the spool the
        // moment the full's bank manifest is captured mid-stream (it sits
        // before the huge accounts section in the tar).
        let (manifest_tx, manifest_rx) = crossbeam_channel::bounded(1);
        let fetcher = std::thread::Builder::new()
            .name("bmSnapFetch".into())
            .spawn({
                let extract_dir = extract_dir.clone();
                move || {
                    bm_snapshot::fetch_and_unpack(
                        snapshot_pair,
                        &extract_dir,
                        snapshot_connect_timeout,
                        snapshot_min_peer_kbps,
                        Some(manifest_tx),
                    )
                }
            })?;

        // Parallel bootstrap: keep gossip ALIVE (TVU reception needs the socket
        // advertised via live ContactInfo) and start spooling live turbine the
        // moment the manifest lands — its frozen epoch stakes supply BOTH the
        // shred-sigverify leader schedule and the tip-proxy stake weights, so
        // the slots produced *during* the download are already replayable when
        // the store lands. Zero RPC. This keeps the CRDS RSS growth the serial
        // path dodged by shutting gossip down here — an accepted cost: the
        // spool collapses the otherwise-multi-hour repair catch-up to a small
        // seed gap. A closed channel means the fetch failed before capturing a
        // manifest; fall through and surface the fetch error from the join.
        let spool = match manifest_rx.recv() {
            Ok((manifest_slot, manifest_blob)) => {
                metrics::set_phase(metrics::Phase::Spool);
                // Spool runs concurrently with extract → base-index →
                // store-open; its lane stays active (closed at hand-off) so
                // the overlap is visible.
                metrics::set_stage(metrics::stage::SPOOL, true);
                let seed =
                    bm_snapshot::manifest::parse_manifest_bytes(manifest_slot, &manifest_blob)?;
                Some(start_spool(
                    gossip_table,
                    incremental_slot,
                    &shreds_dir,
                    WindowConfig {
                        ram_slots: shred_ram_slots,
                        ..shred_ram_budget.window_config(identity_spill_bytes)
                    },
                    tvu_ingress,
                    tvu_recv_buffer_bytes,
                    &seed,
                    leader_window_behind,
                    leader_window_ahead,
                    exit.clone(),
                    fatal.clone(),
                )?)
            }
            Err(_) => None,
        };

        let store = fetcher
            .join()
            .map_err(|_| "snapshot fetch thread panicked")??;
        (store, spool)
    };

    let store = Arc::new(store);
    let bank_slot = store.bank_slot();
    tracing::info!(bank_slot, accounts = store.len(), "snapshot store ready",);

    // The store is up, so the download (if any) is complete — pin the progress
    // gauges at 100 (covers the reuse / local-archive paths where fetch never
    // ran), publish the landed bank slot, and advance the phase.
    ::metrics::gauge!(bm_snapshot::metrics::DOWNLOAD_PCT, "kind" => "full").set(100.0);
    ::metrics::gauge!(bm_snapshot::metrics::DOWNLOAD_PCT, "kind" => "incremental").set(100.0);
    metrics::set_bank_slot(bank_slot);
    metrics::set_phase(metrics::Phase::InitReplay);
    metrics::set_stage(metrics::stage::INIT_REPLAY, true);

    // ---- Phases 2+3: leader schedule + replay driver, extracted into
    // `init_replay` so the integrated boundary test's restart leg runs the
    // literal production restore seam (PROGRESS.md item 28). The manifest is
    // loaded here (not inside the seam) because only the disk parse differs
    // between production and the test's synthetic seed.
    let manifest_seed: ManifestSeed = bm_snapshot::load_manifest_seed(&extract_dir)
        .map_err(|error| format!("load required persisted store manifest: {error:#}"))?;
    let ReplayInit {
        mut driver,
        publisher,
        publication_service,
        clock,
        epoch_schedule,
        runtime_epoch_vote_stakes,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake,
    } = init_replay(
        &store,
        &extract_dir,
        &manifest_seed,
        bank_slot,
        read_cache_bytes,
        checkpoint_interval_slots,
        spool.as_ref().map(|spool| &spool.epoch_stake_catalog),
    )?;

    // ---- Phase 4/5: TVU ingest + replay hand-off.
    //
    // Network-fetch path: the spool is already running — gossip is alive and the
    // disk window is warm with the slots produced during the download. Retire the
    // window slider, re-install the phase-2 manifest schedule, re-anchor the
    // prefilter at the snapshot slot, harvest the collector's seed, and ADOPT the
    // running gossip tip proxy.
    // Otherwise (reuse / local archive) nothing overlapped the (absent) download:
    // connect gossip + start TVU cold, with an empty seed and no proxy yet.
    #[allow(clippy::type_complexity)]
    let (gossip_table, mut runtime, shred_window, readiness_rx, spool_tip_slot): (
        GossipTable,
        Phase5Runtime,
        ShredWindow,
        Receiver<()>,
        Option<Arc<AtomicU64>>,
    ) = match spool {
        Some(spool) => {
            metrics::set_phase(metrics::Phase::Handoff);
            // Hand-off closes the long-running concurrent lanes (spool +
            // gossip) and the init-replay lane.
            metrics::set_stage(metrics::stage::INIT_REPLAY, false);
            metrics::set_stage(metrics::stage::SPOOL, false);
            metrics::set_stage(metrics::stage::GOSSIP, false);
            metrics::set_stage(metrics::stage::HANDOFF, true);
            tracing::info!(
                snapshot_slot = spool.snapshot_slot,
                bank_slot,
                "phase 4/5: handing the warm spool off to replay",
            );
            // The spool is anchored at the DISCOVERY incremental slot, but the
            // store's bank slot comes from the FRESHER incremental re-resolved
            // after the full extracted — so bank_slot >= spool anchor is the
            // healthy norm (selection discards the covered lower seed slots for
            // free). Only warn on a real gap: bank_slot BELOW the spool anchor
            // would leave [bank_slot, anchor) uncovered by the live spool.
            if bank_slot < spool.snapshot_slot {
                tracing::warn!(
                    spool_root = spool.snapshot_slot,
                    bank_slot,
                    "store bank slot is BELOW the spool window root — \
                     [bank_slot, spool_root) is not live-covered and needs repair",
                );
            }
            // The proxy's live gossip tip, used to open the forward prefilter
            // window wide immediately at hand-off — the proxy has been running
            // since the manifest landed, so no live turbine is discarded.
            let spool_tip = spool.tip_slot.load(Ordering::Relaxed);
            // Retire the window slider so it stops sliding the prefilter — the
            // selection service owns the prefilter from here, tracking the tip via the
            // same adopted proxy (docs/design/continuous-spool-to-tip.md).
            spool.window_slider_stop.store(true, Ordering::Relaxed);
            let window_slider_join = spool.window_slider.join();
            window_slider_join.map_err(|error| {
                format!("spool window slider panicked during handoff: {error:?}")
            })?;

            let mut runtime = Phase5Runtime::new(exit.clone(), spool.stage);
            runtime.stage_mut().attach_thread(spool.tip_proxy);
            runtime
                .stage()
                .slot_pubkeys
                .install(slot_pubkeys, None)
                .map_err(|error| format!("install replay leader schedules at handoff: {error}"))?;
            runtime.stage().filter.set_root(bank_slot);
            runtime
                .stage()
                .filter
                .set_max_slot(forward_prefilter_max(spool_tip, bank_slot));

            // Hand the collector's seed (every slot the window completed during
            // the download) to identity-qualified selection.
            let seeded_slots = spool.window.complete_versions().len();
            metrics::set_seed_slots(seeded_slots as u64);
            tracing::info!(seeded_slots, "authoritative spool versions ready");

            (
                spool.gossip_table,
                runtime,
                spool.window,
                spool.readiness_rx,
                Some(spool.tip_slot),
            )
        }
        None => {
            tracing::info!("phase 4: re-joining gossip for TVU ingest");
            let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host)?;
            gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
            gossip_table.print_peers();

            tracing::info!("phase 5: starting TVU shred ingest");
            let shred_window = ShredWindow::open(
                &shreds_dir,
                WindowConfig {
                    ram_slots: shred_ram_slots,
                    ..shred_ram_budget.window_config(identity_spill_bytes)
                },
                bank_slot,
            )?;
            let (stage, decoded_rx) = bm_shred::spawn(
                &gossip_table,
                tvu_ingress,
                tvu_recv_buffer_bytes,
                shred_window.clone(),
                exit.clone(),
                fatal.clone(),
            )?;
            let runtime = Phase5Runtime::new(exit.clone(), stage);
            runtime
                .stage()
                .slot_pubkeys
                .install(slot_pubkeys, None)
                .map_err(|error| format!("install replay leader schedules: {error}"))?;
            runtime.stage().filter.set_root(bank_slot);
            runtime
                .stage()
                .filter
                .set_max_slot(forward_prefilter_max(0, bank_slot));
            // No spool on the reuse/local-archive path — selection's periodic
            // tip tracking widens the window once the gossip tip proxy warms.
            (gossip_table, runtime, shred_window, decoded_rx, None)
        }
    };

    tracing::info!(
        dir = %shreds_dir.display(),
        shred_ram_slots,
        shred_ram_bytes = shred_ram_budget.total,
        shred_window_ram_bytes = shred_ram_budget.window,
        identity_ram_bytes = shred_ram_budget.identity,
        repair_enabled,
        repair_validators = repair_validators.len(),
        advertised = %runtime.stage().advertised,
        sockets = tvu_num_sockets,
        "TVU shred ingest running; ctrl-c to stop",
    );

    // Gossip vote-tip proxy: the spool path ADOPTS the proxy running since the
    // manifest landed (same CRDS, same frozen stakes as
    // `driver.epoch_stake_weights()`; its atomic already holds a live tip, so
    // selection's forward-window tracking starts warm — no live-turbine discard
    // right after hand-off). The reuse/local-archive path starts it here cold.
    let tip_slot = match spool_tip_slot {
        Some(tip_slot) => tip_slot,
        None => {
            let tip_slot = Arc::new(AtomicU64::new(0));
            let handle = tip::spawn(
                Arc::clone(&*gossip_table),
                epoch_stake_catalog.clone(),
                tip_slot.clone(),
                exit.clone(),
            )?;
            runtime.stage_mut().attach_thread(handle);
            tip_slot
        }
    };

    // Set by selection/coordinator on a fatal divergence: unlike a raw process::exit,
    // it flips `exit` and returns so main drains workers. A bank-hash mismatch
    // refuses newer persistence; if its slot already reached a durable COW
    // generation, that generation is poisoned and future resume is refused.

    let selection_root = match store.checkpoint_slot() {
        Some(slot) => {
            let bytes = store
                .checkpoint_section(bm_replay::BLOCK_ID_CHECKPOINT_SECTION)
                .ok_or_else(|| format!("checkpoint slot {slot} has no Tower block ID section"))?;
            bm_replay::decode_block_ref(&bytes, slot)?
        }
        None => BlockRef {
            slot: bank_slot,
            id: BlockId::new(manifest_seed.block_id),
        },
    };
    if selection_root.slot != bank_slot {
        return Err(format!(
            "persisted block-ref slot {} does not match bank slot {bank_slot}",
            selection_root.slot
        )
        .into());
    }
    // A network spool starts at the discovery incremental slot, while the
    // extracted store may adopt a fresher incremental. Reclaim payloads covered
    // by that durable root before spill pressure can block the first child.
    shred_window
        .reanchor_root(selection_root)
        .map_err(|error| format!("re-anchor shred window at durable root: {error}"))?;
    let repair_view = bm_shred::selection::RepairView::default();
    let (verified_votes_tx, verified_votes_rx) =
        crossbeam_channel::bounded(VERIFIED_VOTE_BATCH_CAPACITY);
    let (selected_tx, selected_rx) = crossbeam_channel::bounded(1);
    let (applied_tx, applied_rx) = crossbeam_channel::bounded(1);

    let vote_listener = vote_listener::spawn(
        Arc::clone(&*gossip_table),
        epoch_stake_catalog.clone(),
        repair_view.clone(),
        verified_votes_tx,
        exit.clone(),
    )
    .map_err(|error| {
        mark_service_fatal(&exit, &fatal, "verified_vote_producer_spawn");
        format!("spawn verified-vote producer: {error}")
    })?;
    runtime.attach_vote_listener(vote_listener);

    // Wire the epoch-advance source so replay crosses epoch boundaries instead
    // of clean-halting: at a boundary the driver recomputes feature set / stakes /
    // leaders from the manifest's frozen `versioned_epoch_stakes` (N+1) and this
    // source extends the shred-sigverify schedule. Epochs beyond N+1 aren't in the
    // manifest, so the driver still clean-halts there until the store-recompute
    // (multi-epoch) lands.
    // Captured before the map moves into the epoch source: the full-map legacy
    // weights that verify a pre-catalog (v1) oracle checkpoint on warm resume.
    let legacy_stake_weights = legacy_oracle_stake_weights(
        &runtime_epoch_vote_stakes,
        clock.epoch,
        total_effective_stake,
    );
    attach_epoch_source(
        &mut driver,
        runtime_epoch_vote_stakes,
        &restored_epoch_artifacts,
        &extract_dir,
        epoch_schedule.clone(),
        epoch_stake_catalog.clone(),
        runtime.stage().slot_pubkeys.clone(),
    )?;

    // Required services are held as typed handles by Phase5Runtime. The main
    // loop observes clean premature return, typed error, and panic separately.
    runtime.start_publisher(publisher, publication_service)?;
    let publisher = runtime.publisher_controller();
    let hooks_store = store.clone();
    let checkpoint_slot = store.checkpoint_slot();
    let oracle_checkpoint = store.checkpoint_section("bank_hash_oracle_v2");
    let health_store = store.clone();
    let health_publisher = publisher.clone();
    let coordinator = bm_replay::ReplayCoordinator::new(
        driver,
        selection_root,
        replay_exec_threads,
        legacy_stake_weights,
        bm_replay::CoordinatorHooks {
            checkpoint_slot,
            oracle_checkpoint,
            accept_checkpoint: {
                let publisher = publisher.clone();
                Arc::new(move |slot, checkpoint| {
                    publisher
                        .observe_checkpoint(slot, checkpoint)
                        .map_err(|error| error.to_string())
                })
            },
            record_mismatch: Arc::new(move |slot, computed, cluster| {
                hooks_store
                    .record_bank_hash_mismatch(slot, computed.to_bytes(), cluster.to_bytes())
                    .map_err(|error| error.to_string())
            }),
            health: Arc::new(move || {
                let delta = health_store.delta_stats();
                let metrics = health_store.metrics_snapshot();
                bm_replay::StoreHealth {
                    durable_slot: health_store.durable_slot(),
                    logical_accounts: health_store.dirty_suffix_accounts(),
                    dirty_suffix_bytes: health_store.dirty_suffix_bytes(),
                    publication_backlog: health_publisher.pending(),
                    publication_failed: health_publisher.check_failure().is_err(),
                    delta_segments: delta.segments,
                    delta_alive_bytes: delta.alive_bytes,
                    delta_capacity_bytes: delta.capacity_bytes,
                    delta_occupied_slot_bytes: delta.occupied_slot_bytes,
                    delta_pending_free_bytes: delta.pending_free_bytes,
                    delta_allocations: delta.allocations,
                    delta_reused: delta.reused,
                    delta_read_retries: delta.read_retries,
                    disk_available_bytes: delta.disk_available_bytes,
                    get_hot: metrics.get_hot,
                    get_base: metrics.get_base,
                    cache_hit: metrics.cache_hit,
                    cache_miss: metrics.cache_miss,
                    cache_evicts: metrics.cache_evicts,
                    cache_seed: metrics.cache_seed,
                    slots_committed: metrics.slots_committed,
                    accounts_written: metrics.accounts_written,
                    commit_ns: metrics.commit_ns,
                }
            }),
        },
    )
    .map_err(|error| {
        mark_service_fatal(&exit, &fatal, "coordinator_init");
        format!("initialize replay coordinator: {error}")
    })?;
    let coordinator_exit = exit.clone();
    let coordinator_thread = std::thread::Builder::new()
        .name("bmReplayCoord".into())
        .spawn(move || {
            let mut coordinator = coordinator;
            while !coordinator_exit.load(Ordering::Acquire) {
                let block = match selected_rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(block) => block,
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                        if !coordinator_exit.load(Ordering::Acquire) {
                            return Err(CoordinatorError::SelectedDisconnected);
                        }
                        return Ok(CoordinatorExit::Shutdown);
                    }
                };
                match coordinator.process(block) {
                    Ok(bm_replay::CoordinatorOutcome::Applied(ack)) => {
                        if applied_tx.send(ack).is_err() {
                            if coordinator_exit.load(Ordering::Acquire) {
                                return Ok(CoordinatorExit::Shutdown);
                            }
                            return Err(CoordinatorError::AppliedDisconnected);
                        }
                    }
                    Ok(bm_replay::CoordinatorOutcome::CleanHalt { slot, epoch }) => {
                        tracing::warn!(slot, epoch, "clean replay boundary halt");
                        coordinator_exit.store(true, Ordering::Release);
                        return Ok(CoordinatorExit::CleanHalt);
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay coordinator failed");
                        return Err(CoordinatorError::Process(error));
                    }
                }
            }
            Ok(CoordinatorExit::Shutdown)
        })
        .map_err(|error| {
            mark_service_fatal(&exit, &fatal, "coordinator_spawn");
            format!("spawn replay coordinator: {error}")
        })?;
    runtime.attach_coordinator(coordinator_thread);

    let selection = bm_shred::selection::SelectionService::new(
        selection_root,
        shred_window.clone(),
        runtime.stage().filter.clone(),
        epoch_stake_catalog.clone(),
        repair_view.clone(),
        tip_slot,
        SELECTED_BLOCK_RETAINED_BYTES,
    )
    .map_err(|error| {
        mark_service_fatal(&exit, &fatal, "selection_init");
        format!("initialize selection: {error}")
    })?;
    let selection_exit = exit.clone();
    let selection_thread = std::thread::Builder::new()
        .name("bmShredSelect".into())
        .spawn(move || {
            selection
                .run(
                    bm_shred::selection::SelectionPorts {
                        readiness: readiness_rx,
                        verified_votes: verified_votes_rx,
                        selected: selected_tx,
                        applied: applied_rx,
                    },
                    selection_exit,
                )
                .map_err(Box::new)
        })
        .map_err(|error| {
            mark_service_fatal(&exit, &fatal, "selection_spawn");
            format!("spawn selection: {error}")
        })?;
    runtime.attach_selection(selection_thread);
    metrics::set_phase(metrics::Phase::Replay);
    // Close any still-open bootstrap lanes (covers the reuse/local path, which
    // never hits the hand-off branch) and open the replay lane.
    metrics::set_stage(metrics::stage::INIT_REPLAY, false);
    metrics::set_stage(metrics::stage::HANDOFF, false);
    metrics::set_stage(metrics::stage::REPLAY, true);
    // Steady-state repair for the catch-up + live phase — the ONLY repair bm runs.
    // Fork-choice-driven, it fills the residual FEC-unrecoverable holes behind the
    // live turbine edge as replay drains the [frontier, tip] gap. There is no
    // bootstrap-phase repair: the [S, tip] interior is un-repairable during the
    // download (docs/design/continuous-spool-to-tip.md).
    if repair_enabled {
        let cluster_info = Arc::clone(&*gossip_table);
        let repair_thread = bm_shred::repair::spawn(
            bm_shred::repair::RepairConfig::steady_state(repair_port, repair_validators),
            cluster_info,
            identity.clone(),
            shred_window.clone(),
            runtime.stage().slot_pubkeys.clone(),
            runtime.stage().repair_insert_sender(),
            repair_view.clone(),
            exit.clone(),
        )?;
        runtime.stage_mut().attach_thread(repair_thread);
    }

    // ---- Block until ctrl-c or an orderly/fatal replay halt.
    let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>();
    ctrlc::set_handler(move || {
        let _ = shutdown_tx.send(());
    })
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        format!("install ctrl-c handler: {e}").into()
    })?;
    // Wake on ctrl-c OR a required service flipping `exit` on a fatal divergence — polling
    // `exit` so a fatal halt routes through THIS graceful shutdown (drain flush
    // worker + persist) instead of a raw process::exit that would discard the
    // run's replay progress.
    let mut flush_failed_during_run = false;
    loop {
        match shutdown_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(()) => {
                tracing::info!("ctrl-c received, shutting down");
                break;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(result) = runtime.join_finished_publisher() {
                    ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "overlay").set(1.0);
                    match result {
                        Ok(reason) => {
                            tracing::error!(?reason, "store publisher exited prematurely")
                        }
                        Err(error) => tracing::error!(%error, "store publisher failed"),
                    }
                    flush_failed_during_run = true;
                    break;
                }
                if let Err(error) = publisher.check_failure() {
                    ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "overlay").set(1.0);
                    tracing::error!(%error, "replay flush worker failed; shutting down");
                    flush_failed_during_run = true;
                    break;
                }
                if runtime.supervise_required(&fatal) {
                    break;
                }
                if exit.load(Ordering::Relaxed) {
                    // A required service flipped `exit`. `fatal` distinguishes a divergence
                    // (exit non-zero below) from a clean scope-limit stop like the
                    // epoch boundary (persist + exit zero).
                    if fatal.load(Ordering::Relaxed) {
                        tracing::warn!(
                            "fatal replay halt — shutting down to persist last valid slot"
                        );
                    } else {
                        tracing::info!(
                            "replay halt (clean) — shutting down to persist last valid slot"
                        );
                    }
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                tracing::warn!("shutdown channel disconnected, shutting down");
                break;
            }
        }
    }

    exit.store(true, Ordering::Relaxed);
    // Order matters for resume determinism. The replay coordinator owns the
    // driver and thus the last `Arc<OverlayStore>` (main dropped its clone
    // above). The coordinator only exits on a fully-sealed slot boundary, so when
    // it returns the driver drops, dropping the flush-channel sender; the flush
    // worker then drains every queued (already-sealed) slot — including the
    // latest — into the in-RAM delta before its `recv` reports disconnect. Only
    // after the worker has drained do we `persist_on_shutdown` to publish the
    // final synced, checksummed state envelope, so a clean restart resumes from
    // the latest slot.
    let mut shutdown_failed = flush_failed_during_run;
    // Required services stop before the shred producers and publisher. Any
    // typed error or panic discovered only during shutdown is still fatal.
    if runtime.join_required(&fatal) {
        shutdown_failed = true;
    }
    runtime.join_stage();
    if let Err(e) = runtime.shutdown_publisher() {
        ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "overlay").set(1.0);
        tracing::error!(%e, "replay flush worker failed");
        shutdown_failed = true;
    }
    runtime.finish();
    if !shutdown_failed {
        tracing::info!(
            bank_slot = store.bank_slot(),
            "store checkpoint persisted (clean exit)"
        );
    }
    gossip_table.shutdown();

    // Fidelity discipline: any replay divergence or storage failure exits
    // non-zero. A mismatch intentionally makes `persist_on_shutdown` fail; the
    // last pre-mismatch generation remains recoverable, or is poison-refused if
    // it already contains the mismatched slot.
    if fatal.load(Ordering::Relaxed) || shutdown_failed {
        tracing::error!(
            bank_slot = store.bank_slot(),
            replay_fatal = fatal.load(Ordering::Relaxed),
            shutdown_failed,
            "fatal replay/store halt — exiting non-zero"
        );
        std::process::exit(1);
    }

    Ok(())
}

/// Live TVU spool started during the snapshot download (network-fetch path
/// only). Carries the gossip table (kept alive so the bound TVU socket stays
/// advertised), the running shred stage + warm disk window, the decode receiver
/// for the replay hand-off, the gossip vote-tip proxy (spawned here, ADOPTED by
/// phase 5 — it runs on the global exit flag), and the spool-phase-only window
/// slider (prefilter tracks the gossip tip), whose dedicated stop flag lets the
/// hand-off retire it without touching the global exit.
struct Spool {
    gossip_table: GossipTable,
    stage: ShredStage,
    window: ShredWindow,
    readiness_rx: Receiver<()>,
    window_slider: JoinHandle<()>,
    window_slider_stop: Arc<AtomicBool>,
    /// The gossip vote-tip proxy + its live tip estimate. Handed to phase 5 at
    /// hand-off (same thread keeps publishing into the same atomic), so the
    /// selection's forward window opens wide immediately — no re-warm, no discard.
    tip_proxy: JoinHandle<()>,
    tip_slot: Arc<AtomicU64>,
    epoch_stake_catalog: bm_epoch::EpochStakeCatalog,
    snapshot_slot: Slot,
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
    fatal: Arc<AtomicBool>,
) -> Result<Spool, Box<dyn std::error::Error + Send + Sync>> {
    let window = ShredWindow::open(shreds_dir, window_config, snapshot_slot)?;
    let (stage, readiness_rx) = bm_shred::spawn(
        &gossip_table,
        tvu_ingress,
        tvu_recv_buffer_bytes,
        window.clone(),
        exit.clone(),
        fatal,
    )?;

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
    let epoch_stake_catalog = epoch_stake_catalog(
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
            leaders::build_from_epoch_stakes(epoch, slots_per_epoch, vote_stakes)?;
        let start = epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        merged.extend(leaders::slot_pubkeys_for_range(
            &schedule,
            &epoch_schedule,
            epoch,
            start,
            end,
        ));
    }

    // Gossip vote-tip proxy — the only tip source (no RPC). Weighted by the
    // snapshot epoch's frozen stakes, exactly what phase 5 would seed it with
    // (`driver.epoch_stake_weights()` reads the same manifest stakes). Spawned
    // on the global exit flag: phase 5 adopts it at hand-off.
    let tip_slot = Arc::new(AtomicU64::new(0));
    let tip_proxy = tip::spawn(
        Arc::clone(&*gossip_table),
        epoch_stake_catalog.clone(),
        tip_slot.clone(),
        exit.clone(),
    )?;

    // Anchor the prefilter at the live tip. CRDS has been accumulating votes
    // since gossip connect, so the proxy's first poll normally lands an
    // estimate in seconds; no estimate within SPOOL_TIP_WAIT is a hard error
    // (spooling blind would drop everything anyway).
    let wait_start = std::time::Instant::now();
    let tip = loop {
        let tip = tip_slot.load(Ordering::Relaxed);
        if tip != 0 {
            break tip;
        }
        if exit.load(Ordering::Relaxed) {
            return Err("shutdown requested while waiting for the gossip tip".into());
        }
        if wait_start.elapsed() > SPOOL_TIP_WAIT {
            return Err(format!(
                "no gossip vote-tip estimate within {SPOOL_TIP_WAIT:?} — \
                 cannot anchor the spool prefilter",
            )
            .into());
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

    // Window slider keeps the prefilter band tracking the tip for the duration
    // of the download (selection owns the window after hand-off). Leaders never
    // refresh — the installed map already spans the manifest's epochs.
    // Dedicated stop flag so the hand-off can retire it before selection
    // re-anchors the prefilter at S.
    let window_slider_stop = Arc::new(AtomicBool::new(false));
    let window_slider = {
        let filter = stage.filter.clone();
        let tip_slot = tip_slot.clone();
        let stop = window_slider_stop.clone();
        std::thread::Builder::new()
            .name("bmSpoolWindow".into())
            .spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(SPOOL_WINDOW_SLIDE_INTERVAL);
                    let tip = tip_slot.load(Ordering::Relaxed);
                    filter.set_root(tip.saturating_sub(leader_window_behind));
                    filter.set_max_slot(tip.saturating_add(leader_window_ahead));
                }
            })?
    };

    Ok(Spool {
        gossip_table,
        stage,
        window,
        readiness_rx,
        window_slider,
        window_slider_stop,
        tip_proxy,
        tip_slot,
        epoch_stake_catalog,
        snapshot_slot,
    })
}

/// Everything `run` (and the integrated boundary test) needs back from the
/// phase-2/3 initialization seam.
struct ReplayInit {
    driver: bm_replay::ReplayDriver<AccountsStore, bm_svm::SvmExecutor>,
    publisher: bm_store::PublicationController,
    publication_service: bm_store::PublicationService,
    clock: Clock,
    epoch_schedule: EpochSchedule,
    runtime_epoch_vote_stakes: epoch_source::EpochVoteStakes,
    restored_epoch_artifacts: std::collections::BTreeMap<Epoch, epoch_source::EpochArtifact>,
    slot_pubkeys: bm_shred::SlotPubkeys,
    epoch_stake_catalog: bm_epoch::EpochStakeCatalog,
    total_effective_stake: u64,
}

struct HostedPublisher {
    controller: Arc<bm_store::PublicationController>,
    thread: Option<JoinHandle<Result<bm_store::PublisherExit, bm_store::PublisherError>>>,
}

/// Main-owned transactional host for Phase 5. Field handles are installed
/// immediately after each successful spawn. Rollback and normal shutdown share
/// the same dependency order: stop producers, join required services, join shred/attached
/// producers (including repair), then close/join the publisher so clean
/// persistence cannot race live replay.
struct Phase5Runtime {
    exit: Arc<AtomicBool>,
    stage: Option<ShredStage>,
    coordinator: Option<JoinHandle<Result<CoordinatorExit, CoordinatorError>>>,
    selection: Option<
        JoinHandle<
            Result<bm_shred::selection::SelectionExit, Box<bm_shred::selection::SelectionError>>,
        >,
    >,
    vote_listener: Option<
        JoinHandle<Result<vote_listener::VoteListenerExit, vote_listener::VoteListenerError>>,
    >,
    publisher: Option<HostedPublisher>,
    finished: bool,
}

impl Phase5Runtime {
    fn new(exit: Arc<AtomicBool>, stage: ShredStage) -> Self {
        Self {
            exit,
            stage: Some(stage),
            coordinator: None,
            selection: None,
            vote_listener: None,
            publisher: None,
            finished: false,
        }
    }

    fn stage(&self) -> &ShredStage {
        self.stage.as_ref().expect("Phase 5 shred stage is live")
    }

    fn stage_mut(&mut self) -> &mut ShredStage {
        self.stage.as_mut().expect("Phase 5 shred stage is live")
    }

    fn start_publisher(
        &mut self,
        controller: bm_store::PublicationController,
        service: bm_store::PublicationService,
    ) -> std::io::Result<()> {
        let publisher = HostedPublisher::start(controller, service)?;
        self.publisher = Some(publisher);
        Ok(())
    }

    fn publisher_controller(&self) -> Arc<bm_store::PublicationController> {
        self.publisher
            .as_ref()
            .expect("Phase 5 publisher is live")
            .controller()
    }

    fn attach_coordinator(
        &mut self,
        coordinator: JoinHandle<Result<CoordinatorExit, CoordinatorError>>,
    ) {
        assert!(
            self.coordinator.replace(coordinator).is_none(),
            "coordinator attached twice"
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
        vote_listener: JoinHandle<
            Result<vote_listener::VoteListenerExit, vote_listener::VoteListenerError>,
        >,
    ) {
        assert!(
            self.vote_listener.replace(vote_listener).is_none(),
            "vote listener attached twice"
        );
    }

    fn join_finished_publisher(&mut self) -> Option<Result<bm_store::PublisherExit, String>> {
        self.publisher.as_mut()?.join_finished()
    }

    fn supervise_required(&mut self, fatal: &AtomicBool) -> bool {
        if self
            .coordinator
            .as_ref()
            .is_some_and(JoinHandle::is_finished)
        {
            let result = self
                .coordinator
                .take()
                .expect("finished coordinator has a handle")
                .join();
            return classify_coordinator_exit(result, &self.exit, fatal);
        }
        if self.selection.as_ref().is_some_and(JoinHandle::is_finished) {
            let result = self
                .selection
                .take()
                .expect("finished selection has a handle")
                .join();
            return classify_selection_exit(result, &self.exit, fatal);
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
            return classify_vote_listener_exit(result, &self.exit, fatal);
        }
        false
    }

    fn join_required(&mut self, fatal: &AtomicBool) -> bool {
        let mut failed = false;
        if let Some(coordinator) = self.coordinator.take() {
            failed |= classify_coordinator_exit(coordinator.join(), &self.exit, fatal);
        }
        if let Some(selection) = self.selection.take() {
            failed |= classify_selection_exit(selection.join(), &self.exit, fatal);
        }
        if let Some(vote_listener) = self.vote_listener.take() {
            failed |= classify_vote_listener_exit(vote_listener.join(), &self.exit, fatal);
        }
        failed
    }

    fn join_stage(&mut self) {
        if let Some(stage) = self.stage.take() {
            stage.join();
        }
    }

    fn shutdown_publisher(&mut self) -> Result<bm_store::PublisherExit, String> {
        match self.publisher.as_mut() {
            Some(publisher) => publisher.shutdown(),
            None => Ok(bm_store::PublisherExit::Shutdown),
        }
    }

    fn finish(&mut self) {
        self.finished = true;
    }

    fn rollback(&mut self) {
        self.exit.store(true, Ordering::Release);
        let rollback_fatal = AtomicBool::new(false);
        self.join_required(&rollback_fatal);
        self.join_stage();
        if let Err(error) = self.shutdown_publisher() {
            tracing::error!(%error, "publisher failed during Phase 5 startup rollback");
        }
        self.finished = true;
    }
}

fn mark_service_fatal(exit: &AtomicBool, fatal: &AtomicBool, reason: &'static str) {
    ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => reason).set(1.0);
    fatal.store(true, Ordering::Release);
    exit.store(true, Ordering::Release);
}

fn classify_coordinator_exit(
    result: std::thread::Result<Result<CoordinatorExit, CoordinatorError>>,
    exit: &AtomicBool,
    fatal: &AtomicBool,
) -> bool {
    match result {
        Ok(Ok(CoordinatorExit::CleanHalt)) => false,
        Ok(Ok(CoordinatorExit::Shutdown)) if exit.load(Ordering::Acquire) => false,
        Ok(Ok(CoordinatorExit::Shutdown)) => {
            tracing::error!("replay coordinator returned prematurely");
            mark_service_fatal(exit, fatal, "coordinator_premature_return");
            true
        }
        Ok(Err(error)) => {
            let reason = match error {
                CoordinatorError::SelectedDisconnected => "selection_coordinator_link_disconnected",
                CoordinatorError::AppliedDisconnected => {
                    "coordinator_selection_ack_link_disconnected"
                }
                CoordinatorError::Process(_) => "coordinator_error",
            };
            tracing::error!(%error, "replay coordinator required service failed");
            mark_service_fatal(exit, fatal, reason);
            true
        }
        Err(panic) => {
            tracing::error!(?panic, "replay coordinator required service panicked");
            mark_service_fatal(exit, fatal, "coordinator_panic");
            true
        }
    }
}

fn classify_selection_exit(
    result: std::thread::Result<
        Result<bm_shred::selection::SelectionExit, Box<bm_shred::selection::SelectionError>>,
    >,
    exit: &AtomicBool,
    fatal: &AtomicBool,
) -> bool {
    match result {
        Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)) if exit.load(Ordering::Acquire) => {
            false
        }
        Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)) => {
            tracing::error!("selection required service returned prematurely");
            mark_service_fatal(exit, fatal, "selection_premature_return");
            true
        }
        Ok(Err(error)) => {
            use bm_shred::selection::SelectionError;
            let reason = match error.as_ref() {
                SelectionError::SelectedDisconnected => "selection_coordinator_link_disconnected",
                SelectionError::AckDisconnected => "coordinator_selection_ack_link_disconnected",
                SelectionError::VoteDisconnected => "verified_vote_selection_link_disconnected",
                SelectionError::ReadinessDisconnected => "readiness_selection_link_disconnected",
                _ => "selection_error",
            };
            tracing::error!(%error, "selection required service failed");
            mark_service_fatal(exit, fatal, reason);
            true
        }
        Err(panic) => {
            tracing::error!(?panic, "selection required service panicked");
            mark_service_fatal(exit, fatal, "selection_panic");
            true
        }
    }
}

fn classify_vote_listener_exit(
    result: std::thread::Result<
        Result<vote_listener::VoteListenerExit, vote_listener::VoteListenerError>,
    >,
    exit: &AtomicBool,
    fatal: &AtomicBool,
) -> bool {
    match result {
        Ok(Ok(vote_listener::VoteListenerExit::Shutdown)) if exit.load(Ordering::Acquire) => false,
        Ok(Ok(vote_listener::VoteListenerExit::Shutdown)) => {
            tracing::error!("verified-vote producer returned prematurely");
            mark_service_fatal(exit, fatal, "verified_vote_producer_premature_return");
            true
        }
        Ok(Err(error)) => {
            tracing::error!(%error, "verified-vote producer required service failed");
            mark_service_fatal(exit, fatal, "verified_vote_selection_link_disconnected");
            true
        }
        Err(panic) => {
            tracing::error!(?panic, "verified-vote producer required service panicked");
            mark_service_fatal(exit, fatal, "verified_vote_producer_panic");
            true
        }
    }
}

#[cfg(test)]
mod service_supervision_tests {
    use super::*;

    #[test]
    fn premature_selection_return_is_fatal() {
        let exit = AtomicBool::new(false);
        let fatal = AtomicBool::new(false);
        assert!(classify_selection_exit(
            Ok(Ok(bm_shred::selection::SelectionExit::Shutdown)),
            &exit,
            &fatal,
        ));
        assert!(exit.load(Ordering::Acquire));
        assert!(fatal.load(Ordering::Acquire));
    }

    #[test]
    fn typed_selection_link_error_is_fatal() {
        let exit = AtomicBool::new(false);
        let fatal = AtomicBool::new(false);
        assert!(classify_selection_exit(
            Ok(Err(Box::new(
                bm_shred::selection::SelectionError::ReadinessDisconnected,
            ))),
            &exit,
            &fatal,
        ));
        assert!(exit.load(Ordering::Acquire));
        assert!(fatal.load(Ordering::Acquire));
    }

    #[test]
    fn coordinator_panic_is_fatal() {
        let handle = std::thread::spawn(|| -> Result<CoordinatorExit, CoordinatorError> {
            panic!("coordinator test panic")
        });
        let exit = AtomicBool::new(false);
        let fatal = AtomicBool::new(false);
        assert!(classify_coordinator_exit(handle.join(), &exit, &fatal));
        assert!(exit.load(Ordering::Acquire));
        assert!(fatal.load(Ordering::Acquire));
    }
}

impl Drop for Phase5Runtime {
    fn drop(&mut self) {
        if !self.finished {
            self.rollback();
        }
    }
}

impl HostedPublisher {
    fn start(
        controller: bm_store::PublicationController,
        service: bm_store::PublicationService,
    ) -> std::io::Result<Self> {
        let controller = Arc::new(controller);
        let thread = match std::thread::Builder::new()
            .name("bmStorePublish".into())
            .spawn(move || service.run())
        {
            Ok(thread) => thread,
            Err(error) => {
                controller.close();
                return Err(error);
            }
        };
        Ok(Self {
            controller,
            thread: Some(thread),
        })
    }

    fn controller(&self) -> Arc<bm_store::PublicationController> {
        self.controller.clone()
    }

    fn is_finished(&self) -> bool {
        self.thread.as_ref().is_some_and(JoinHandle::is_finished)
    }

    fn join_finished(&mut self) -> Option<Result<bm_store::PublisherExit, String>> {
        if !self.is_finished() {
            return None;
        }
        Some(join_publisher(
            self.thread.take().expect("finished publisher has a handle"),
        ))
    }

    fn shutdown(&mut self) -> Result<bm_store::PublisherExit, String> {
        self.controller.close();
        match self.thread.take() {
            Some(thread) => join_publisher(thread),
            None => Ok(bm_store::PublisherExit::Shutdown),
        }
    }
}

impl Drop for HostedPublisher {
    fn drop(&mut self) {
        // A bare host-handle drop cannot prove replay producers have stopped.
        // Never let this safety net publish a clean generation; Phase5Runtime's
        // ordered shutdown is the sole clean-persistence control path.
        self.controller.abort();
        if let Some(thread) = self.thread.take() {
            let _ = join_publisher(thread);
        }
    }
}

fn join_publisher(
    thread: JoinHandle<Result<bm_store::PublisherExit, bm_store::PublisherError>>,
) -> Result<bm_store::PublisherExit, String> {
    thread
        .join()
        .map_err(|_| "publisher host panicked outside its run boundary".to_string())?
        .map_err(|error| error.to_string())
}

/// Phases 2+3 verbatim: leader schedule from the persisted manifest (+ restored
/// generated-epoch artifacts), the shared epoch-stake catalog, the driver-seed
/// decision (mandatory RESUME on any persisted checkpoint), the stake-cache
/// restore with its sidecar/section consistency refusals, and driver
/// construction. One function so a production start, a warm resume, and the
/// integrated boundary test's restart leg cannot diverge.
fn init_replay(
    store: &Arc<AccountsStore>,
    extract_dir: &std::path::Path,
    manifest_seed: &ManifestSeed,
    bank_slot: Slot,
    read_cache_bytes: usize,
    checkpoint_interval_slots: u64,
    spool_catalog: Option<&bm_epoch::EpochStakeCatalog>,
) -> Result<ReplayInit, Box<dyn std::error::Error + Send + Sync>> {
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
    let restored_epoch_artifacts = load_epoch_artifacts(store, extract_dir, clock.epoch)?;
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
            authorized_voters_for_epoch(artifact.epoch, &artifact.vote_stakes)?,
        );
        runtime_epoch_vote_stakes.insert(artifact.epoch, artifact.vote_stakes.clone());
    }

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
    let mut slot_pubkeys = leaders::slot_pubkeys_for_range(
        &schedule,
        &epoch_schedule,
        clock.epoch,
        bank_slot,
        epoch_end,
    );
    // Full (identity + vote address) per-slot leaders for the replay fee path
    // (SIMD-0232 needs the leader's vote address); same schedules, same range.
    let mut slot_leaders = leaders::slot_leaders_for_range(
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
        let (schedule, _) = leaders::build_from_epoch_stakes(
            epoch,
            slots_per_epoch,
            &runtime_epoch_vote_stakes[&epoch],
        )?;
        let start = epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        slot_pubkeys.extend(leaders::slot_pubkeys_for_range(
            &schedule,
            &epoch_schedule,
            epoch,
            start,
            end,
        ));
        slot_leaders.extend(leaders::slot_leaders_for_range(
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
    let leaders: Arc<HashMap<Slot, solana_leader_schedule::SlotLeader>> = Arc::new(slot_leaders);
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
        let (accounts_lt_hash_bytes, bank_hashes_bytes, recent_blockhashes_bytes, running_state) =
            resolve_resume_checkpoint(store, resume_slot)?;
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
            inflation: match store.checkpoint_section(bm_replay::INFLATION_CHECKPOINT_SECTION) {
                Some(blob) => bincode::deserialize(&blob).map_err(|error| {
                    format!(
                        "corrupt {} checkpoint section: {error}",
                        bm_replay::INFLATION_CHECKPOINT_SECTION
                    )
                })?,
                None => manifest_inflation(manifest_seed),
            },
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
    let stakes_checkpoint = store.checkpoint_section(bm_replay::STAKES_CHECKPOINT_SECTION);
    if stakes_cache.is_none() && stakes_checkpoint.is_some() {
        return Err(format!(
            "checkpoint contains {} but the required stake-capture sidecar is absent",
            bm_replay::STAKES_CHECKPOINT_SECTION,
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
    if stakes_cache.is_some() && store.checkpoint_slot().is_some() && stakes_checkpoint.is_none() {
        return Err(format!(
            "store carries a stake-capture sidecar and a resume checkpoint at slot {bank_slot}, \
             but the checkpoint lacks the required {} section — refusing the resume (re-extract \
             to recover)",
            bm_replay::STAKES_CHECKPOINT_SECTION,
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

    Ok(ReplayInit {
        driver,
        publisher,
        publication_service,
        clock,
        epoch_schedule,
        runtime_epoch_vote_stakes,
        restored_epoch_artifacts,
        slot_pubkeys,
        epoch_stake_catalog,
        total_effective_stake: stats.total_effective_stake,
    })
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
) -> Result<Option<Arc<bm_replay::ReplayStakesCache>>, String> {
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

    let seed = bm_replay::ReplayStakesSeed {
        vote_accounts: manifest.live_stakes.vote_accounts.clone(),
        stake_delegations: manifest.live_stakes.stake_delegations.clone(),
        unused: manifest.live_stakes.unused,
        epoch: manifest.live_stakes.epoch,
        stake_history: manifest.live_stakes.stake_history.clone(),
    };
    let load_error = Mutex::new(None::<String>);
    let capture_fallbacks = AtomicU64::new(0);
    let cache = bm_replay::ReplayStakesCache::from_seed(seed, |pubkey| {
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
        let context = bm_epoch::EpochStakeContext::new(epoch, records)
            .map_err(|error| format!("invalid manifest epoch stakes for epoch {epoch}: {error}"))?;
        catalog
            .publish(context)
            .map_err(|error| format!("publish manifest epoch stakes for epoch {epoch}: {error}"))?;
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
) -> Result<(LeaderSchedule, leaders::LeaderScheduleStats), Box<dyn std::error::Error + Send + Sync>>
{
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
    Ok(leaders::build_from_epoch_stakes(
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
