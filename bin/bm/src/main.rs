mod cli;
mod leaders;
mod metrics;
mod tip;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_shred::{ForkChoice, ShredStage, ShredWindow, SlotComplete};
use bm_snapshot::{AccountsStore, ManifestSeed};
use clap::Parser;
use crossbeam_channel::Receiver;
use solana_account::{Account, AccountSharedData};
use solana_clock::{Clock, MAX_PROCESSING_AGE, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_leader_schedule::LeaderSchedule;
use solana_net_utils::PortRange;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::{stake, vote};

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");
const REPLAY_MAX_HOT_ACCOUNTS: usize = 1_000_000;

/// Per-request RPC timeout for the spool-phase leader bootstrap.
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
/// Keep at most this many reachable RPC endpoints after the startup probe.
const RPC_REACHABLE_KEEP: usize = 16;
/// Parallel workers for the RPC reachability probe.
const RPC_PROBE_WORKERS: usize = 16;
/// Default full-RPC endpoint when `--rpc-peers` is unset. Must serve
/// `getSlotLeaders` (full RPC API) — gossip-discovered validators do not.
const DEFAULT_RPC: &str = "https://api.mainnet-beta.solana.com";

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
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        shreds_dir,
        shred_disk_cap_bytes,
        repair,
        no_repair,
        repair_port,
        repair_validators,
        replay_exec_threads,
        rpc_peers,
        rpc_quorum,
        leader_window_behind,
        leader_window_ahead,
        leader_refresh_interval,
        tip_poll_interval,
        bootstrap_repair,
        no_bootstrap_repair,
        bootstrap_repair_frontier,
        bootstrap_repair_max_requests,
        metrics_bind,
    } = cli::CliArgs::parse();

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

    let extract_dir = ledger_dir.join("extracted");
    let shreds_dir = shreds_dir.unwrap_or_else(|| ledger_dir.join("shreds"));
    let repair_enabled = repair && !no_repair;
    // Bootstrap repair backfills the [snapshot_slot, tip] gap during the download
    // (network-fetch path only). AND-gated by the master --repair switch.
    let bootstrap_repair_enabled = repair_enabled && bootstrap_repair && !no_bootstrap_repair;

    // Shared shutdown flag — created up front so the parallel-bootstrap spool
    // threads (started during the snapshot download) and the post-store replay
    // threads observe the same flag.
    let exit = Arc::new(AtomicBool::new(false));

    // Only the leader-schedule bootstrap needs scan_by_owner today, and
    // it asks for stake + vote. Indexing every owner would cost ~50 GiB
    // of owner_index on mainnet for zero benefit. See
    // `bm_snapshot::unpack` for the empty-filter (full-index) escape
    // hatch.
    let owner_filter: [Pubkey; 2] = [stake::id(), vote::id()];

    // ---- Phase 1: snapshot acquisition (reuse / unpack / fetch+unpack).
    //
    // Probe: if an existing rocksdb store at extract_dir/db/ already has
    // a non-zero bank_slot, reuse it. AccountsStore::open creates an
    // empty store on first call, so we open + check + (maybe) drop before
    // unpack reopens the same path — rocksdb takes a file lock for the
    // lifetime of the open handle.
    tracing::info!("phase 1: snapshot acquisition");
    let probe = bm_snapshot::open_store(&extract_dir)?;
    let (store, spool): (AccountsStore, Option<Spool>) = if probe.bank_slot() != 0 {
        tracing::info!(
            bank_slot = probe.bank_slot(),
            accounts = probe.len(),
            "rocksdb store populated; skipping gossip + download + unpack",
        );
        (probe, None)
    } else if let Some(archive_paths) = bm_snapshot::find_archive(&snapshot_archives_dir) {
        drop(probe);
        tracing::info!(
            archives = archive_paths.len(),
            "matching snapshot archive pair present; skipping gossip + download",
        );
        metrics::set_phase(metrics::Phase::Unpack);
        (
            bm_snapshot::unpack(&archive_paths, &extract_dir, &owner_filter)?,
            None,
        )
    } else {
        drop(probe);
        metrics::set_phase(metrics::Phase::DiscoverSpool);
        tracing::info!(?entrypoints, "joining gossip for snapshot discovery");

        let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
        gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
        gossip_table.print_peers();

        let snapshot_pair = bm_snapshot::discover(&gossip_table, snapshot_probe_timeout)?;

        // Parallel bootstrap: keep gossip ALIVE (TVU reception needs the socket
        // advertised via live ContactInfo) and start spooling live turbine to
        // disk now, so the slots produced *during* the download are already
        // on-disk + replayable when the store lands. This reintroduces the CRDS
        // RSS growth the serial path dodged by shutting gossip down here — an
        // accepted cost: the spool collapses the otherwise-multi-hour repair
        // catch-up to a small seed gap.
        let full_slot = snapshot_pair.full_slot;
        let full_hash = snapshot_pair.full_hash;
        let incremental_slot = snapshot_pair.incremental_slot;
        let incremental_hash = snapshot_pair.incremental_hash;

        let spool = start_spool(
            gossip_table,
            incremental_slot,
            &shreds_dir,
            shred_disk_cap_bytes,
            tvu_port_range,
            tvu_num_sockets,
            tvu_recv_buffer_bytes,
            &rpc_peers,
            rpc_quorum,
            leader_window_behind,
            leader_window_ahead,
            leader_refresh_interval,
            tip_poll_interval,
            BootstrapRepair {
                enabled: bootstrap_repair_enabled,
                identity: identity.clone(),
                port: repair_port,
                validators: repair_validators.clone(),
                frontier_probe_slots: bootstrap_repair_frontier,
                max_requests_per_tick: bootstrap_repair_max_requests,
            },
            exit.clone(),
        )?;

        metrics::set_phase(metrics::Phase::Download);
        let archive_paths = bm_snapshot::fetch(
            snapshot_pair,
            &snapshot_archives_dir,
            snapshot_connect_timeout,
            snapshot_min_peer_kbps,
        )?;
        tracing::info!(
            full_slot,
            full_hash = %full_hash,
            incremental_slot,
            incremental_hash = %incremental_hash,
            "snapshot pair ready",
        );

        metrics::set_phase(metrics::Phase::Unpack);
        let store = bm_snapshot::unpack(&archive_paths, &extract_dir, &owner_filter)?;
        (store, Some(spool))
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

    // Parse the snapshot manifest once: it carries both the cluster's frozen
    // epoch stakes (the correct leader schedule) AND the bank-hash retrofit seed
    // (lattice hash, bank/parent hash, timing). Absent only when the store was
    // reused without a local archive — then both degrade gracefully (live-stake
    // leader approximation; bank-hash tracking off).
    let manifest_seed: Option<ManifestSeed> = bm_snapshot::find_archive(&snapshot_archives_dir)
        .and_then(|paths| {
            let manifest_path = paths.last().expect("find_archive returns a non-empty pair");
            match bm_snapshot::parse_manifest_seed(manifest_path) {
                Ok(seed) => Some(seed),
                Err(e) => {
                    tracing::warn!(%e, "manifest parse failed; frozen leader schedule + bank-hash tracking unavailable");
                    None
                }
            }
        });

    // A forward store paired with a stale manifest seed would diverge on the
    // first slot, so the driver-seed decision below (Phase 3) chooses between
    // RESUME (persisted checkpoint), PRISTINE (fresh manifest seed), and a
    // fail-fast for any forward store with no valid checkpoint. The leader
    // schedule itself is fine to (re)build from the manifest's frozen epoch
    // stakes whether we resume or start fresh (single-epoch resume).
    let (schedule, stats) = build_leader_schedule(
        store.as_ref(),
        manifest_seed.as_ref(),
        &clock,
        &epoch_schedule,
    )?;
    tracing::info!(
        epoch = clock.epoch,
        slots_per_epoch = stats.slots_per_epoch,
        stake_walked = stats.stake_accounts_walked,
        stake_decoded = stats.stake_accounts_decoded,
        vote_in_store = stats.vote_accounts_in_store,
        vote_with_stake = stats.vote_accounts_with_stake,
        vote_rejected = stats.vote_accounts_rejected,
        total_stake = %stats.total_effective_stake,
        "leader schedule built",
    );

    // Window: snapshot bank slot through the end of the current epoch. A
    // future epoch refresher would rebuild this map and call
    // `slot_pubkeys.replace`. For a smoke binary, one epoch is enough.
    let epoch_end = epoch_schedule
        .get_first_slot_in_epoch(clock.epoch)
        .saturating_add(stats.slots_per_epoch);
    let slot_pubkeys = leaders::slot_pubkeys_for_range(
        &schedule,
        &epoch_schedule,
        clock.epoch,
        bank_slot,
        epoch_end,
    );
    if slot_pubkeys.is_empty() {
        return Err(
            "leader-slot map is empty for the requested window — refusing to ingest".into(),
        );
    }
    tracing::info!(
        size = slot_pubkeys.len(),
        snapshot_slot = bank_slot,
        epoch_end,
        "SlotPubkeys map ready",
    );

    // DIAG: dump our computed leader for the first few post-snapshot slots so it
    // can be cross-checked against `getSlotLeaders`. Cheap; remove once the
    // leader-schedule correctness question is settled.
    for off in [1u64, 4, 8] {
        let s = bank_slot.saturating_add(off);
        tracing::info!(slot = s, leader = ?slot_pubkeys.get(&s), "DIAG leader-for-slot");
    }

    // ---- Phase 3: replay driver. This is initialized before TVU gossip
    // reconnects so ingest can start immediately once the TVU sockets are
    // advertised.
    tracing::info!("phase 3: initializing replay driver");
    let (overlay_store, overlay_flush) = bm_replay::OverlayStore::spawn(
        store.clone(),
        owner_filter.to_vec(),
        REPLAY_MAX_HOT_ACCOUNTS,
    );
    let overlay_store = Arc::new(overlay_store);
    let epoch_total_stake = u64::try_from(stats.total_effective_stake).unwrap_or(u64::MAX);

    // Slot → leader identity map (fee-deposit recipient), shared by both the
    // resume and pristine seeds.
    let leaders: Arc<HashMap<Slot, Pubkey>> = Arc::new(
        slot_pubkeys
            .iter()
            .map(|(slot, leader)| (*slot, *leader))
            .collect(),
    );

    // Driver-seed decision: RESUME from a persisted checkpoint, fresh from the
    // manifest (PRISTINE), or no bank-hash tracking. A checkpointing replay
    // writes the checkpoint atomically with each slot's accounts, so a forward
    // store has `checkpoint_slot == bank_slot` (guaranteed by `open`); paired
    // with the kept manifest (epoch stakes + leaders, valid in this epoch) we
    // resume in seconds — no re-extract, no re-replay.
    let resume_ready = store.checkpoint_slot() == Some(bank_slot)
        && store.lt_hash_blob().is_some()
        && store.bank_hashes_blob().is_some()
        && store.recent_blockhashes_blob().is_some();

    let driver_seed = match manifest_seed.as_ref() {
        Some(manifest) if resume_ready => {
            tracing::info!(
                resume_slot = bank_slot,
                "resuming replay from persisted checkpoint (no re-extract)",
            );
            bm_replay::DriverSeed::Resume(Box::new(bm_replay::ResumeSeed {
                resume_slot: bank_slot,
                accounts_lt_hash_bytes: store.lt_hash_blob().expect("checked present"),
                bank_hashes_bytes: store.bank_hashes_blob().expect("checked present"),
                recent_blockhashes_bytes: store.recent_blockhashes_blob().expect("checked present"),
                ns_per_slot: manifest.timing.ns_per_slot,
                epoch_stakes: manifest_epoch_stakes(manifest, clock.epoch),
                leaders: leaders.clone(),
            }))
        }
        Some(manifest) if manifest.bank_slot == bank_slot => {
            bm_replay::DriverSeed::Manifest(Box::new(bm_replay::BankHashSeed {
                snapshot_slot: bank_slot,
                accounts_lt_hash: manifest.accounts_lt_hash.0,
                bank_hash: manifest.bank_hash,
                parent_hash: manifest.parent_hash,
                signature_count: manifest.signature_count,
                last_blockhash: manifest.blockhash_queue.last_hash.unwrap_or_default(),
                ns_per_slot: manifest.timing.ns_per_slot,
                epoch_stakes: manifest_epoch_stakes(manifest, clock.epoch),
                leaders: leaders.clone(),
                // The real 151-entry blockhash-validity window (age <=
                // MAX_PROCESSING_AGE) from the manifest's blockhash_queue — NOT
                // the truncated 150-entry recent_blockhashes sysvar.
                recent_blockhashes: manifest.blockhash_queue.valid_window(MAX_PROCESSING_AGE),
            }))
        }
        Some(manifest) => {
            return Err(format!(
                "extracted store is at slot {bank_slot} but the snapshot manifest froze at slot \
                 {} and no valid resume checkpoint exists at {bank_slot} — refusing to pair a \
                 forward store with a stale manifest seed (replay would diverge on the first \
                 slot). Clear {}/db to re-extract a pristine store from the local snapshot archive \
                 (no re-download).",
                manifest.bank_slot,
                extract_dir.display(),
            )
            .into());
        }
        None => bm_replay::DriverSeed::None,
    };
    let bankhash_enabled = !matches!(driver_seed, bm_replay::DriverSeed::None);

    let driver = bm_replay::ReplayDriver::new(
        overlay_store.clone(),
        clock.clone(),
        epoch_schedule.clone(),
        epoch_total_stake,
        driver_seed,
    );
    driver.refresh_sysvar_cache();
    tracing::info!(
        bank_slot,
        epoch = clock.epoch,
        epoch_total_stake,
        max_hot_accounts = REPLAY_MAX_HOT_ACCOUNTS,
        bankhash_enabled,
        "replay driver ready",
    );

    // ---- Phase 4/5: TVU ingest + replay hand-off.
    //
    // Network-fetch path: the spool is already running — gossip is alive and the
    // disk window is warm with the slots produced during the download. Retire the
    // tip tracker, swap the RPC schedule for the frozen manifest one, re-anchor
    // the prefilter at the snapshot slot, and harvest the collector's seed.
    // Otherwise (reuse / local archive) nothing overlapped the (absent) download:
    // connect gossip + start TVU cold, with an empty seed.
    let (gossip_table, mut stage, shred_window, decoded_rx, seed): (
        GossipTable,
        ShredStage,
        ShredWindow,
        Receiver<SlotComplete>,
        BTreeMap<Slot, Slot>,
    ) = match spool {
        Some(spool) => {
            metrics::set_phase(metrics::Phase::Handoff);
            tracing::info!(
                snapshot_slot = spool.snapshot_slot,
                bank_slot,
                "phase 4/5: handing the warm spool off to replay",
            );
            if spool.snapshot_slot != bank_slot {
                tracing::warn!(
                    spool_root = spool.snapshot_slot,
                    bank_slot,
                    "spool window root differs from store bank slot (replay uses the bank slot)",
                );
            }
            // Retire the tip tracker so it stops sliding the prefilter + replacing
            // the RPC schedule — the replay feed owns the prefilter from here.
            spool.tip_tracker_stop.store(true, Ordering::Relaxed);
            if let Err(e) = spool.tip_tracker.join() {
                tracing::warn!(?e, "tip tracker join failed");
            }

            let stage = spool.stage;
            stage.slot_pubkeys.replace(slot_pubkeys);
            stage.filter.set_root(bank_slot);
            stage.filter.set_max_slot(bank_slot.saturating_add(1024));

            // Retire the bootstrap repair thread. Its deep-frontier, full-tilt
            // config is right for the download phase (replay idle) but oversubscribes
            // a busy box once the replay exec pool starts — on a 12-core host it
            // starved replay to ~1.1 slots/s vs the ~2.2 a steady-state-tuned repair
            // sustains. The dense window it built is already banked (harvested into
            // the seed below); phase 5 starts a fresh repair tuned to coexist with
            // replay, whose verified-peer pool rewarms in ~2 min — hidden under the
            // multi-minute seed burst before replay needs any repaired slot.
            if let Some(repair) = spool.repair {
                spool.repair_stop.store(true, Ordering::Relaxed);
                if let Err(e) = repair.join() {
                    tracing::warn!(?e, "bootstrap repair join failed");
                }
                tracing::info!("retired bootstrap repair; steady-state repair starts at phase 5");
            }

            // Stop the collector and take the seed (every slot the window
            // completed during the download) for the replay feed.
            spool.collector_stop.store(true, Ordering::Relaxed);
            let seed = spool.collector.join().unwrap_or_else(|e| {
                tracing::warn!(?e, "spool collector join failed; replaying without seed");
                BTreeMap::new()
            });
            metrics::set_seed_slots(seed.len() as u64);
            tracing::info!(seeded_slots = seed.len(), "spool seed harvested");

            (
                spool.gossip_table,
                stage,
                spool.window,
                spool.decoded_rx,
                seed,
            )
        }
        None => {
            tracing::info!("phase 4: re-joining gossip for TVU ingest");
            let gossip_table =
                GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
            gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
            gossip_table.print_peers();

            tracing::info!("phase 5: starting TVU shred ingest");
            let shred_window = ShredWindow::open(&shreds_dir, shred_disk_cap_bytes, bank_slot)?;
            let (stage, decoded_rx) = bm_shred::spawn(
                &gossip_table,
                tvu_port_range,
                tvu_num_sockets,
                tvu_recv_buffer_bytes,
                shred_window.clone(),
                exit.clone(),
            )?;
            stage.slot_pubkeys.replace(slot_pubkeys);
            stage.filter.set_root(bank_slot);
            stage.filter.set_max_slot(bank_slot.saturating_add(1024));
            (
                gossip_table,
                stage,
                shred_window,
                decoded_rx,
                BTreeMap::new(),
            )
        }
    };

    tracing::info!(
        dir = %shreds_dir.display(),
        disk_cap_bytes = shred_disk_cap_bytes,
        repair_enabled,
        repair_validators = repair_validators.len(),
        advertised = %stage.advertised,
        sockets = tvu_num_sockets,
        "TVU shred ingest running; ctrl-c to stop",
    );

    let (tip_stakes, tip_total_stake) = match driver.epoch_stake_weights() {
        Some(weights) => weights,
        None => {
            tracing::warn!(
                "no frozen stake map available for gossip tip sampler; falling back to unweighted vote quorum"
            );
            (HashMap::new(), 0)
        }
    };
    let tip_slot = Arc::new(AtomicU64::new(0));
    stage.attach_thread(tip::spawn(
        Arc::clone(&*gossip_table),
        tip_stakes,
        tip_total_stake,
        tip_slot.clone(),
        exit.clone(),
    ));

    // Vote-driven fork choice, shared between the replay feed (which inserts
    // completed slots, harvests confirming votes, and gates commit on
    // confirmation) and steady-state repair (which steers requests at the
    // confirmed chain instead of chasing skipped slots). Only built when stake
    // data is present — without it nothing can confirm, so the feed falls back to
    // legacy lowest-child selection and repair to the blind frontier probe.
    let fork_choice: Option<Arc<Mutex<ForkChoice>>> = if bankhash_enabled {
        driver
            .epoch_stake_weights()
            .map(|(stakes, total)| Arc::new(Mutex::new(ForkChoice::new(bank_slot, stakes, total))))
    } else {
        None
    };
    tracing::info!(
        fork_choice_enabled = fork_choice.is_some(),
        "fork choice ready",
    );

    stage.attach_thread(bm_replay::spawn_feed(
        decoded_rx,
        shred_window.clone(),
        driver,
        stage.filter.clone(),
        seed,
        tip_slot,
        fork_choice.clone(),
        exit.clone(),
        replay_exec_threads,
    ));
    metrics::set_phase(metrics::Phase::Replay);
    // Steady-state repair for the catch-up + live phase. On the network-fetch path
    // the bootstrap repair was retired at hand-off, so this is the single repair
    // thread that coexists with replay (tuned frontier/budget, not the bootstrap
    // full-tilt config). On the cold reuse/local-archive path it is the only repair.
    if repair_enabled {
        let cluster_info = Arc::clone(&*gossip_table);
        let repair_thread = bm_shred::repair::spawn(
            bm_shred::repair::RepairConfig::steady_state(repair_port, repair_validators),
            cluster_info,
            identity.clone(),
            shred_window.clone(),
            stage.slot_pubkeys.clone(),
            stage.completion_sender(),
            fork_choice.clone(),
            exit.clone(),
        )?;
        stage.attach_thread(repair_thread);
    }
    drop(overlay_store);

    // ---- Block until ctrl-c or daily watchdog.
    let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>();
    ctrlc::set_handler(move || {
        let _ = shutdown_tx.send(());
    })
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        format!("install ctrl-c handler: {e}").into()
    })?;
    match shutdown_rx.recv_timeout(Duration::from_secs(60 * 60 * 24)) {
        Ok(()) => tracing::info!("ctrl-c received, shutting down"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            tracing::info!("daily watchdog elapsed, shutting down")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            tracing::warn!("shutdown channel disconnected, shutting down")
        }
    }

    exit.store(true, Ordering::Relaxed);
    // Order matters for resume determinism. `stage.join()` joins the replay feed
    // thread, which owns the driver and thus the last `Arc<OverlayStore>` (main
    // dropped its clone above). The feed only ever exits on a fully-sealed slot
    // boundary, so when it returns the driver drops, dropping the flush-channel
    // sender; the flush worker then drains every queued (already-sealed) slot —
    // including the latest — before its `recv` reports disconnect. Joining the
    // flush worker AFTER the feed therefore guarantees the latest sealed slot is
    // durable on a clean exit, so a restart resumes from it.
    stage.join();
    if let Err(e) = overlay_flush.join() {
        tracing::warn!(?e, "replay flush worker join failed");
    }
    gossip_table.shutdown();

    Ok(())
}

/// Live TVU spool started during the snapshot download (network-fetch path
/// only). Carries the gossip table (kept alive so the bound TVU socket stays
/// advertised), the running shred stage + warm disk window, the decode receiver
/// for the replay hand-off, and the two spool-phase-only threads — the tip
/// tracker (RPC leader-window slide) and the completion collector — each with a
/// dedicated stop flag so the hand-off retires them without touching the global
/// exit.
struct Spool {
    gossip_table: GossipTable,
    stage: ShredStage,
    window: ShredWindow,
    decoded_rx: Receiver<SlotComplete>,
    tip_tracker: JoinHandle<()>,
    tip_tracker_stop: Arc<AtomicBool>,
    collector: JoinHandle<BTreeMap<Slot, Slot>>,
    collector_stop: Arc<AtomicBool>,
    /// Bootstrap repair thread (backfilling the `[snapshot_slot, tip]` gap while
    /// the snapshot downloads), `None` when `--no-bootstrap-repair`. Retired at
    /// hand-off (via `repair_stop`): its deep-frontier, full-tilt config is right
    /// while replay is idle but oversubscribes CPU once the replay exec pool
    /// starts, so steady-state replay gets a freshly-spawned, tuned repair instead.
    repair: Option<JoinHandle<()>>,
    /// Dedicated stop flag for the bootstrap repair thread (separate from the
    /// global `exit`) so the hand-off can retire just that thread.
    repair_stop: Arc<AtomicBool>,
    snapshot_slot: Slot,
}

/// Bootstrap-repair parameters threaded into [`start_spool`]. When `enabled`, the
/// spool extends its RPC leader map down to the snapshot slot and starts a repair
/// thread that backfills the whole `[snapshot_slot, tip]` gap during the download.
struct BootstrapRepair {
    enabled: bool,
    identity: Arc<solana_keypair::Keypair>,
    port: u16,
    validators: Vec<Pubkey>,
    frontier_probe_slots: usize,
    max_requests_per_tick: Option<usize>,
}

/// Bind TVU + bracket the live tip with an RPC `getSlotLeaders` schedule, then
/// spool verified turbine into a disk window while the snapshot downloads. The
/// window opens at the snapshot slot `S` so nothing below it is ignored and the
/// frontier-safe disk cap protects the whole spool; the prefilter is anchored at
/// the live tip (not `S`) so live turbine actually passes. `gossip_table` is
/// moved in and kept alive for the duration of the run.
#[allow(clippy::too_many_arguments)]
fn start_spool(
    gossip_table: GossipTable,
    snapshot_slot: Slot,
    shreds_dir: &std::path::Path,
    shred_disk_cap_bytes: u64,
    tvu_port_range: PortRange,
    tvu_num_sockets: usize,
    tvu_recv_buffer_bytes: Option<usize>,
    rpc_peers: &[String],
    rpc_quorum: usize,
    leader_window_behind: u64,
    leader_window_ahead: u64,
    leader_refresh_interval: Duration,
    tip_poll_interval: Duration,
    bootstrap_repair: BootstrapRepair,
    exit: Arc<AtomicBool>,
) -> Result<Spool, Box<dyn std::error::Error + Send + Sync>> {
    let window = ShredWindow::open(shreds_dir, shred_disk_cap_bytes, snapshot_slot)?;
    let (stage, decoded_rx) = bm_shred::spawn(
        &gossip_table,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        window.clone(),
        exit.clone(),
    )?;

    // RPC leader bootstrap bracketing the live tip — the manifest's frozen
    // schedule isn't available until unpack finishes. getSlotLeaders needs a
    // full-RPC endpoint (gossip-discovered validators answer -32601); default to
    // the public one when --rpc-peers is unset.
    let endpoints = if rpc_peers.is_empty() {
        tracing::warn!(
            default = DEFAULT_RPC,
            "no --rpc-peers; using the default public full-RPC for the spool leader bootstrap",
        );
        vec![DEFAULT_RPC.to_string()]
    } else {
        rpc_peers.to_vec()
    };
    let mut rpc = bm_rpc::Rpc::new(endpoints, RPC_TIMEOUT);
    rpc.retain_reachable(RPC_REACHABLE_KEEP, RPC_PROBE_WORKERS);
    if rpc.endpoints().is_empty() {
        return Err("no reachable RPC endpoints for the spool leader bootstrap".into());
    }

    let tip = rpc.get_slot()?;
    let root = tip.saturating_sub(leader_window_behind);
    let max_slot = tip.saturating_add(leader_window_ahead);
    // The PREFILTER stays anchored at the live tip band [root, max_slot] (live
    // turbine only). The LEADER MAP, however, must cover the full backfill range
    // when bootstrap repair is on: repair sigverifies its responses against this
    // map and starts on its first tick, so build [S, max_slot] up front rather
    // than waiting for the tip tracker's first periodic refresh to floor it —
    // otherwise early gap responses fail sigverify for up to a refresh interval.
    let map_lo = if bootstrap_repair.enabled {
        snapshot_slot.min(root)
    } else {
        root
    };
    let len = max_slot.saturating_sub(map_lo).saturating_add(1);
    let (initial_map, agreement) = rpc.build_slot_pubkeys(map_lo, len, rpc_quorum)?;
    stage.slot_pubkeys.replace(initial_map);
    stage.filter.set_root(root);
    stage.filter.set_max_slot(max_slot);
    tracing::info!(
        tip,
        root,
        max_slot,
        map_lo,
        snapshot_slot,
        endpoints_ok = agreement.endpoints_ok,
        disagreements = agreement.slots_with_disagreement,
        advertised = %stage.advertised,
        cap_bytes = shred_disk_cap_bytes,
        "spool: TVU bound + advertised, RPC leader map ready, prefilter anchored at live tip",
    );

    // Tip tracker slides the prefilter window + refreshes the RPC schedule as the
    // tip advances over the download. Dedicated stop flag so the hand-off can
    // retire it before the replay feed re-anchors the prefilter at S.
    let tip_tracker_stop = Arc::new(AtomicBool::new(false));
    let tip_out = Arc::new(AtomicU64::new(tip));
    let tip_tracker = bm_rpc::tip_tracker::spawn(
        rpc,
        stage.filter.clone(),
        stage.slot_pubkeys.clone(),
        tip_out,
        bm_rpc::tip_tracker::Params {
            behind: leader_window_behind,
            ahead: leader_window_ahead,
            quorum: rpc_quorum,
            poll_interval: tip_poll_interval,
            refresh_interval: leader_refresh_interval,
            initial_covered: (map_lo, max_slot.saturating_add(1)),
            // With bootstrap repair on, pin leader coverage down to the snapshot
            // slot so repaired `[S, tip-behind]` shreds sigverify against the same
            // map; otherwise keep the legacy tip-centered band.
            floor: bootstrap_repair.enabled.then_some(snapshot_slot),
        },
        tip_tracker_stop.clone(),
    );

    // Collector drains decode completions into a (slot → parent) map while there
    // is no replay driver yet — decode `try_send`s onto a bounded channel, so an
    // undrained channel silently drops completions. Takes a clone of the receiver;
    // the original goes to the replay feed at hand-off for later completions.
    let collector_stop = Arc::new(AtomicBool::new(false));
    let collector = bm_replay::spawn_spool_collector(decoded_rx.clone(), collector_stop.clone());

    // Bootstrap repair: backfill the [snapshot_slot, tip] gap into the warm window
    // while the snapshot downloads. Shares the window + (S-floored) leader map +
    // decode completion channel with the live spool. Driven by its OWN `repair_stop`
    // flag (not the global `exit`) so the hand-off can retire just this thread: its
    // deep-frontier full-tilt config is right while replay is idle (only the
    // download/unpack contend) but oversubscribes CPU once the replay exec pool
    // starts, so steady-state replay gets a freshly-tuned repair instead. There is
    // no graceful shutdown during the download phase (the ctrl-c handler is not
    // installed until post-hand-off; SIGINT kills the process), so this thread does
    // not need to observe the global `exit`.
    let repair_stop = Arc::new(AtomicBool::new(false));
    let repair = if bootstrap_repair.enabled {
        let config = bm_shred::repair::RepairConfig::bootstrap(
            bootstrap_repair.port,
            bootstrap_repair.validators,
            bootstrap_repair.frontier_probe_slots,
            bootstrap_repair.max_requests_per_tick,
        );
        let handle = bm_shred::repair::spawn(
            config,
            Arc::clone(&*gossip_table),
            bootstrap_repair.identity,
            window.clone(),
            stage.slot_pubkeys.clone(),
            stage.completion_sender(),
            // No fork choice during the download: replay is idle, there are no
            // votes to confirm against, and the blind frontier probe is exactly
            // what's needed to discover + backfill the whole [snapshot, tip] gap.
            None,
            repair_stop.clone(),
        )?;
        tracing::info!(
            snapshot_slot,
            frontier_probe_slots = bootstrap_repair.frontier_probe_slots,
            max_requests_per_tick = ?bootstrap_repair.max_requests_per_tick,
            "bootstrap repair started: backfilling [snapshot_slot, tip] during download",
        );
        Some(handle)
    } else {
        None
    };

    Ok(Spool {
        gossip_table,
        stage,
        window,
        decoded_rx,
        tip_tracker,
        tip_tracker_stop,
        collector,
        collector_stop,
        repair,
        repair_stop,
        snapshot_slot,
    })
}

/// The frozen `(vote_pubkey → (delegated_stake, ()))` map for `epoch` from the
/// manifest, shared by the pristine and resume driver seeds (stake-weighted
/// timestamp + oracle weighting). Empty when the manifest lacks this epoch.
fn manifest_epoch_stakes(manifest: &ManifestSeed, epoch: u64) -> HashMap<Pubkey, (u64, ())> {
    manifest
        .epoch_vote_stakes
        .get(&epoch)
        .map(|votes| {
            votes
                .iter()
                .map(|(pk, stake, _)| (*pk, (*stake, ())))
                .collect()
        })
        .unwrap_or_default()
}

/// Build the leader schedule for `clock.epoch`, preferring the cluster's frozen
/// epoch stakes from the snapshot manifest. Rebuilding the stake-weighted
/// shuffle from *live* accounts yields a different schedule whose shreds all
/// fail sigverify, so the live-accounts path (which also scans the store) is a
/// last resort used only when no local archive/manifest is available.
fn build_leader_schedule(
    store: &AccountsStore,
    manifest_seed: Option<&ManifestSeed>,
    clock: &Clock,
    epoch_schedule: &EpochSchedule,
) -> Result<(LeaderSchedule, leaders::LeaderScheduleStats), Box<dyn std::error::Error + Send + Sync>>
{
    let slots_per_epoch = epoch_schedule.get_slots_in_epoch(clock.epoch);

    if let Some(manifest) = manifest_seed {
        match manifest.epoch_vote_stakes.get(&clock.epoch) {
            Some(vote_stakes) => {
                tracing::info!(
                    epoch = clock.epoch,
                    vote_accounts = vote_stakes.len(),
                    "leader schedule from snapshot epoch-stakes",
                );
                return Ok(leaders::build_from_epoch_stakes(
                    clock.epoch,
                    slots_per_epoch,
                    vote_stakes,
                )?);
            }
            None => {
                let mut have: Vec<u64> = manifest.epoch_vote_stakes.keys().copied().collect();
                have.sort_unstable();
                tracing::warn!(
                    epoch = clock.epoch,
                    ?have,
                    "manifest has no epoch-stakes for current epoch; falling back",
                );
            }
        }
    } else {
        tracing::warn!("no manifest seed for epoch-stakes; falling back to live accounts");
    }

    // Fallback: live-accounts approximation. Wrong schedule → shreds fail
    // sigverify; only useful when the archive has been deleted.
    let stake_accounts = scan_to_account_shared(store, &stake::id())?;
    let vote_accounts = scan_to_account_shared(store, &vote::id())?;
    tracing::warn!(
        stake = stake_accounts.len(),
        vote = vote_accounts.len(),
        "building leader schedule from LIVE accounts (approximation — shreds may fail sigverify)",
    );
    Ok(leaders::build(
        clock,
        epoch_schedule,
        &stake_accounts,
        &vote_accounts,
    )?)
}

/// Drain an owner scan into a `Vec<(Pubkey, AccountSharedData)>` —
/// materialised because [`leaders::build`] (and
/// `solana_vote::VoteAccount::try_from`) consume `AccountSharedData`.
/// Building via `Account { .. }.into()` moves `view.data` (the `From`
/// impl wraps it in `Arc::new`); the alternative path
/// `AccountSharedData::new + set_data_from_slice` clones, costing
/// ~1.5M extra allocations on bootstrap.
fn scan_to_account_shared(
    store: &AccountsStore,
    owner: &Pubkey,
) -> Result<Vec<(Pubkey, AccountSharedData)>, Box<dyn std::error::Error + Send + Sync>> {
    let mut accounts: Vec<(Pubkey, AccountSharedData)> = Vec::new();
    store.scan_by_owner(owner, |view| {
        let shared: AccountSharedData = Account {
            lamports: view.lamports,
            data: view.data,
            owner: view.owner,
            executable: view.executable,
            rent_epoch: view.rent_epoch,
        }
        .into();
        accounts.push((view.pubkey, shared));
        true
    })?;
    Ok(accounts)
}
