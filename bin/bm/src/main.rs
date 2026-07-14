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

mod cli;
mod leaders;
mod metrics;
mod tip;
mod vote_listener;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_shred::{ForkChoice, ShredStage, ShredWindow, SlotComplete, WindowConfig};
use bm_snapshot::{AccountsStore, ManifestSeed};
use clap::Parser;
use crossbeam_channel::Receiver;

use solana_clock::{Clock, MAX_PROCESSING_AGE, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_leader_schedule::LeaderSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::sysvar;

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");
const REPLAY_MAX_HOT_ACCOUNTS: usize = 1_000_000;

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
    let probe = bm_snapshot::open_store(&extract_dir)?;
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
                        ram_bytes: shred_ram_bytes,
                    },
                    tvu_ingress,
                    tvu_recv_buffer_bytes,
                    &seed,
                    leader_window_behind,
                    leader_window_ahead,
                    exit.clone(),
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

    // Load the snapshot manifest once: it carries both the cluster's frozen
    // epoch stakes (the correct leader schedule) AND the bank-hash seed (lattice
    // hash, bank/parent hash, timing). bm is a confirmed-commitment replayer, so
    // the manifest is MANDATORY — without the frozen stakes the leader schedule
    // would not match the cluster (shreds fail sigverify) and there would be no
    // seed to verify bank hashes or run fork choice against. Bootstrap persists
    // the manifest blob to `<store>/manifest.bin` (so the `.tar.zst` can be
    // deleted). Once a store has opened, this persisted copy is the only valid
    // manifest source: missing or corrupt data means the store is incomplete and
    // must be rebuilt, never paired with an unrelated archive still on disk.
    let manifest_seed: ManifestSeed = bm_snapshot::load_manifest_seed(&extract_dir)
        .map_err(|error| format!("load required persisted store manifest: {error:#}"))?;

    // A forward store paired with a stale manifest seed would diverge on the
    // first slot, so the driver-seed decision below (Phase 3) chooses between
    // RESUME (persisted checkpoint), PRISTINE (fresh manifest seed), and a
    // fail-fast for any forward store with no valid checkpoint. The leader
    // schedule itself is fine to (re)build from the manifest's frozen epoch
    // stakes whether we resume or start fresh (single-epoch resume).
    let (schedule, stats) = build_leader_schedule(&manifest_seed, &clock, &epoch_schedule)?;
    tracing::info!(
        epoch = clock.epoch,
        slots_per_epoch = stats.slots_per_epoch,
        vote_in_store = stats.vote_accounts_in_store,
        vote_with_stake = stats.vote_accounts_with_stake,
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

    // ---- Phase 3: replay driver. This is initialized before TVU gossip
    // reconnects so ingest can start immediately once the TVU sockets are
    // advertised.
    tracing::info!("phase 3: initializing replay driver");
    let epoch_total_stake = stats.total_effective_stake;

    // Slot → leader identity map (fee-deposit recipient), shared by both the
    // resume and pristine seeds.
    let leaders: Arc<HashMap<Slot, Pubkey>> = Arc::new(
        slot_pubkeys
            .iter()
            .map(|(slot, leader)| (*slot, *leader))
            .collect(),
    );
    let epoch_stakes = manifest_epoch_stakes(&manifest_seed, clock.epoch)?;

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
            resolve_resume_checkpoint(&store, resume_slot)?;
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
            inflation: manifest_inflation(&manifest_seed),
            slots_per_year: manifest_seed.timing.slots_per_year,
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
            inflation: manifest_inflation(&manifest_seed),
            slots_per_year: manifest_seed.timing.slots_per_year,
            // The real 151-entry blockhash-validity window (age <=
            // MAX_PROCESSING_AGE) from the manifest's blockhash_queue — NOT
            // the truncated 150-entry recent_blockhashes sysvar.
            recent_blockhashes,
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

    let (overlay_store, overlay_flush) = bm_replay::OverlayStore::spawn(
        store.clone(),
        REPLAY_MAX_HOT_ACCOUNTS,
        read_cache_bytes,
        checkpoint_interval_slots,
    );
    let overlay_store = Arc::new(overlay_store);
    let mut driver = bm_replay::ReplayDriver::new(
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
        read_cache_bytes,
        checkpoint_interval_slots,
        "replay driver ready",
    );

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
    let (gossip_table, mut stage, shred_window, decoded_rx, seed, spool_tip_proxy): (
        GossipTable,
        ShredStage,
        ShredWindow,
        Receiver<SlotComplete>,
        BTreeMap<Slot, Slot>,
        Option<(JoinHandle<()>, Arc<AtomicU64>)>,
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
            // healthy norm (the feed discards the covered lower seed slots for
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
            // replay feed owns the prefilter from here, tracking the tip via the
            // same adopted proxy (docs/design/continuous-spool-to-tip.md).
            spool.window_slider_stop.store(true, Ordering::Relaxed);
            spool.collector_stop.store(true, Ordering::Relaxed);
            let window_slider_join = spool.window_slider.join();
            let collector_join = spool.collector.join();
            window_slider_join.map_err(|error| {
                format!("spool window slider panicked during handoff: {error:?}")
            })?;
            let seed = collector_join
                .map_err(|error| format!("spool collector panicked during handoff: {error:?}"))?;

            let stage = spool.stage;
            stage.slot_pubkeys.replace(slot_pubkeys);
            stage.filter.set_root(bank_slot);
            stage
                .filter
                .set_max_slot(bm_replay::forward_prefilter_max(spool_tip, bank_slot));

            // Hand the collector's seed (every slot the window completed during
            // the download) to the replay feed.
            metrics::set_seed_slots(seed.len() as u64);
            tracing::info!(seeded_slots = seed.len(), "spool seed harvested");

            (
                spool.gossip_table,
                stage,
                spool.window,
                spool.decoded_rx,
                seed,
                Some((spool.tip_proxy, spool.tip_slot)),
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
                    ram_bytes: shred_ram_bytes,
                },
                bank_slot,
            )?;
            let (stage, decoded_rx) = bm_shred::spawn(
                &gossip_table,
                tvu_ingress,
                tvu_recv_buffer_bytes,
                shred_window.clone(),
                exit.clone(),
            )?;
            stage.slot_pubkeys.replace(slot_pubkeys);
            stage.filter.set_root(bank_slot);
            stage
                .filter
                .set_max_slot(bm_replay::forward_prefilter_max(0, bank_slot));
            // No spool on the reuse/local-archive path — the feed's per-iteration
            // tip tracking widens the window once the gossip tip proxy warms.
            (
                gossip_table,
                stage,
                shred_window,
                decoded_rx,
                BTreeMap::new(),
                None,
            )
        }
    };

    tracing::info!(
        dir = %shreds_dir.display(),
        shred_ram_slots,
        shred_ram_bytes,
        repair_enabled,
        repair_validators = repair_validators.len(),
        advertised = %stage.advertised,
        sockets = tvu_num_sockets,
        "TVU shred ingest running; ctrl-c to stop",
    );

    // Gossip vote-tip proxy: the spool path ADOPTS the proxy running since the
    // manifest landed (same CRDS, same frozen stakes as
    // `driver.epoch_stake_weights()`; its atomic already holds a live tip, so
    // the feed's forward-window tracking starts warm — no live-turbine discard
    // right after hand-off). The reuse/local-archive path starts it here cold.
    let (tip_proxy, tip_slot) = match spool_tip_proxy {
        Some((handle, tip_slot)) => (handle, tip_slot),
        None => {
            let (tip_stakes, tip_total_stake) = driver.epoch_stake_weights();
            let tip_slot = Arc::new(AtomicU64::new(0));
            let handle = tip::spawn(
                Arc::clone(&*gossip_table),
                tip_stakes,
                tip_total_stake,
                tip_slot.clone(),
                exit.clone(),
            )?;
            (handle, tip_slot)
        }
    };
    stage.attach_thread(tip_proxy);

    // Vote-driven fork choice, shared between the replay feed (which inserts
    // completed slots, harvests confirming votes, and gates commit on
    // confirmation) and steady-state repair (which steers requests at the
    // confirmed chain instead of chasing skipped slots).
    let (fc_stakes, fc_total_stake) = driver.epoch_stake_weights();
    let fork_choice = Arc::new(Mutex::new(ForkChoice::new(
        bank_slot,
        fc_stakes,
        fc_total_stake,
    )));
    tracing::info!("fork choice ready");

    // Agave-parity gossip vote listener: 100 ms CRDS drain, full tx
    // sigverify, and the epoch-authorized-voter signer check before a vote may
    // weight fork choice. It starts only in phase 5 (fork choice does not exist
    // during bootstrap); the separate tip proxy starts earlier on the spool
    // path and retains its own cursor/heuristic role.
    let vote_epoch = clock.epoch;
    let authorized_voters = manifest_seed
        .epoch_authorized_voters
        .get(&vote_epoch)
        .cloned()
        .ok_or_else(|| {
            format!(
                "snapshot manifest has no epoch-authorized-voter map for supported replay epoch \
                 {vote_epoch}"
            )
        })?;
    stage.attach_thread(vote_listener::spawn(
        Arc::clone(&*gossip_table),
        vote_epoch,
        authorized_voters,
        epoch_schedule.clone(),
        fork_choice.clone(),
        exit.clone(),
    ));

    // Set by the feed on a fatal replay divergence: unlike a raw process::exit,
    // it flips `exit` and returns so main drains workers. A bank-hash mismatch
    // refuses newer persistence; if its slot already reached a durable COW
    // generation, that generation is poisoned and future resume is refused.
    let fatal = Arc::new(AtomicBool::new(false));

    // Wire the epoch-advance source so the feed crosses epoch boundaries instead
    // of clean-halting: at a boundary the driver recomputes feature set / stakes /
    // leaders from the manifest's frozen `versioned_epoch_stakes` (N+1) and this
    // source extends the shred-sigverify schedule. Epochs beyond N+1 aren't in the
    // manifest, so the driver still clean-halts there until the store-recompute
    // (multi-epoch) lands.
    driver.set_epoch_source(Arc::new(ManifestEpochSource {
        epoch_vote_stakes: manifest_seed.epoch_vote_stakes.clone(),
        epoch_schedule: epoch_schedule.clone(),
        slot_pubkeys: stage.slot_pubkeys.clone(),
    }));

    stage.attach_thread(bm_replay::spawn_feed(
        decoded_rx,
        shred_window.clone(),
        driver,
        stage.filter.clone(),
        seed,
        tip_slot,
        fork_choice.clone(),
        exit.clone(),
        fatal.clone(),
        replay_exec_threads,
    ));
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
            stage.slot_pubkeys.clone(),
            stage.repair_insert_sender(),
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
    // Wake on ctrl-c, the daily watchdog, OR the feed flipping `exit` on a fatal
    // divergence — polling `exit` so a fatal halt routes through THIS graceful
    // shutdown (drain flush worker + persist) instead of a raw process::exit that
    // would discard the run's replay progress.
    let watchdog_start = std::time::Instant::now();
    let watchdog = Duration::from_secs(60 * 60 * 24);
    let mut flush_failed_during_run = false;
    loop {
        match shutdown_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(()) => {
                tracing::info!("ctrl-c received, shutting down");
                break;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Err(error) = overlay_flush.check_error() {
                    ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "overlay").set(1.0);
                    tracing::error!(%error, "replay flush worker failed; shutting down");
                    flush_failed_during_run = true;
                    break;
                }
                if exit.load(Ordering::Relaxed) {
                    // The feed flipped `exit`. `fatal` distinguishes a divergence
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
                if watchdog_start.elapsed() >= watchdog {
                    tracing::info!("daily watchdog elapsed, shutting down");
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
    // Order matters for resume determinism. `stage.join()` joins the replay feed
    // thread, which owns the driver and thus the last `Arc<OverlayStore>` (main
    // dropped its clone above). The feed only ever exits on a fully-sealed slot
    // boundary, so when it returns the driver drops, dropping the flush-channel
    // sender; the flush worker then drains every queued (already-sealed) slot —
    // including the latest — into the in-RAM delta before its `recv` reports
    // disconnect. Only after the worker has drained do we `persist_on_shutdown`
    // to publish the final synced, checksummed state envelope, so a clean
    // restart resumes from the latest slot.
    stage.join();
    let mut shutdown_failed = flush_failed_during_run;
    if let Err(e) = overlay_flush.join() {
        ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "overlay").set(1.0);
        tracing::error!(%e, "replay flush worker failed");
        shutdown_failed = true;
    }
    match store.persist_on_shutdown() {
        Ok(()) => tracing::info!(
            bank_slot = store.bank_slot(),
            "store checkpoint persisted (clean exit)"
        ),
        Err(e) => {
            ::metrics::gauge!(bm_replay::metrics::BM_FATAL, "reason" => "store_persist").set(1.0);
            tracing::error!(%e, "failed to persist store checkpoint");
            shutdown_failed = true;
        }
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
/// phase 5 — it runs on the global exit flag), and the two spool-phase-only
/// threads — the window slider (prefilter tracks the gossip tip) and the
/// completion collector — each with a dedicated stop flag so the hand-off
/// retires them without touching the global exit.
struct Spool {
    gossip_table: GossipTable,
    stage: ShredStage,
    window: ShredWindow,
    decoded_rx: Receiver<SlotComplete>,
    window_slider: JoinHandle<()>,
    window_slider_stop: Arc<AtomicBool>,
    collector: JoinHandle<BTreeMap<Slot, Slot>>,
    collector_stop: Arc<AtomicBool>,
    /// The gossip vote-tip proxy + its live tip estimate. Handed to phase 5 at
    /// hand-off (same thread keeps publishing into the same atomic), so the
    /// feed's forward window opens wide immediately — no re-warm, no discard.
    tip_proxy: JoinHandle<()>,
    tip_slot: Arc<AtomicU64>,
    snapshot_slot: Slot,
}

/// Bind TVU + bootstrap the spool entirely from the mid-stream manifest: the
/// frozen epoch stakes supply the shred-sigverify leader schedule (every epoch
/// the manifest carries from the snapshot's onward — N and the one-ahead N+1 —
/// installed whole, so no refresh machinery exists) AND the gossip vote-tip
/// proxy's stake weights. No RPC. The window opens at the snapshot slot `S` so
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
) -> Result<Spool, Box<dyn std::error::Error + Send + Sync>> {
    let window = ShredWindow::open(shreds_dir, window_config, snapshot_slot)?;
    let (stage, decoded_rx) = bm_shred::spawn(
        &gossip_table,
        tvu_ingress,
        tvu_recv_buffer_bytes,
        window.clone(),
        exit.clone(),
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
    let mut snapshot_epoch_total_stake = 0u64;
    for &epoch in &epochs {
        let vote_stakes = &manifest_seed.epoch_vote_stakes[&epoch];
        let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, stats) =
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
        if epoch == snapshot_epoch {
            snapshot_epoch_total_stake = stats.total_effective_stake;
        }
    }

    // Gossip vote-tip proxy — the only tip source (no RPC). Weighted by the
    // snapshot epoch's frozen stakes, exactly what phase 5 would seed it with
    // (`driver.epoch_stake_weights()` reads the same manifest stakes). Spawned
    // on the global exit flag: phase 5 adopts it at hand-off.
    let vote_stakes = &manifest_seed.epoch_vote_stakes[&snapshot_epoch];
    let tip_stakes: HashMap<Pubkey, u64> = vote_stakes
        .iter()
        .map(|(vote_pubkey, stake, _)| (*vote_pubkey, *stake))
        .collect();
    let total_stake = snapshot_epoch_total_stake;
    let tip_slot = Arc::new(AtomicU64::new(0));
    let tip_proxy = tip::spawn(
        Arc::clone(&*gossip_table),
        tip_stakes,
        total_stake,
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
    // of the download (the feed owns the window after hand-off). Leaders never
    // refresh — the installed map already spans the manifest's epochs.
    // Dedicated stop flag so the hand-off can retire it before the replay feed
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

    // Collector drains decode completions into a (slot → parent) map while there
    // is no replay driver yet (the completion channel is unbounded; the collector
    // keeps the spool seed current rather than letting a backlog sit unseen).
    // Takes a clone of the receiver; the original goes to the replay feed at
    // hand-off for later completions.
    let collector_stop = Arc::new(AtomicBool::new(false));
    let collector = bm_replay::spawn_spool_collector(decoded_rx.clone(), collector_stop.clone());

    Ok(Spool {
        gossip_table,
        stage,
        window,
        decoded_rx,
        window_slider,
        window_slider_stop,
        collector,
        collector_stop,
        tip_proxy,
        tip_slot,
        snapshot_slot,
    })
}

/// The frozen `(vote_pubkey → (delegated_stake, ()))` map for `epoch` from the
/// manifest, shared by the pristine and resume driver seeds (stake-weighted
/// timestamp + oracle weighting). Empty when the manifest lacks this epoch.
/// Supplies the driver with per-epoch stakes + leaders at an epoch boundary, and
/// extends shred sigverify so the next epoch's shreds verify. This is the
/// manifest-backed source: it serves the epochs the snapshot manifest froze
/// (`versioned_epoch_stakes` — the current epoch plus the one-ahead N+1). Epochs
/// beyond that return `None` (the driver then clean-halts) until the multi-epoch
/// store-recompute lands.
struct ManifestEpochSource {
    epoch_vote_stakes: HashMap<u64, Vec<(Pubkey, u64, solana_account::AccountSharedData)>>,
    epoch_schedule: EpochSchedule,
    /// The live shred-sigverify leader schedule handle (hot-swappable).
    slot_pubkeys: bm_shred::SharedSlotPubkeys,
}

impl ManifestEpochSource {
    /// Build the epoch's `SlotPubkeys` (slot → leader identity) from the frozen
    /// stakes, or `None` if the manifest doesn't carry that epoch / it has no
    /// stake. Shared by `epoch_stakes` and `extend_sigverify`.
    fn build_slot_pubkeys(&self, epoch: u64) -> Option<(bm_shred::SlotPubkeys, u64)> {
        let vote_stakes = self.epoch_vote_stakes.get(&epoch)?;
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(epoch);
        let (schedule, stats) = leaders::build_from_epoch_stakes(
            epoch,
            slots_per_epoch,
            vote_stakes,
        )
        .unwrap_or_else(|error| {
            panic!("failed to build required manifest leader schedule for epoch {epoch}: {error}")
        });
        let start = self.epoch_schedule.get_first_slot_in_epoch(epoch);
        let end = start.saturating_add(slots_per_epoch);
        let sp =
            leaders::slot_pubkeys_for_range(&schedule, &self.epoch_schedule, epoch, start, end);
        Some((sp, stats.total_effective_stake))
    }
}

impl bm_replay::EpochSource for ManifestEpochSource {
    fn epoch_stakes(&self, epoch: u64) -> Option<bm_replay::EpochStakes> {
        let vote_stakes = self.epoch_vote_stakes.get(&epoch)?;
        let (sp, total_effective_stake) = self.build_slot_pubkeys(epoch)?;
        let leaders_map: HashMap<Slot, Pubkey> = sp.iter().map(|(s, p)| (*s, *p)).collect();
        let vote_stakes_map = vote_stakes
            .iter()
            .map(|(pk, stake, _)| (*pk, (*stake, ())))
            .collect();
        Some(bm_replay::EpochStakes {
            vote_stakes: vote_stakes_map,
            total_stake: total_effective_stake,
            leaders: leaders_map,
        })
    }

    fn epoch_vote_accounts(
        &self,
        epoch: u64,
    ) -> Option<HashMap<Pubkey, solana_account::AccountSharedData>> {
        // The frozen `(vote_pubkey, stake, account)` tuples for `epoch` from the
        // manifest's `versioned_epoch_stakes`. The `account` carries the vote state
        // (incl. commission) as of that epoch-stake's computation — the lagged
        // commission `delay_commission_updates` splits rewards with.
        let vote_stakes = self.epoch_vote_stakes.get(&epoch)?;
        Some(
            vote_stakes
                .iter()
                .map(|(pk, _stake, account)| (*pk, account.clone()))
                .collect(),
        )
    }

    fn extend_sigverify(&self, epoch: u64) {
        let Some((sp, _)) = self.build_slot_pubkeys(epoch) else {
            tracing::warn!(epoch, "extend_sigverify: no manifest stakes for epoch");
            return;
        };
        // Merge the new epoch's leaders into the live schedule so slots from BOTH
        // the prior and new epoch verify (straddling FEC sets), then prune epochs
        // older than the previous one to bound growth.
        let mut merged: bm_shred::SlotPubkeys = (*self.slot_pubkeys.snapshot()).clone();
        merged.extend(sp);
        let prune_before = self
            .epoch_schedule
            .get_first_slot_in_epoch(epoch.saturating_sub(1));
        merged.retain(|slot, _| *slot >= prune_before);
        let size = merged.len();
        self.slot_pubkeys.replace(merged);
        tracing::info!(
            epoch,
            slot_pubkeys = size,
            "extended shred sigverify to epoch"
        );
    }
}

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

fn manifest_epoch_stakes(
    manifest: &ManifestSeed,
    epoch: u64,
) -> Result<HashMap<Pubkey, (u64, ())>, String> {
    let votes = manifest
        .epoch_vote_stakes
        .get(&epoch)
        .ok_or_else(|| format!("manifest has no required frozen vote stakes for epoch {epoch}"))?;
    Ok(votes
        .iter()
        .map(|(pk, stake, _)| (*pk, (*stake, ())))
        .collect())
}

/// Build the leader schedule for `clock.epoch` from the cluster's frozen epoch
/// stakes in the snapshot manifest — the exact distribution the cluster used, so
/// the schedule matches and shreds verify. A missing epoch in the manifest is a
/// hard error (there is no correct fallback: a live-stake rebuild yields a
/// different shuffle whose shreds all fail sigverify).
fn build_leader_schedule(
    manifest_seed: &ManifestSeed,
    clock: &Clock,
    epoch_schedule: &EpochSchedule,
) -> Result<(LeaderSchedule, leaders::LeaderScheduleStats), Box<dyn std::error::Error + Send + Sync>>
{
    let slots_per_epoch = epoch_schedule.get_slots_in_epoch(clock.epoch);

    let Some(vote_stakes) = manifest_seed.epoch_vote_stakes.get(&clock.epoch) else {
        let mut have: Vec<u64> = manifest_seed.epoch_vote_stakes.keys().copied().collect();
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
