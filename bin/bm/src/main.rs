mod cli;
mod leaders;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_snapshot::{AccountsStore, ManifestSeed};
use clap::Parser;
use solana_account::{Account, AccountSharedData};
use solana_clock::{Clock, MAX_PROCESSING_AGE, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_leader_schedule::LeaderSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::{stake, vote};

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");
const REPLAY_MAX_HOT_ACCOUNTS: usize = 1_000_000;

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
    } = cli::CliArgs::parse();

    let extract_dir = ledger_dir.join("extracted");
    let shreds_dir = shreds_dir.unwrap_or_else(|| ledger_dir.join("shreds"));
    let repair_enabled = repair && !no_repair;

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
    let store = if probe.bank_slot() != 0 {
        tracing::info!(
            bank_slot = probe.bank_slot(),
            accounts = probe.len(),
            "rocksdb store populated; skipping gossip + download + unpack",
        );
        probe
    } else if let Some(archive_paths) = bm_snapshot::find_archive(&snapshot_archives_dir) {
        drop(probe);
        tracing::info!(
            archives = archive_paths.len(),
            "matching snapshot archive pair present; skipping gossip + download",
        );
        bm_snapshot::unpack(&archive_paths, &extract_dir, &owner_filter)?
    } else {
        drop(probe);
        tracing::info!(?entrypoints, "joining gossip for snapshot discovery");

        let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
        gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
        gossip_table.print_peers();

        let snapshot_pair = bm_snapshot::discover(&gossip_table, snapshot_probe_timeout)?;

        // Free CRDS memory before the long download — at ~140 MB/min growth
        // on mainnet, gossip dominates RSS over a 30-min snapshot stream.
        gossip_table.shutdown();
        tracing::info!("gossip shut down; CRDS memory will release");

        let full_slot = snapshot_pair.full_slot;
        let full_hash = snapshot_pair.full_hash;
        let incremental_slot = snapshot_pair.incremental_slot;
        let incremental_hash = snapshot_pair.incremental_hash;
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

        bm_snapshot::unpack(&archive_paths, &extract_dir, &owner_filter)?
    };

    let store = Arc::new(store);
    let bank_slot = store.bank_slot();
    tracing::info!(bank_slot, accounts = store.len(), "snapshot store ready",);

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

    // Bank-hash retrofit seed: derived from the same manifest, plus the slot→
    // leader map (fee-deposit recipient) and the epoch's frozen vote stakes
    // (stake-weighted timestamp). `None` → driver replays without bank hashes.
    let bankhash_seed = manifest_seed.as_ref().map(|manifest| {
        let epoch_stakes: HashMap<Pubkey, (u64, ())> = manifest
            .epoch_vote_stakes
            .get(&clock.epoch)
            .map(|votes| {
                votes
                    .iter()
                    .map(|(pk, stake, _)| (*pk, (*stake, ())))
                    .collect()
            })
            .unwrap_or_default();
        let leaders: HashMap<Slot, Pubkey> = slot_pubkeys
            .iter()
            .map(|(slot, leader)| (*slot, *leader))
            .collect();
        bm_replay::BankHashSeed {
            snapshot_slot: bank_slot,
            accounts_lt_hash: manifest.accounts_lt_hash.0,
            bank_hash: manifest.bank_hash,
            parent_hash: manifest.parent_hash,
            signature_count: manifest.signature_count,
            last_blockhash: manifest.blockhash_queue.last_hash.unwrap_or_default(),
            ns_per_slot: manifest.timing.ns_per_slot,
            epoch_stakes,
            leaders: Arc::new(leaders),
            // The real 151-entry blockhash-validity window (age <=
            // MAX_PROCESSING_AGE) from the manifest's blockhash_queue — NOT the
            // truncated 150-entry recent_blockhashes sysvar.
            recent_blockhashes: manifest.blockhash_queue.valid_window(MAX_PROCESSING_AGE),
        }
    });
    let bankhash_enabled = bankhash_seed.is_some();

    let driver = bm_replay::ReplayDriver::new(
        overlay_store.clone(),
        clock.clone(),
        epoch_schedule.clone(),
        epoch_total_stake,
        bankhash_seed,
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

    // ---- Phase 4: fresh gossip + TVU ingest. The snap-phase table was
    // consumed by shutdown() to bound the CRDS RSS leak across the long
    // download, so we reconnect here. Costs ~5-10 s of peer discovery; in
    // exchange gossip is only alive while we actually need it.
    tracing::info!("phase 4: re-joining gossip for TVU ingest");
    let gossip_table = GossipTable::connect(identity.clone(), &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // ---- Phase 5: TVU ingest. bm_shred::spawn binds sockets, advertises
    // via ContactInfo, and starts the receiver/prefilter/sigverify/decode
    // chain. Populate slot_pubkeys immediately so sigverify never sees an
    // empty map; anchor the prefilter so ancient repair-loop shreds drop.
    tracing::info!("phase 5: starting TVU shred ingest");
    let exit = Arc::new(AtomicBool::new(false));
    let shred_window = bm_shred::ShredWindow::open(&shreds_dir, shred_disk_cap_bytes, bank_slot)?;
    tracing::info!(
        dir = %shreds_dir.display(),
        disk_cap_bytes = shred_disk_cap_bytes,
        repair_enabled,
        repair_validators = repair_validators.len(),
        "shred disk window ready",
    );
    let (mut stage, decoded_rx) = bm_shred::spawn(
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

    tracing::info!(
        advertised = %stage.advertised,
        sockets = tvu_num_sockets,
        "TVU shred ingest running; ctrl-c to stop",
    );

    stage.attach_thread(bm_replay::spawn_feed(
        decoded_rx,
        shred_window.clone(),
        driver,
        stage.filter.clone(),
        exit.clone(),
    ));
    if repair_enabled {
        let cluster_info = Arc::clone(&*gossip_table);
        let repair_thread = bm_shred::repair::spawn(
            bm_shred::repair::RepairConfig {
                port: repair_port,
                validators: repair_validators,
            },
            cluster_info,
            identity.clone(),
            shred_window.clone(),
            stage.slot_pubkeys.clone(),
            stage.completion_sender(),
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
    stage.join();
    if let Err(e) = overlay_flush.join() {
        tracing::warn!(?e, "replay flush worker join failed");
    }
    gossip_table.shutdown();

    Ok(())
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
