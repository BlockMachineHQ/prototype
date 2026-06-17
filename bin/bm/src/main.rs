mod cli;
mod leaders;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_snapshot::AccountsStore;
use clap::Parser;
use solana_account::{Account, AccountSharedData};
use solana_clock::Clock;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::{stake, vote};

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");

// Plain sync entry. The substrate is thread-based — gossip, snapshot
// fetch/unpack, shred receivers, prefilter, sigverify, decode — all OS
// threads. No tokio anywhere in this binary; `solana-net-utils` sync
// helpers panic when called from inside a runtime.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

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
    } = cli::CliArgs::parse();

    let extract_dir = ledger_dir.join("extracted");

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

    let bank_slot = store.bank_slot();
    tracing::info!(bank_slot, accounts = store.len(), "snapshot store ready",);

    // ---- Phase 2: fresh gossip for TVU. The snap-phase table was consumed
    // by shutdown() to bound the CRDS RSS leak across the long download,
    // so we reconnect here. Costs ~5-10 s of peer discovery; in exchange
    // gossip is only alive while we actually need it.
    tracing::info!("phase 2: re-joining gossip for TVU ingest");
    let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // ---- Phase 3: leader schedule, direct from the in-process store.
    //
    // Fail fast if any step can't deliver — verified TVU ingest with an
    // empty SlotPubkeys map silently discards every shred, which is
    // invisible at the metric level.
    tracing::info!("phase 3: building leader schedule from store");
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

    let stake_accounts = scan_to_account_shared(&store, &stake::id())?;
    tracing::info!(stake = stake_accounts.len(), "stake accounts loaded");
    let vote_accounts = scan_to_account_shared(&store, &vote::id())?;
    tracing::info!(vote = vote_accounts.len(), "vote accounts loaded");

    let (schedule, stats) =
        leaders::build(&clock, &epoch_schedule, &stake_accounts, &vote_accounts)
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;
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

    // ---- Phase 4: TVU ingest. bm_shred::spawn binds sockets, advertises
    // via ContactInfo, and starts the receiver/prefilter/sigverify/decode
    // chain. Populate slot_pubkeys immediately so sigverify never sees an
    // empty map; anchor the prefilter so ancient repair-loop shreds drop.
    tracing::info!("phase 4: starting TVU shred ingest");
    let exit = Arc::new(AtomicBool::new(false));
    let (mut stage, decoded_rx) = bm_shred::spawn(
        &gossip_table,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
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

    // Drain decoded FEC sets in this binary — replay is a separate
    // milestone. The drain logs aggregate stats every 10 s.
    stage.attach_thread(bm_shred::spawn_drain(decoded_rx));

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
    gossip_table.shutdown();

    Ok(())
}

/// Drain an owner scan into a `Vec<(Pubkey, AccountSharedData)>` —
/// materialised because [`leaders::build`] (and
/// `solana_vote::VoteAccount::try_from`) consume `AccountSharedData`.
/// Building via `Account { .. }.into()` moves `view.data` (the `From`
/// impl wraps it in `Arc::new`); the alternative path
/// `AccountSharedData::new + set_data_from_slice` clones, costing
/// ~1.5M extra allocations on bootstrap. `rent_epoch` is 0; bm-store's
/// AccountRecord header has no slot for it.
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
            rent_epoch: 0,
        }
        .into();
        accounts.push((view.pubkey, shared));
        true
    })?;
    Ok(accounts)
}
