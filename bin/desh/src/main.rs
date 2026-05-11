mod cli;
mod leaders;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use bm_gossip::GossipTable;
use bm_wire::snapshot::{OwnerScanRequest, SnapshotAccount, SnapshotClient};
use clap::Parser;
use solana_account::{AccountSharedData, WritableAccount};
use solana_clock::Clock;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::{stake, vote};

/// `SysvarC1ock11111111111111111111111111111111`
const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
/// `SysvarEpochSchedu1e111111111111111111111111`
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");

// Plain sync entry. The shred substrate is thread-based — gossip,
// receivers, prefilter, sigverify, decode, all OS threads. tokio is not in
// this binary at all; the snapshot wire client is blocking by design.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let cli::CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        snapshot_server,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
    } = cli::CliArgs::parse();

    tracing::info!(?entrypoints, "joining gossip");
    let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // ---- Bootstrap leader schedule from bm-snap. Fail fast if any step
    // can't deliver: verified TVU ingest with an empty SlotPubkeys map
    // discards every shred, which is silently broken at the metric level.
    tracing::info!(addr = %snapshot_server, "fetching state from snapshot server");
    let client = SnapshotClient::new(snapshot_server);

    let info = client.get_info()?;
    tracing::info!(
        bank_slot = info.bank_slot,
        accounts = info.account_count,
        "snapshot server info",
    );

    let sysvars = client.get_accounts(&[CLOCK_ID, EPOCH_SCHEDULE_ID])?;

    let clock_account = sysvars
        .first()
        .and_then(|o| o.as_ref())
        .ok_or("Clock sysvar missing from snapshot")?;

    let epoch_schedule_account = sysvars
        .get(1)
        .and_then(|o| o.as_ref())
        .ok_or("EpochSchedule sysvar missing from snapshot")?;

    let clock: Clock = bincode::deserialize(
        clock_account
            .data
            .as_deref()
            .ok_or("Clock sysvar returned without data")?,
    )?;

    let epoch_schedule: EpochSchedule = bincode::deserialize(
        epoch_schedule_account
            .data
            .as_deref()
            .ok_or("EpochSchedule sysvar returned without data")?,
    )?;

    tracing::info!(
        clock_slot = clock.slot,
        clock_epoch = clock.epoch,
        unix_ts = clock.unix_timestamp,
        "clock + epoch_schedule loaded",
    );

    let stake_accounts = scan_to_account_shared(&client, &stake::id())?;
    tracing::info!(stake = stake_accounts.len(), "stake accounts loaded");
    let vote_accounts = scan_to_account_shared(&client, &vote::id())?;
    tracing::info!(vote = vote_accounts.len(), "vote accounts loaded");

    let (schedule, stats) = leaders::build(&clock, &epoch_schedule, &stake_accounts, &vote_accounts)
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
        info.bank_slot,
        epoch_end,
    );
    if slot_pubkeys.is_empty() {
        return Err("leader-slot map is empty for the requested window — refusing to ingest".into());
    }
    tracing::info!(
        size = slot_pubkeys.len(),
        snapshot_slot = info.bank_slot,
        epoch_end,
        "SlotPubkeys map ready",
    );

    // ---- TVU ingest. bm_shred::spawn binds sockets, advertises via
    // ContactInfo, and starts the receiver/prefilter/sigverify/decode
    // chain. We populate `slot_pubkeys` immediately so sigverify never
    // sees an empty map.
    let exit = Arc::new(AtomicBool::new(false));
    let (mut stage, decoded_rx) = bm_shred::spawn(
        &gossip_table,
        tvu_port_range,
        tvu_num_sockets,
        tvu_recv_buffer_bytes,
        exit.clone(),
    )?;
    stage.slot_pubkeys.replace(slot_pubkeys);
    // Anchor the prefilter at the snapshot slot so ancient repair-loop
    // shreds drop on the floor; the upper bound is generous because we
    // only need a rough "this slot is plausible" check.
    stage.filter.set_root(info.bank_slot);
    stage
        .filter
        .set_max_slot(info.bank_slot.saturating_add(1024));

    tracing::info!(
        advertised = %stage.advertised,
        sockets = tvu_num_sockets,
        "TVU shred ingest running; ctrl-c to stop",
    );

    // Drain decoded FEC sets in this binary — replay is out of scope for
    // desh. The drain logs aggregate stats every 10s.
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

/// Drain an owner scan into a `Vec<(Pubkey, AccountSharedData)>`. We
/// materialize into AccountSharedData because that's what
/// [`leaders::build`] (and `solana_vote::VoteAccount::try_from`) consume.
fn scan_to_account_shared(
    client: &SnapshotClient,
    owner: &Pubkey,
) -> Result<Vec<(Pubkey, AccountSharedData)>, Box<dyn std::error::Error + Send + Sync>> {
    let request = OwnerScanRequest {
        owner: *owner,
        include_data: true,
    };
    let mut accounts: Vec<(Pubkey, AccountSharedData)> = Vec::new();
    client.scan_by_owner(&request, |acct: SnapshotAccount| {
        let pubkey = acct
            .pubkey
            .expect("scan response always includes pubkey per wire spec");
        let data = acct.data.unwrap_or_default();
        let mut shared = AccountSharedData::new(acct.lamports, data.len(), &acct.owner);
        shared.set_data_from_slice(&data);
        shared.set_executable(acct.executable);
        shared.set_rent_epoch(acct.rent_epoch);
        accounts.push((pubkey, shared));
        Ok(())
    })?;
    Ok(accounts)
}
