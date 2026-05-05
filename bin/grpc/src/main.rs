pub mod cli;
pub mod gossip;
//pub mod geyser;
// pub mod query;
//pub mod replay;
//pub mod state;

// Plain sync entry. The pipeline (gossip, shred ingest, snapshot fetch+load,
// replay) is thread-based — agave's own model. tokio shows up as a scoped
// dependency only: `tokio::sync::broadcast` for the UpdateBus today, and the
// future grpc/ subsystem (MS6) will spin up its own multi-thread runtime
// inside that module. The rest of the binary stays runtime-free.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let CliArgs {
        entrypoints,
        gossip_host,
        identity,
        wait,
        snapshot_archives_dir,
        ledger_dir,
        skip_snapshot,
        force_snapshot_fetch,
        tvu_port_range,
        tvu_sockets,
        tvu_recv_buffer_bytes,
        query_account,
        query_program,
        grpc_bind,
        no_grpc,
    } = CliArgs::parse();

    tracing::info!(?entrypoints, "joining gossip");

    let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(500, wait);
    print_peers(&gossip_table);

    let mut grpc_snapshot_slot: u64 = 0;

    if !skip_snapshot {
        let archives_dir = snapshot_archives_dir.clone();

        // Reuse on-disk full archive across runs — a 110 GB download is too
        // expensive to repeat for every dev loop. `--force-snapshot-fetch`
        // bypasses the cache when freshness matters (benchmark, correctness).
        let cached = if force_snapshot_fetch {
            None
        } else {
            agave_snapshots::paths::get_highest_full_snapshot_archive_info(&archives_dir)
        };

        let (archive_path, fetched_peer) = match cached {
            Some(info) => {
                tracing::info!(
                    slot = info.slot(),
                    path = %info.path().display(),
                    "reusing on-disk full snapshot (pass --force-snapshot-fetch to refresh)",
                );
                (info.path().to_path_buf(), None)
            }
            None => {
                // Snapshot peers take longer to appear in CRDS than ContactInfo.
                // Retry with backoff up to ~60s; if nothing appears, bail with a hint.
                let peers = wait_for_snapshot_peers(&gossip_table, Duration::from_secs(60))?;
                tracing::info!(
                    candidates = peers.len(),
                    head_slot = peers[0].slot,
                    head_hash = %peers[0].hash.0,
                    head_rpc = %peers[0].rpc_addr,
                    "selected snapshot peers",
                );
    
                let served_by = bm_snapshot::fetch::fetch_full_snapshot(peers, &archives_dir)?;
                tracing::info!(
                    peer = %served_by.pubkey,
                    rpc = %served_by.rpc_addr,
                    slot = served_by.slot,
                    incremental_tip = ?served_by.incremental.map(|(s, _)| s),
                    dir = %archives_dir.display(),
                    "full snapshot downloaded",
                );

                // SVM-direct loader (D9 / MS2): extract the .tar.zst and parse
                // the append-vec accounts into our in-memory store. Skips
                // Bank/AccountsDb. We pull the actual archive path from
                // agave-snapshots's path helper rather than reconstructing the
                // filename — the on-disk format (.tar.zst vs .tar.bz2, hash
                // encoding) is agave's choice, not ours.
                let path =
                    agave_snapshots::paths::get_highest_full_snapshot_archive_info(&archives_dir)
                        .ok_or("no full snapshot archive found after fetch")?
                        .path()
                        .to_path_buf();
                (path, Some(served_by))
            }
        };

        // Resolve the full's slot up front — needed both for the incremental
        // fetch base and for finding any on-disk incremental that matches.
        let full_slot =
            agave_snapshots::paths::get_highest_full_snapshot_archive_info(&archives_dir)
                .ok_or("no full snapshot archive on disk after fetch/reuse")?
                .slot();

        // If we just downloaded a full, also pull the served-by peer's
        // incremental on top — they advertised one in CRDS, so the base slot
        // is guaranteed to match. When reusing an on-disk full we skip the
        // network hop: peers will typically have rolled to a newer full and
        // their incremental's base wouldn't match ours.
        if let Some(peer) = fetched_peer.as_ref() {
            let _ = bm_snapshot::fetch::fetch_incremental_snapshot(peer, &archives_dir)?;
        }

        let extract_dir = ledger_dir.join("extracted");
        let full_meta =
            state::snapshot_loader::load_full_snapshot(&archive_path, &extract_dir, &store)?;
        tracing::info!(
            bank_slot = full_meta.slot,
            accounts_loaded = full_meta.accounts_loaded,
            "full snapshot loaded into in-memory store",
        );

        // Apply the highest incremental on disk that matches our full's slot,
        // if any. Could be one we just downloaded or a leftover from a prior
        // run; either way it's the freshest delta for this base. Account
        // upserts are last-write-wins by (slot, write_version), so replaying
        // the incremental's higher-slot writes correctly overwrites the full.
        let snapshot_meta =
            match agave_snapshots::paths::get_highest_incremental_snapshot_archive_info(
                &archives_dir,
                full_slot,
            ) {
                Some(incr_info) => {
                    let incr_path = incr_info.path().to_path_buf();
                    let incr_extract_dir = ledger_dir.join("extracted-incremental");
                    let incr_meta = state::snapshot_loader::load_incremental_snapshot(
                        &incr_path,
                        &incr_extract_dir,
                        &store,
                    )?;
                    tracing::info!(
                        base_slot = full_slot,
                        tip_slot = incr_meta.slot,
                        accounts_overlaid = incr_meta.accounts_loaded,
                        "incremental snapshot applied on top of full",
                    );
                    state::snapshot_loader::SnapshotMeta {
                        slot: incr_meta.slot,
                        accounts_loaded: full_meta.accounts_loaded + incr_meta.accounts_loaded,
                    }
                }
                None => {
                    tracing::info!(
                        full_slot,
                        "no matching incremental snapshot on disk; loading full only",
                    );
                    full_meta
                }
            };

        // MS3 sanity: prove the bincode roundtrip on Clock. If this is None
        // after a successful load, either the sysvar account is missing
        // (snapshot corruption) or Clock's wire format drifted from
        // solana-clock 3.0.1 (agave version mismatch).
        let clock = state::sysvars::read_clock(&store);
        let snapshot_epoch = clock.as_ref().map(|c| c.epoch).unwrap_or(0);
        match clock.as_ref() {
            Some(clock) => tracing::info!(
                clock_slot = clock.slot,
                clock_epoch = clock.epoch,
                unix_ts = clock.unix_timestamp,
                "clock sysvar read",
            ),
            None => tracing::warn!("clock sysvar missing or undecodable"),
        }

        // Spike #12: derive the leader schedule from raw stake+vote accounts
        // in the store. No Bank, no LeaderScheduleCache. Drives MS5 sigverify.
        if let Some(clock) = clock {
            match state::leader_schedule::build_leader_schedule(&store, clock.epoch) {
                Ok((schedule, stats)) => {
                    let preview: Vec<String> = schedule
                        .get_slot_leaders()
                        .iter()
                        .take(8)
                        .map(|l| l.id.to_string())
                        .collect();
                    tracing::info!(
                        epoch = clock.epoch,
                        slots_per_epoch = stats.slots_per_epoch,
                        stake_accounts = stats.stake_accounts_walked,
                        stake_decoded = stats.stake_accounts_decoded,
                        vote_accounts_in_store = stats.vote_accounts_in_store,
                        vote_accounts_with_stake = stats.vote_accounts_with_stake,
                        vote_accounts_rejected = stats.vote_accounts_rejected,
                        total_effective_stake = %stats.total_effective_stake,
                        first_leaders = ?preview,
                        "leader schedule built (Spike #12)",
                    );

                    // Hand the SlotPubkeys snapshot to the sigverify stage
                    // (MS5). Window: snapshot slot through the epoch boundary —
                    // far enough that we don't have to refresh on every
                    // received shred. A future epoch refresher will rebuild
                    // and replace as Clock advances.
                    if let Some(epoch_schedule) = state::sysvars::read_epoch_schedule(&store) {
                        let map = state::leader_schedule::slot_pubkeys_for_range(
                            &schedule,
                            &epoch_schedule,
                            clock.epoch,
                            snapshot_meta.slot,
                            epoch_schedule
                                .get_first_slot_in_epoch(clock.epoch)
                                .saturating_add(stats.slots_per_epoch),
                        );
                        tracing::info!(
                            slot_pubkeys_size = map.len(),
                            "sigverify SlotPubkeys map populated",
                        );
                        shred_stage.slot_pubkeys.replace(map);
                    }
                }
                Err(e) => tracing::warn!(error = %e, "leader schedule build failed"),
            }
        }

        if !query_account.is_empty() || !query_program.is_empty() {
            query::run(&store, snapshot_meta.slot, &query_account, &query_program);
        }

        // Teach the shred prefilter the snapshot slot. `should_discard_shred`
        // uses this to drop ancient repair-loops; without it we'd accept
        // everything until MS3+MS4 wire replay.
        shred_stage.filter.set_root(snapshot_meta.slot);
        shred_stage
            .filter
            .set_max_slot(snapshot_meta.slot.saturating_add(1024));

        // SVM-feed (MS5): consumes decoded FEC sets and drives them through the
        // SVM driver. Constructed AFTER snapshot load so the store + sysvar
        // cache are populated. Pre-snapshot FEC sets that arrived between
        // `shred::spawn` and now are still buffered in `decoded_rx` (bounded
        // 8192) — most are pre-snapshot junk we'd reject anyway via the
        // prefilter's root, so a quick drain on this side flushes them.
        let driver = Arc::new(bm_replay::ReplayDriver::new(
            store.clone(),
            bus.clone(),
            snapshot_meta.slot,
            snapshot_epoch,
            0,
        ));
        driver.refresh_sysvar_cache();

        let feed = bm_replay::feed::spawn(
            decoded_rx,
            driver.clone(),
            store.clone(),
            shred_exit.clone(),
        );
        shred_stage.attach_thread(feed.thread);
        tracing::info!(
            snapshot_slot = snapshot_meta.slot,
            "SVM-feed wired to decoded FEC sets",
        );

        grpc_driver = Some(driver);
        grpc_snapshot_slot = snapshot_meta.slot;
        let _ = store;
    } else {
        if !query_account.is_empty() || !query_program.is_empty() {
            tracing::warn!("--query-* ignored because --skip-snapshot is set");
        }
        // No driver to feed; drain decoded FEC sets so the channel doesn't
        // back up and the upstream stages keep pumping (useful for bare-shred
        // smoke tests against `--skip-snapshot`).
        shred_stage.attach_thread(bm_shred::spawn_drain(decoded_rx));
        let _ = store;
    }

    let grpc_handle = if no_grpc {
        tracing::info!("grpc server disabled (--no-grpc)");
        None
    } else {
        Some(grpc::serve(
            grpc_bind,
            bus.clone(),
            grpc_driver.clone(),
            grpc_snapshot_slot,
        )?)
    };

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

    shred_exit.store(true, std::sync::atomic::Ordering::Relaxed);
    shred_stage.join();
    if let Some(h) = grpc_handle {
        h.shutdown();
    }
    gossip_table.shutdown();
    Ok(())
}

fn wait_for_snapshot_peers(
    spy: &GossipTable,
    timeout: Duration,
) -> Result<Vec<bm_snapshot::fetch::SnapshotPeer>, Box<dyn std::error::Error + Send + Sync>> {
    let deadline = Instant::now() + timeout;
    loop {
        let peers = bm_snapshot::fetch::pick_snapshot_peers(&spy.cluster_info)?;
        if !peers.is_empty() {
            return Ok(peers);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "no peer in CRDS advertised a full snapshot within {}s — try a longer --wait",
                timeout.as_secs()
            )
            .into());
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}
