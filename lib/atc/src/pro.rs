use super::*;

// Plain sync entry. The substrate is thread-based — gossip, snapshot
// fetch/unpack, shred receivers, prefilter, sigverify, decode — all OS
// threads. No tokio anywhere in this binary; `solana-net-utils` sync
// helpers panic when called from inside a runtime.
pub(crate) fn run(config: AtcConfig, shutdown: ShutdownToken) -> Result<RunOutcome, AtcError> {
    let exit = shutdown.flag();
    let failures = FailureSignal::new(exit.clone());

    let result = run_inner(config, exit, failures.clone());
    if let Some(failure) = failures.take() {
        return Err(AtcError::Runtime(failure.into_boxed_dyn_error()));
    }
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) => match error.downcast::<AtcError>() {
            Ok(error) => Err(*error),
            Err(error) => Err(AtcError::Runtime(error)),
        },
    }
}

fn run_inner(
    config: AtcConfig,
    exit: Arc<AtomicBool>,
    failures: FailureSignal,
) -> Result<RunOutcome, Box<dyn std::error::Error + Send + Sync>> {
    let AtcConfig {
        gossip,
        snapshot,
        tvu,
        replay,
        spool,
        observability,
    } = config;
    let config::GossipConfig {
        entrypoints,
        host: gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
    } = gossip;
    let config::SnapshotConfig {
        archives_dir: snapshot_archives_dir,
        ledger_dir,
        connect_timeout: snapshot_connect_timeout,
        probe_timeout: snapshot_probe_timeout,
        min_peer_kbps: snapshot_min_peer_kbps,
    } = snapshot;
    let config::TvuConfig {
        ingress,
        num_sockets: tvu_num_sockets,
        recv_buffer_bytes: tvu_recv_buffer_bytes,
        shreds_dir,
        shred_ram_slots,
        shred_ram_bytes,
        identity_spill_bytes,
        repair,
        repair_port,
        repair_validators,
    } = tvu;
    let config::ReplayConfig {
        execution_threads: replay_exec_threads,
        read_cache_bytes,
        checkpoint_interval_slots,
    } = replay;
    let config::SpoolConfig {
        leader_window_behind,
        leader_window_ahead,
    } = spool;
    let config::ObservabilityConfig { metrics_bind } = observability;

    // The TVU ingress source, resolved once and shared by the spool-phase and
    // steady-state shred stages. `turbine` binds + advertises; `jito` binds the
    // private loopback port the proxy forwards to and never advertises TVU.
    let tvu_ingress = match ingress {
        config::IngressConfig::Turbine { port_range } => bm_shred::TvuIngress::Turbine {
            port_range,
            num_sockets: tvu_num_sockets,
        },
        config::IngressConfig::Jito { bind_addr } => bm_shred::TvuIngress::Jito {
            bind_addr,
            num_sockets: tvu_num_sockets,
        },
    };
    let shred_ram_budget = ShredRamBudget::split_evenly(shred_ram_bytes);

    // Install the recorder before descriptions and bind the listener before any
    // long-lived work. ATC explicitly hosts and supervises metrics HTTP on the
    // process shutdown token; its rollback-safe handle joins every early return.
    let collector =
        bm_metrics::install_recorder().map_err(|_| AtcError::RecorderAlreadyInstalled)?;

    let metrics_server = bm_metrics::MetricsServer::bind(metrics_bind, collector)
        .map_err(|error| required_service_error("metrics HTTP bind", "metrics_http_bind", error))?;
    let mut metrics_http = MetricsHttpHost::start(metrics_server, exit.clone(), failures.clone())
        .map_err(|error| {
        required_service_error("metrics HTTP host", "metrics_http_spawn", error)
    })?;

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

        let gossip_table =
            GossipTable::start(identity.clone(), &entrypoints, gossip_host, exit.clone()).map_err(
                |error| required_service_error("bootstrap gossip", "gossip_init", error),
            )?;
        let gossip_table = match wait_for_gossip_peers(
            gossip_table,
            peer_discovery_target,
            peer_discovery_timeout,
            &failures,
        ) {
            GossipWait::Ready(gossip) => gossip,
            GossipWait::Shutdown => return Ok(RunOutcome::Shutdown),
        };
        gossip_table.print_peers();

        metrics::set_phase(metrics::Phase::Discover);
        metrics::set_stage(metrics::stage::DISCOVER, true);
        let snapshot_pair =
            match bm_snapshot::discover(&gossip_table, snapshot_probe_timeout, &exit)? {
                bm_snapshot::DiscoverOutcome::Pair(pair) => pair,
                bm_snapshot::DiscoverOutcome::Shutdown => {
                    metrics::set_stage(metrics::stage::DISCOVER, false);
                    if let Some(failure) =
                        classify_gossip_exit(gossip_table.shutdown_and_join(), &exit)
                    {
                        failures.report(failure);
                        return Err(
                            "bootstrap gossip failed during snapshot discovery shutdown".into()
                        );
                    }
                    return Ok(RunOutcome::Shutdown);
                }
                bm_snapshot::DiscoverOutcome::GossipTerminated => {
                    metrics::set_stage(metrics::stage::DISCOVER, false);
                    let failure = classify_gossip_exit(gossip_table.join(), &exit)
                        .unwrap_or_else(|| anyhow!("bootstrap gossip returned prematurely"));
                    failures.report(failure);
                    return Err("bootstrap gossip terminated during snapshot discovery".into());
                }
            };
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
        // never touches the disk, and ATC is free to bootstrap the spool the
        // moment the full's bank manifest is captured mid-stream (it sits
        // before the huge accounts section in the tar).
        let (manifest_tx, manifest_rx) = crossbeam_channel::bounded(1);
        let fetch_exit = exit.clone();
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
                        fetch_exit,
                    )
                }
            })?;
        let fetcher = BootstrapWorker::new(fetcher, exit.clone());

        // Parallel bootstrap: keep gossip ALIVE (TVU reception needs the socket
        // advertised via live ContactInfo) and start spooling live turbine the
        // moment the manifest lands — its frozen epoch stakes supply BOTH the
        // shred-sigverify leader schedule and the tip-proxy stake weights, so
        // the slots produced *during* the download are already replayable when
        // the store lands. Zero RPC. This keeps the CRDS RSS growth the serial
        // path dodged by shutting gossip down here — an accepted cost: the
        // spool collapses the otherwise-multi-hour repair catch-up to a small
        // seed gap. A closed channel means the fetch failed before capturing a
        // manifest; the typed wait joins the fetch and surfaces its root cause.
        let mut spool = match wait_bootstrap_event(Some(&manifest_rx), &fetcher, &exit, || {
            (gossip_table.service_state() == GossipServiceState::Terminated)
                .then(|| anyhow!("bootstrap gossip returned prematurely"))
        }) {
            BootstrapEvent::Manifest((manifest_slot, manifest_blob)) => {
                metrics::set_phase(metrics::Phase::Spool);
                // Spool runs concurrently with extract → base-index →
                // store-open; its lane stays active (closed at hand-off) so
                // the overlap is visible.
                metrics::set_stage(metrics::stage::SPOOL, true);
                let seed =
                    bm_snapshot::manifest::parse_manifest_bytes(manifest_slot, &manifest_blob)?;
                match start_spool(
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
                    failures.clone(),
                )? {
                    StartSpoolOutcome::Ready(spool) => Some(*spool),
                    StartSpoolOutcome::Shutdown => {
                        let result = fetcher.cancel_and_join();
                        if let Err(panic) = result {
                            return Err(format!(
                                "snapshot fetch thread panicked during cancellation: {}",
                                panic_message(panic)
                            )
                            .into());
                        }
                        return Ok(RunOutcome::Shutdown);
                    }
                }
            }
            BootstrapEvent::FetchFinished => {
                let result = fetcher.join().map_err(|panic| {
                    format!("snapshot fetch thread panicked: {}", panic_message(panic))
                })?;
                if let Some(failure) = classify_gossip_exit(gossip_table.shutdown_and_join(), &exit)
                {
                    failures.report(failure);
                }
                return match result {
                    Ok(_) => Err("snapshot fetch completed without publishing its manifest".into()),
                    Err(error) => Err(error.into()),
                };
            }
            BootstrapEvent::Shutdown => {
                let result = fetcher.cancel_and_join();
                if let Some(failure) = classify_gossip_exit(gossip_table.shutdown_and_join(), &exit)
                {
                    failures.report(failure);
                }
                if let Err(panic) = result {
                    return Err(format!(
                        "snapshot fetch thread panicked during cancellation: {}",
                        panic_message(panic)
                    )
                    .into());
                }
                if failures.has_failure() {
                    return Err("required bootstrap service requested fatal shutdown".into());
                }
                return Ok(RunOutcome::Shutdown);
            }
            BootstrapEvent::SpoolFailed(failure) => {
                let failure = match gossip_table.join() {
                    Ok(bm_gossip::GossipServiceExit::Shutdown) => failure,
                    Err(error) => anyhow!("bootstrap gossip failed: {error}"),
                };
                request_shutdown(&exit);
                let _ = fetcher.cancel_and_join();
                return Err(failure.into());
            }
        };

        let store = match wait_bootstrap_event(None, &fetcher, &exit, || {
            spool.as_mut().and_then(Spool::supervise)
        }) {
            BootstrapEvent::FetchFinished => match fetcher.join() {
                Ok(Ok(store)) => store,
                Ok(Err(error)) => {
                    request_shutdown(&exit);
                    drop(spool);
                    return Err(error.into());
                }
                Err(panic) => {
                    request_shutdown(&exit);
                    drop(spool);
                    return Err(format!(
                        "snapshot fetch thread panicked: {}",
                        panic_message(panic)
                    )
                    .into());
                }
            },
            BootstrapEvent::Shutdown => {
                let fetch_result = fetcher.cancel_and_join();
                let spool_failure = spool.take().and_then(Spool::shutdown);
                if let Some(failure) = spool_failure {
                    return Err(failure.into());
                }
                if let Err(panic) = fetch_result {
                    return Err(format!(
                        "snapshot fetch thread panicked during cancellation: {}",
                        panic_message(panic)
                    )
                    .into());
                }
                if failures.has_failure() {
                    return Err("required bootstrap service requested fatal shutdown".into());
                }
                return Ok(RunOutcome::Shutdown);
            }
            BootstrapEvent::SpoolFailed(failure) => {
                let _ = fetcher.cancel_and_join();
                if let Some(spool) = spool.take() {
                    let _ = spool.shutdown();
                }
                return Err(failure.into());
            }
            BootstrapEvent::Manifest(_) => unreachable!("manifest receiver retired"),
        };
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

    // Replay initialization is ATC-owned. The manifest parse remains here
    // because snapshot acquisition owns its durable location.
    let manifest_seed: ManifestSeed = bm_snapshot::load_manifest_seed(&extract_dir)
        .map_err(|error| format!("load required persisted store manifest: {error:#}"))?;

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
    let (
        gossip_table,
        mut runtime,
        shred_window,
        readiness_rx,
        spool_tip_slot,
        adopted_catalog,
    ): (
        GossipTable,
        SteadyStateController,
        ShredWindow,
        Receiver<()>,
        Option<Arc<AtomicU64>>,
        Option<bm_epoch::EpochStakeCatalog>,
    ) = match spool {
        Some(spool) => {
            let adopted_catalog = spool.epoch_stake_catalog.clone();
            let spool = spool.handoff();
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
            let mut runtime = SteadyStateController::new(
                exit.clone(),
                failures.clone(),
                spool.stage,
                Some((spool.window_slider_stop, spool.window_slider)),
            );
            runtime.attach_tip(spool.tip_proxy);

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
                Some(adopted_catalog),
            )
        }
        None => {
            tracing::info!("phase 4: re-joining gossip for TVU ingest");
            let gossip_table = GossipTable::start(
                identity.clone(),
                &entrypoints,
                gossip_host,
                exit.clone(),
            )
            .map_err(|error| required_service_error("gossip", "gossip_init", error))?;
            let gossip_table = match wait_for_gossip_peers(
                gossip_table,
                peer_discovery_target,
                peer_discovery_timeout,
                &failures,
            ) {
                GossipWait::Ready(gossip) => gossip,
                GossipWait::Shutdown => return Ok(RunOutcome::Shutdown),
            };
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
            let (stage, decoded_rx) = HostedShredStage::start(
                &gossip_table,
                tvu_ingress,
                tvu_recv_buffer_bytes,
                shred_window.clone(),
                exit.clone(),
                failures.clone(),
            )
            .map_err(|error| required_service_error("shred stage", "shred_init", error))?;
            let runtime = SteadyStateController::new(
                exit.clone(),
                failures.clone(),
                stage,
                None,
            );
            runtime.stage().filter.set_root(bank_slot);
            runtime
                .stage()
                .filter
                .set_max_slot(forward_prefilter_max(0, bank_slot));
            // No spool on the reuse/local-archive path — selection's periodic
            // tip tracking widens the window once the gossip tip proxy warms.
            (gossip_table, runtime, shred_window, decoded_rx, None, None)
        }
    };

    let replay_config = crate::replay::ReplayConfig::new(
        read_cache_bytes,
        checkpoint_interval_slots,
        replay_exec_threads,
    )?;
    let replay_controller = crate::replay::ReplayController::open(
        replay_config,
        crate::replay::ReplayDurableInputs {
            store: store.clone(),
            extract_dir: extract_dir.clone(),
            manifest: manifest_seed,
        },
        runtime.stage().slot_pubkeys.clone(),
        adopted_catalog.as_ref(),
    )?;
    let selection_root = replay_controller.selection_root();
    let epoch_stake_catalog = replay_controller.epoch_catalog();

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
    let (tip_slot, pending_tip_proxy) = match spool_tip_slot {
        Some(tip_slot) => (tip_slot, None),
        None => {
            let tip_slot = Arc::new(AtomicU64::new(0));
            let tip_proxy = bm_shred::tip::TipProxy::new(
                Arc::clone(&*gossip_table),
                epoch_stake_catalog.clone(),
                tip_slot.clone(),
            )
            .map_err(|error| required_service_error("tip proxy", "tip_proxy_init", error))?;
            (tip_slot, Some(tip_proxy))
        }
    };

    // Set by selection/coordinator on a fatal divergence: unlike a raw process::exit,
    // it flips `exit` and returns so main drains workers. A bank-hash mismatch
    // refuses newer persistence; if its slot already reached a durable COW
    // generation, that generation is poisoned and future resume is refused.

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

    let vote_listener = bm_shred::vote_listener::VerifiedVoteListener::new(
        Arc::clone(&*gossip_table),
        epoch_stake_catalog.clone(),
        repair_view.clone(),
        verified_votes_tx,
    );

    let selection = bm_shred::selection::SelectionService::new(
        selection_root,
        shred_window.clone(),
        runtime.stage().filter.clone(),
        epoch_stake_catalog.clone(),
        repair_view.clone(),
        tip_slot.clone(),
        SELECTED_BLOCK_RETAINED_BYTES,
    )
    .map_err(|error| required_service_error("selection", "selection_init", error))?;

    // Every fallible required-service acquisition completes before any gated
    // steady-state thread can execute. In particular, repair binds its socket
    // before replay can start the publisher or selection can release a block.
    let repair_service = if repair_enabled {
        Some(
            bm_shred::repair::RepairService::new(
                bm_shred::repair::RepairConfig::steady_state(repair_port, repair_validators),
                Arc::clone(&*gossip_table),
                identity.clone(),
                shred_window.clone(),
                runtime.stage().slot_pubkeys.clone(),
                runtime.stage().repair_insert_sender(),
                repair_view,
            )
            .map_err(|error| {
                required_service_error("repair initialization", "repair_init", error)
            })?,
        )
    } else {
        None
    };

    let startup_gate = runtime.startup_gate();

    if let Some(repair_service) = repair_service {
        let repair_exit = exit.clone();
        let gate = startup_gate.clone();
        let repair_thread = std::thread::Builder::new()
            .name("bmRepair".into())
            .spawn(move || {
                if !gate.wait() {
                    return Ok(bm_shred::repair::RepairExit::Shutdown);
                }
                repair_service.run(&repair_exit)
            })
            .map_err(|error| required_service_error("repair host", "repair_spawn", error))?;
        runtime.attach_repair(repair_thread);
    }

    if let Some(tip_proxy) = pending_tip_proxy {
        let tip_exit = exit.clone();
        let gate = startup_gate.clone();
        let handle = std::thread::Builder::new()
            .name("bmTipGossip".into())
            .spawn(move || {
                if !gate.wait() {
                    return Ok(bm_shred::tip::TipExit::Shutdown);
                }
                tip_proxy.run(&tip_exit)
            })
            .map_err(|error| required_service_error("tip proxy host", "tip_proxy_spawn", error))?;
        runtime.attach_tip(handle);
    }

    let vote_exit = exit.clone();
    let gate = startup_gate.clone();
    let vote_listener = std::thread::Builder::new()
        .name("bmVoteListener".into())
        .spawn(move || {
            if !gate.wait() {
                return Ok(bm_shred::vote_listener::VoteListenerExit::Shutdown);
            }
            vote_listener.run(&vote_exit)
        })
        .map_err(|error| {
            required_service_error(
                "verified-vote producer host",
                "verified_vote_producer_spawn",
                error,
            )
        })?;
    runtime.attach_vote_listener(vote_listener);

    let replay_shutdown = crate::replay::ReplayShutdown::new(exit.clone());
    runtime.attach_replay_shutdown(replay_shutdown.clone());
    let selection_exit = exit.clone();
    let gate = startup_gate.clone();
    let selection_thread = std::thread::Builder::new()
        .name("bmShredSelect".into())
        .spawn(move || {
            if !gate.wait() {
                return Ok(bm_shred::selection::SelectionExit::Shutdown);
            }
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
        .map_err(|error| required_service_error("selection host", "selection_spawn", error))?;
    runtime.attach_selection(selection_thread);

    let replay_tip = tip_slot.clone();
    let gate = startup_gate;
    let replay_thread = std::thread::Builder::new()
        .name("bmReplayCoord".into())
        .spawn(move || {
            if !gate.wait() {
                return Ok(crate::replay::ReplayExit::Shutdown);
            }
            replay_controller.run(
                crate::replay::ReplayPorts {
                    selected: selected_rx,
                    applied: applied_tx,
                },
                crate::replay::TipView::new(replay_tip),
                replay_shutdown,
            )
        })
        .map_err(|error| required_service_error("replay host", "replay_spawn", error))?;
    runtime.attach_replay(replay_thread);

    if let Err(failure) =
        runtime.commit_startup(selection_root.slot, tip_slot.load(Ordering::Relaxed))
    {
        failures.report(failure);
        return Ok(RunOutcome::Shutdown);
    }
    metrics::set_phase(metrics::Phase::Replay);
    // Close any still-open bootstrap lanes (covers the reuse/local path, which
    // never hits the hand-off branch) and open the replay lane.
    metrics::set_stage(metrics::stage::INIT_REPLAY, false);
    metrics::set_stage(metrics::stage::HANDOFF, false);
    metrics::set_stage(metrics::stage::REPLAY, true);
    // ---- Block until SIGINT/SIGTERM or an orderly/fatal replay halt. Poll all
    // typed required handles before interpreting the shared token so a service
    // that requests cancellation cannot be mistaken for operator shutdown.
    let mut gossip_table = Some(gossip_table);
    loop {
        std::thread::sleep(Duration::from_millis(100));
        if runtime.supervise_required() {
            break;
        }
        if gossip_table
            .as_ref()
            .is_some_and(|gossip| gossip.service_state() == GossipServiceState::Terminated)
        {
            let result = gossip_table
                .take()
                .expect("gossip termination was observed from a live handle")
                .join();
            if let Some(failure) = classify_gossip_exit(result, &exit) {
                failures.report(failure);
            }
            break;
        }
        if exit.load(Ordering::Acquire) {
            // A required worker may request shutdown immediately before its
            // JoinHandle becomes observable as finished. Recheck after yielding
            // so its typed root cause wins over an incidental clean shutdown.
            std::thread::yield_now();
            if runtime.supervise_required() {
                break;
            }
            if failures.has_failure() {
                tracing::warn!("fatal replay halt; shutting down to persist last valid slot");
            } else {
                tracing::info!("SIGINT/SIGTERM or clean replay halt received; shutting down");
            }
            break;
        }
    }

    exit.store(true, Ordering::Relaxed);
    // Order matters for resume determinism: stop and join every producer, then
    // release ATC's final publisher drain and join replay. Any typed error or
    // panic discovered only during shutdown is still fatal.
    let mut shutdown_failed = runtime.join_producers();
    shutdown_failed |= runtime.join_stage();
    shutdown_failed |= runtime.join_replay();
    runtime.finish();
    if !shutdown_failed {
        tracing::info!(
            bank_slot = store.bank_slot(),
            "store checkpoint persisted (clean exit)"
        );
    }
    if let Some(gossip_table) = gossip_table
        && let Some(failure) = classify_gossip_exit(gossip_table.shutdown_and_join(), &exit)
    {
        failures.report(failure);
        shutdown_failed = true;
    }

    metrics_http.shutdown_and_join();

    // Fidelity discipline: any replay divergence or storage failure exits
    // non-zero. A mismatch intentionally makes `persist_on_shutdown` fail; the
    // last pre-mismatch generation remains recoverable, or is poison-refused if
    // it already contains the mismatched slot.
    if failures.has_failure() || shutdown_failed {
        tracing::error!(
            bank_slot = store.bank_slot(),
            replay_fatal = failures.has_failure(),
            shutdown_failed,
            "fatal replay/store halt — exiting non-zero"
        );
        return Ok(RunOutcome::Shutdown);
    }

    Ok(if runtime.clean_halt {
        RunOutcome::CleanHalt
    } else {
        RunOutcome::Shutdown
    })
}
