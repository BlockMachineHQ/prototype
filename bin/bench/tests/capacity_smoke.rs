//! Offline capacity smoke: the full `capacity` pipeline (subscriber fleet,
//! unary pollers, JSON-RPC pollers, per-level SLO evaluation, report
//! rendering) against in-process bm-stream + bm-plugin-rpc servers over a
//! live bridge, driven by a synthetic slot/account publisher. No network
//! dependency beyond loopback; asserts a PASS verdict with sane lag math
//! and a markdown verdict line.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::Duration;

use bm_bench::capacity::CapacityOpts;
use bm_bench::capacity::fleet::{LevelConfig, run_level};
use bm_bench::capacity::minihttp::HttpEndpoint;
use bm_bench::capacity::profiles::{Profile, SubscriptionKind};
use bm_bench::capacity::report::{SloLimits, evaluate, render_markdown};
use bm_bridge::{AccountUpdate, Bridge, BridgeEvent, SlotEvent, SlotPhase};

#[test]
fn capacity_smoke_passes_against_in_process_servers() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Arc::new(Bridge::new());
    let stream = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge),
    )
    .expect("spawn bm-stream");
    let rpc = bm_plugin_rpc::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge),
    )
    .expect("spawn bm-plugin-rpc");

    // Seed the view so unary/RPC methods answer immediately.
    bridge.view.set_committed_slot(100);
    bridge.view.set_confirmed_slot(100);
    bridge.view.advance_cluster_confirmed_slot(100);
    bridge.view.advance_cluster_finalized_slot(100);
    bridge.view.set_root_slot(100);
    bridge.view.set_block_height(90);
    bridge.view.push_blockhash(bm_bridge::BlockhashEntry {
        hash: [7; 32],
        slot: 100,
        last_valid_block_height: 150,
    });

    let grpc_uri = format!("http://{}", stream.local_addr());
    let rpc_endpoint = HttpEndpoint::parse(&format!("http://{}", rpc.local_addr())).unwrap();

    // Publisher: once the subscribers arrive, drive committed + confirmed
    // events and a small account batch at ~10 Hz until the level ends.
    let publisher_bridge = Arc::clone(&bridge);
    let publisher = thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(14);
        // Wait for both slot-hub subscribers and both account subscribers.
        while publisher_bridge.hub.subscriber_count() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "slot subscribers never arrived"
            );
            thread::sleep(Duration::from_millis(5));
        }
        while publisher_bridge.accounts_hub.subscriber_count() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "account subscribers never arrived"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let mut slot = 100u64;
        // Decode the real filter targets so the synthetic writes match the
        // bench's default owner/account filters.
        let token_owner: [u8; 32] = bs58::decode("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
            .into_vec()
            .expect("owner b58")
            .try_into()
            .expect("owner 32B");
        let watched: [u8; 32] = bs58::decode("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
            .into_vec()
            .expect("account b58")
            .try_into()
            .expect("account 32B");
        while std::time::Instant::now() < deadline {
            slot += 1;
            publisher_bridge
                .hub
                .publish(BridgeEvent::Slot(SlotEvent::new(
                    slot,
                    SlotPhase::Committed,
                )));
            publisher_bridge
                .hub
                .publish(BridgeEvent::Slot(SlotEvent::new(
                    slot,
                    SlotPhase::ConfirmedGate,
                )));
            let mut updates = vec![
                AccountUpdate {
                    pubkey: watched,
                    lamports: 1,
                    owner: token_owner,
                    executable: false,
                    rent_epoch: 0,
                    data: Arc::from(vec![0u8; 64].into_boxed_slice()),
                    write_version: 0,
                },
                AccountUpdate {
                    pubkey: [2; 32],
                    lamports: 2,
                    owner: token_owner,
                    executable: false,
                    rent_epoch: 0,
                    data: Arc::from(vec![0u8; 96].into_boxed_slice()),
                    write_version: 0,
                },
            ];
            publisher_bridge.publish_account_updates(slot, &mut updates);
            thread::sleep(Duration::from_millis(100));
        }
    });

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let result = runtime.block_on(async {
        let config = LevelConfig {
            grpc_uri: Some(grpc_uri.clone()),
            x_token: None,
            rpc: Some(rpc_endpoint.clone()),
            metrics: None,
            subscribers: vec![
                SubscriptionKind::Slots { interslot: true },
                SubscriptionKind::Slots { interslot: true },
                SubscriptionKind::AccountsOwner {
                    owner: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".into(),
                },
                SubscriptionKind::AccountsOne {
                    pubkey: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".into(),
                },
            ],
            grpc_pollers: 2,
            rpc_pollers: 2,
            account: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".into(),
            rate: 5.0,
            churn_rate: 0.0,
            settle: Duration::from_secs(1),
            hold: Duration::from_secs(3),
            connect_timeout: Duration::from_secs(5),
            progress_every: Duration::from_secs(60),
        };
        run_level(&config, 4).await.expect("level runs")
    });
    publisher.join().expect("publisher thread");

    let (_, snapshot, _, _) = result;
    // All four subscribers stayed live; both statuses flowed at publisher
    // cadence over the ~4 s level.
    assert_eq!(snapshot.evictions, 0);
    assert_eq!(snapshot.live_subscribers, 4);
    let processed = snapshot.slot_updates[bm_bench::status::StatusKey::Processed.idx()];
    let confirmed = snapshot.slot_updates[bm_bench::status::StatusKey::Confirmed.idx()];
    assert!(processed >= 20, "processed updates {processed}");
    assert!(confirmed >= 20, "confirmed updates {confirmed}");
    // Account updates: the owner filter matches both synthetic updates per
    // slot; the single-account watch matches the watched mint only.
    assert!(
        snapshot.account_updates >= 60,
        "{}",
        snapshot.account_updates
    );
    // Pollers completed without errors and recorded latencies.
    assert_eq!(snapshot.rpc_errors, 0);
    assert!(snapshot.rpc_completed >= 10);
    assert_eq!(snapshot.grpc_errors, 0);
    assert!(snapshot.grpc_completed >= 10);

    // The exact fleet this level ran: 2 interslot slot subs, 1 owner-filter
    // sub, 1 single-account sub, 2 unary pollers, 2 RPC pollers.
    let mix = bm_bench::capacity::profiles::FleetMix {
        slots_interslot: 2,
        accounts_owner: 1,
        accounts_one: 1,
        grpc_pollers: 2,
        rpc_pollers: 2,
        ..bm_bench::capacity::profiles::FleetMix::ZERO
    };
    let limits = SloLimits {
        lag_p99_ms: 500.0,
        gap_p99_slots: 4.0,
        rpc_p99_ms: 250.0,
        grpc_p99_ms: 100.0,
        max_error_pct: 0.5,
    };
    let verdict = evaluate(
        &mix,
        &snapshot,
        &limits,
        bm_bench::status::StatusKey::Processed,
    );
    assert!(verdict.passed, "{:?}", verdict.failures);

    let markdown = render_markdown(
        &[bm_bench::capacity::report::LevelResult {
            level: 4,
            profile: Profile::SlotsInterslot,
            mix,
            snapshot,
            verdict,
            metrics_before: None,
            metrics_after: None,
        }],
        "smoke header",
        &limits,
        bm_bench::status::StatusKey::Processed,
        "smoke generator",
    );
    assert!(markdown.contains("bm-bench capacity"), "{markdown}");
    assert!(markdown.contains("Capacity:"), "{markdown}");

    drop((stream, rpc));
}

#[test]
fn capacity_opts_reject_profile_without_endpoint() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let opts = CapacityOpts {
        grpc: None,
        rpc: None,
        metrics: None,
        profile: Profile::Slots,
        levels: vec![1],
        hold: Duration::from_secs(1),
        settle: Duration::from_secs(1),
        rate: 1.0,
        churn_rate: 0.0,
        owner: String::new(),
        account: String::new(),
        x_token: None,
        limits: SloLimits {
            lag_p99_ms: 500.0,
            gap_p99_slots: 4.0,
            rpc_p99_ms: 250.0,
            grpc_p99_ms: 100.0,
            max_error_pct: 0.5,
        },
        continue_on_fail: false,
        out: None,
        connect_timeout: Duration::from_secs(2),
    };
    let error = runtime
        .block_on(bm_bench::capacity::run(opts))
        .expect_err("slots profile without grpc endpoint must fail");
    assert!(error.to_string().contains("--grpc-endpoint"));
}
