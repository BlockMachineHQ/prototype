//! Regression tests for the sharded mux fan-out: the 2026-09-06 capacity
//! bench measured a hard 512-concurrent-subscription ceiling (tokio's
//! default `max_blocking_threads`, one parked forwarder per subscription).
//! These tests pin the fix's contract: subscriptions beyond 512 are served
//! with per-client ordering, and the slow-consumer loud-eviction contract
//! is unchanged.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bm_bridge::{AccountUpdate, Bridge, BridgeEvent, SlotEvent, SlotPhase};
use bm_stream::proto::geyser::geyser_client::GeyserClient;
use bm_stream::proto::geyser::subscribe_update::UpdateOneof;
use bm_stream::proto::geyser::{SlotStatus, SubscribeRequest, SubscribeRequestFilterSlots};
use tokio_stream::iter as stream_iter;
use tonic::{Code, Request};

const DEADLINE: Duration = Duration::from_secs(15);

/// 520 streams over 26 multiplexed connections — strictly beyond the old
/// 512 blocking-thread cap, without needing 520 sockets.
const CLIENTS: usize = 26;
const STREAMS_PER_CLIENT: usize = 20;

fn slots_request(name: &str) -> SubscribeRequest {
    SubscribeRequest {
        slots: HashMap::from([(
            name.to_string(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: None,
                interslot_updates: Some(true),
            },
        )]),
        ..Default::default()
    }
}

#[test]
fn subscriptions_beyond_the_old_blocking_pool_cap_are_served() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Arc::new(Bridge::new());
    let handle = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge),
    )
    .expect("spawn bm-stream plugin");
    let addr = handle.local_addr();

    {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async move {
            let mut streams = Vec::with_capacity(CLIENTS * STREAMS_PER_CLIENT);
            for client_index in 0..CLIENTS {
                let mut client = GeyserClient::connect(format!("http://{addr}"))
                    .await
                    .expect("gRPC connect");
                for stream_index in 0..STREAMS_PER_CLIENT {
                    let name = format!("c{client_index}s{stream_index}");
                    let response = client
                        .subscribe(Request::new(stream_iter(vec![slots_request(&name)])))
                        .await
                        .expect("subscribe accepted");
                    streams.push((name, response.into_inner()));
                }
            }
            assert_eq!(streams.len(), 520);

            // Wait until every subscription registered on the hub.
            let registered = tokio::task::spawn_blocking({
                let bridge = Arc::clone(&bridge);
                move || {
                    let deadline = Instant::now() + DEADLINE;
                    while bridge.hub.subscriber_count() < 520 {
                        if Instant::now() > deadline {
                            return false;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    true
                }
            })
            .await
            .expect("registration probe");
            assert!(registered, "not all 520 subscriptions registered");

            // A burst of slot events every subscriber must observe, in
            // order, tagged with its own filter name.
            const EVENTS: u64 = 40;
            let publisher = tokio::task::spawn_blocking({
                let bridge = Arc::clone(&bridge);
                move || {
                    for slot in 0..EVENTS {
                        bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                            1000 + slot,
                            SlotPhase::Committed,
                        )));
                        bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                            1000 + slot,
                            SlotPhase::ConfirmedGate,
                        )));
                    }
                }
            });

            for (name, stream) in streams.iter_mut() {
                let mut last_slot = 0u64;
                let mut seen = 0usize;
                while seen < EVENTS as usize {
                    let update = tokio::time::timeout(DEADLINE, stream.message())
                        .await
                        .expect("update within deadline")
                        .expect("stream still open")
                        .expect("update ok");
                    assert_eq!(update.filters, [name.as_str()], "tagged for {name}");
                    match update.update_oneof.expect("oneof set") {
                        UpdateOneof::Slot(slot) => {
                            let status = SlotStatus::try_from(slot.status).unwrap();
                            // Per-client ordering across the confirmed
                            // statuses; processed bursts arrive per slot.
                            if status == SlotStatus::SlotConfirmed {
                                assert!(
                                    slot.slot > last_slot,
                                    "{name}: confirmed slot {} after {last_slot}",
                                    slot.slot
                                );
                                last_slot = slot.slot;
                                seen += 1;
                            }
                        }
                        other => panic!("expected a slot update, got {other:?}"),
                    }
                }
                assert_eq!(last_slot, 1000 + EVENTS - 1, "{name} reached the last slot");
            }

            publisher.await.expect("publisher");
        });
        // Runtime drop closes every connection before the plugin's
        // shutdown grace begins.
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}

#[test]
fn slow_account_consumer_is_evicted_loudly() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Arc::new(Bridge::new());
    let handle = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge),
    )
    .expect("spawn bm-stream plugin");
    let addr = handle.local_addr();

    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async move {
            let mut client = GeyserClient::connect(format!("http://{addr}"))
                .await
                .expect("gRPC connect");

            let mut request = SubscribeRequest::default();
            request.accounts.insert(
                "all".to_string(),
                bm_stream::proto::geyser::SubscribeRequestFilterAccounts::default(),
            );
            let response = client
                .subscribe(Request::new(stream_iter(vec![request])))
                .await
                .expect("accounts subscribe accepted");
            let mut stream = response.into_inner();

            // Wait for registration, then flood without reading. The
            // volumes are chosen to defeat intermediate buffering: the
            // client reads nothing, so the server's h2 send window closes,
            // the wire mpsc (256) fills, the pending deque grows past the
            // 64-batch bound, and the subscription must terminate loudly —
            // with the error queued BEHIND the backlog it already accepted.
            let registered = tokio::task::spawn_blocking({
                let bridge = Arc::clone(&bridge);
                move || {
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while bridge.accounts_hub.subscriber_count() == 0 {
                        if Instant::now() > deadline {
                            return false;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    true
                }
            })
            .await
            .expect("registration probe");
            assert!(registered, "account subscription never registered");

            let flood = tokio::task::spawn_blocking({
                let bridge = Arc::clone(&bridge);
                move || {
                    for slot in 0..4_000u64 {
                        let mut updates = vec![AccountUpdate {
                            pubkey: [slot as u8; 32],
                            lamports: slot,
                            owner: [9; 32],
                            executable: false,
                            rent_epoch: 0,
                            data: std::sync::Arc::from(vec![0u8; 1024].into_boxed_slice()),
                            write_version: 0,
                        }];
                        bridge.publish_account_updates(slot, &mut updates);
                    }
                }
            });

            // The client reads only now; it must observe the accepted
            // backlog and then the loud termination, never silence.
            let deadline = Instant::now() + DEADLINE;
            let mut delivered = 0usize;
            loop {
                let message = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(deadline),
                    stream.message(),
                )
                .await
                .expect("stream resolution within deadline");
                match message {
                    Ok(Some(_)) => {
                        delivered += 1;
                    }
                    Ok(None) => panic!("stream ended cleanly without the loud eviction"),
                    Err(status) => {
                        assert_eq!(
                            status.code(),
                            Code::ResourceExhausted,
                            "loud eviction, got: {status}"
                        );
                        break;
                    }
                }
            }
            assert!(
                delivered > 0,
                "the accepted backlog must be delivered before the eviction error"
            );

            flood.await.expect("flood publisher");
        });
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}
