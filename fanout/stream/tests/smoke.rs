//! End-to-end smoke tests over a real socket: spawn with a live bridge,
//! gRPC connect, and assert the served contract — slot subscriptions stream
//! bridge events, unary queries read the bridge view, and everything without
//! a data source fails closed.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bm_bridge::{BlockhashEntry, Bridge, BridgeEvent, SlotEvent, SlotPhase};
use bm_stream::proto::geyser::geyser_client::GeyserClient;
use bm_stream::proto::geyser::subscribe_update::UpdateOneof;
use bm_stream::proto::geyser::{
    CommitmentLevel, GetBlockHeightRequest, GetLatestBlockhashRequest, GetSlotRequest,
    GetVersionRequest, IsBlockhashValidRequest, PingRequest, SlotStatus, SubscribeDeshredRequest,
    SubscribeReplayInfoRequest, SubscribeRequest, SubscribeRequestFilterSlots,
};
use tokio_stream::iter as stream_iter;
use tonic::{Code, Request};

const TEST_HASH: [u8; 32] = [0xAB; 32];
const DEADLINE: Duration = Duration::from_secs(5);

fn seed(bridge: &Bridge) {
    bridge.view.set_committed_slot(11);
    bridge.view.set_confirmed_slot(10);
    bridge.view.set_root_slot(9);
    bridge.view.set_block_height(42);
    bridge.view.set_capitalization(1_000);
    bridge.view.push_blockhash(BlockhashEntry {
        hash: TEST_HASH,
        slot: 11,
        last_valid_block_height: 161,
    });
}

/// Block until the plugin's server side has registered a hub subscriber, so
/// subsequent publishes cannot race the subscription.
fn wait_for_subscriber(bridge: &Bridge) {
    let deadline = Instant::now() + DEADLINE;
    while bridge.hub.subscriber_count() == 0 {
        assert!(
            Instant::now() < deadline,
            "plugin never subscribed to the hub"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn slot_stream_and_unary_queries_serve_the_bridge() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Bridge::new();
    seed(&bridge);
    let handle = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge),
    )
    .expect("spawn bm-stream plugin");
    let addr = handle.local_addr();
    assert!(addr.port() != 0);

    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async move {
            let mut client = GeyserClient::connect(format!("http://{addr}"))
                .await
                .expect("gRPC connect");

            // ── unary methods read the view ────────────────────────────
            let pong = client
                .ping(Request::new(PingRequest { count: 7 }))
                .await
                .expect("ping served")
                .into_inner();
            assert_eq!(pong.count, 7);

            let processed = client
                .get_slot(Request::new(GetSlotRequest::default()))
                .await
                .expect("get_slot default commitment")
                .into_inner();
            assert_eq!(processed.slot, 11, "default commitment is processed");

            let confirmed = client
                .get_slot(Request::new(GetSlotRequest {
                    commitment: Some(CommitmentLevel::Confirmed as i32),
                }))
                .await
                .expect("get_slot confirmed")
                .into_inner();
            assert_eq!(confirmed.slot, 10);

            let finalized = client
                .get_slot(Request::new(GetSlotRequest {
                    commitment: Some(CommitmentLevel::Finalized as i32),
                }))
                .await
                .expect("get_slot finalized")
                .into_inner();
            assert_eq!(finalized.slot, 9);

            let height = client
                .get_block_height(Request::new(GetBlockHeightRequest::default()))
                .await
                .expect("get_block_height")
                .into_inner();
            assert_eq!(height.block_height, 42);

            let blockhash = client
                .get_latest_blockhash(Request::new(GetLatestBlockhashRequest::default()))
                .await
                .expect("get_latest_blockhash")
                .into_inner();
            assert_eq!(blockhash.slot, 11);
            assert_eq!(blockhash.blockhash, bs58::encode(TEST_HASH).into_string());
            assert_eq!(blockhash.last_valid_block_height, 161);

            let valid = client
                .is_blockhash_valid(Request::new(IsBlockhashValidRequest {
                    blockhash: bs58::encode(TEST_HASH).into_string(),
                    commitment: None,
                }))
                .await
                .expect("is_blockhash_valid")
                .into_inner();
            assert_eq!(valid.slot, 11);
            assert!(valid.valid, "42 <= 161");

            let version = client
                .get_version(Request::new(GetVersionRequest::default()))
                .await
                .expect("get_version")
                .into_inner();
            assert_eq!(
                version.version,
                concat!("bm-stream ", env!("CARGO_PKG_VERSION"))
            );

            // ── slot subscriptions stream bridge events ────────────────
            let request = SubscribeRequest {
                slots: HashMap::from([(
                    "smoke".to_string(),
                    SubscribeRequestFilterSlots {
                        interslot_updates: Some(true),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            };
            let response = client
                .subscribe(Request::new(stream_iter(vec![request])))
                .await
                .expect("slots-only subscribe accepted");
            let mut stream = response.into_inner();

            let publisher = std::thread::spawn({
                let bridge = Arc::clone(&bridge);
                move || {
                    wait_for_subscriber(&bridge);
                    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                        11,
                        SlotPhase::WindowComplete,
                    )));
                    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
                        12,
                        11,
                        SlotPhase::Committed,
                    )));
                    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                        12,
                        SlotPhase::ConfirmedGate,
                    )));
                    bridge
                        .hub
                        .publish(BridgeEvent::Slot(SlotEvent::new(11, SlotPhase::Rooted)));
                }
            });

            let expected = [
                (11, None, SlotStatus::SlotCompleted),
                (12, Some(11), SlotStatus::SlotProcessed),
                (12, None, SlotStatus::SlotConfirmed),
                (11, None, SlotStatus::SlotFinalized),
            ];
            for (expected_slot, expected_parent, expected_status) in expected {
                let update = tokio::time::timeout(DEADLINE, stream.message())
                    .await
                    .expect("update within deadline")
                    .expect("stream still open")
                    .expect("update ok");
                assert_eq!(update.filters, ["smoke"]);
                assert!(update.created_at.is_some());
                match update.update_oneof.expect("oneof set") {
                    UpdateOneof::Slot(slot) => {
                        assert_eq!(slot.slot, expected_slot);
                        assert_eq!(slot.parent, expected_parent);
                        assert_eq!(SlotStatus::try_from(slot.status).unwrap(), expected_status);
                    }
                    other => panic!("expected a slot update, got {other:?}"),
                }
            }

            // Exactly the published events: nothing else arrives.
            let quiet = tokio::time::timeout(Duration::from_millis(300), stream.message()).await;
            assert!(quiet.is_err(), "no further updates expected");

            publisher.join().expect("publisher thread");
        });
        // The test runtime drops here so the client's HTTP/2 connection closes
        // before the plugin handle's shutdown grace period begins.
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}

#[test]
fn unsupported_surfaces_fail_closed() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Bridge::new();
    let handle = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        bridge,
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

            let mut accounts = SubscribeRequest::default();
            accounts
                .accounts
                .insert("x".to_string(), Default::default());
            let status = client
                .subscribe(Request::new(stream_iter(vec![accounts])))
                .await
                .expect_err("accounts filter refused")
                .message()
                .to_string();
            assert!(
                status.contains("accounts"),
                "message names the filter: {status}"
            );

            let empty = client
                .subscribe(Request::new(stream_iter(vec![SubscribeRequest::default()])))
                .await
                .expect_err("empty request refused");
            assert_eq!(empty.code(), Code::InvalidArgument);

            let mut from_slot = SubscribeRequest::default();
            from_slot
                .slots
                .insert("s".to_string(), SubscribeRequestFilterSlots::default());
            from_slot.from_slot = Some(100);
            let status = client
                .subscribe(Request::new(stream_iter(vec![from_slot])))
                .await
                .expect_err("from_slot refused")
                .message()
                .to_string();
            assert!(
                status.contains("from_slot"),
                "message names from_slot: {status}"
            );

            let deshred = client
                .subscribe_deshred(Request::new(stream_iter(vec![
                    SubscribeDeshredRequest::default(),
                ])))
                .await
                .expect_err("deshred refused")
                .code();
            assert_eq!(deshred, Code::Unimplemented);

            let replay_info = client
                .subscribe_replay_info(Request::new(SubscribeReplayInfoRequest::default()))
                .await
                .expect_err("replay info refused")
                .code();
            assert_eq!(replay_info, Code::Unimplemented);

            let bad_hash = client
                .is_blockhash_valid(Request::new(IsBlockhashValidRequest {
                    blockhash: "!!!not-base58".to_string(),
                    commitment: None,
                }))
                .await
                .expect_err("non-base58 blockhash refused")
                .code();
            assert_eq!(bad_hash, Code::InvalidArgument);

            let missing = client
                .get_latest_blockhash(Request::new(GetLatestBlockhashRequest::default()))
                .await
                .expect_err("no blockhash observed yet")
                .code();
            assert_eq!(missing, Code::NotFound);
        });
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}
