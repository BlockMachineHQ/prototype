//! End-to-end smoke tests over a real socket: spawn with a live bridge,
//! gRPC connect, and assert the served contract — slot subscriptions stream
//! bridge events, account subscriptions stream net write-set batches, unary
//! queries read the bridge view, and everything without a data source fails
//! closed.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bm_bridge::{
    AccountReadError, AccountUpdate, BankAccountReader, BankBlockhash, BankIdentity, BankSnapshot,
    Bridge, BridgeAccount, BridgeEvent, Commitment, SlotEvent, SlotPhase,
};
use bm_stream::proto::geyser::geyser_client::GeyserClient;
use bm_stream::proto::geyser::subscribe_update::UpdateOneof;
use bm_stream::proto::geyser::{
    CommitmentLevel, GetBlockHeightRequest, GetLatestBlockhashRequest, GetSlotRequest,
    GetVersionRequest, IsBlockhashValidRequest, PingRequest, SlotStatus, SubscribeDeshredRequest,
    SubscribeReplayInfoRequest, SubscribeRequest, SubscribeRequestFilterAccounts,
    SubscribeRequestFilterAccountsFilter, SubscribeRequestFilterSlots,
};
use tokio_stream::iter as stream_iter;
use tonic::{Code, Request};

const TEST_HASH: [u8; 32] = [0xAB; 32];
const DEADLINE: Duration = Duration::from_secs(5);

struct Empty;
impl BankAccountReader for Empty {
    fn get(&self, _: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        Ok(None)
    }
}

fn bank(slot: u64) -> Arc<BankSnapshot> {
    Arc::new(
        BankSnapshot::new(
            BankIdentity {
                slot,
                bank_hash: [slot as u8; 32],
            },
            Some(slot - 1),
            slot + 31,
            1_000,
            vec![BankBlockhash {
                hash: if slot == 11 {
                    TEST_HASH
                } else {
                    [slot as u8; 32]
                },
                last_valid_block_height: slot + 150,
            }],
            Arc::new(Empty),
        )
        .unwrap(),
    )
}

fn seed(bridge: &Bridge) {
    for (level, slot) in [
        (Commitment::Processed, 11),
        (Commitment::Confirmed, 10),
        (Commitment::Finalized, 9),
    ] {
        bridge.publish_bank(level, bank(slot), None).unwrap();
    }
}

/// Block until the plugin's server side has registered a hub subscriber, so
/// subsequent publishes cannot race the subscription.
fn wait_for_subscriber(bridge: &Bridge) {
    wait_for(
        || bridge.hub.subscriber_count(),
        "plugin never subscribed to the hub",
    );
}

/// Same for the accounts hub (an accounts-only subscription registers there
/// and not on the slot hub).
fn wait_for_account_subscriber(bridge: &Bridge) {
    wait_for(
        || bridge.accounts_hub.subscriber_count(),
        "plugin never subscribed to the accounts hub",
    );
}

fn wait_for(count: impl Fn() -> usize, message: &str) {
    let deadline = Instant::now() + DEADLINE;
    while count() == 0 {
        assert!(Instant::now() < deadline, "{message}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn disabled_speculation_suppresses_processed_even_for_interslot_subscribers() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Bridge::with_processed_events(false);
    let handle = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        exit.clone(),
        bridge.clone(),
    )
    .unwrap();
    let addr = handle.local_addr();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut client = GeyserClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        let request = SubscribeRequest {
            slots: HashMap::from([(
                "strict".into(),
                SubscribeRequestFilterSlots {
                    interslot_updates: Some(true),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        let mut stream = client
            .subscribe(stream_iter(vec![request]))
            .await
            .unwrap()
            .into_inner();
        wait_for_subscriber(&bridge);
        // Exercise bootstrap, advancing and regressing processed pointers. All
        // remain real internal selections, none becomes a SLOT_PROCESSED event.
        seed(&bridge);
        for slot in [12, 11, 13] {
            bridge
                .publish_bank(Commitment::Processed, bank(slot), None)
                .unwrap();
        }
        assert_eq!(
            bridge.pin_bank(Commitment::Processed).unwrap().bank.slot(),
            13
        );
        for phase in [SlotPhase::Confirmed, SlotPhase::Rooted] {
            bridge
                .hub
                .publish(BridgeEvent::Slot(SlotEvent::new(12, phase)));
        }
        for status in [SlotStatus::SlotConfirmed, SlotStatus::SlotFinalized] {
            let message = tokio::time::timeout(DEADLINE, stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Some(UpdateOneof::Slot(event)) = message.update_oneof else {
                panic!("slot update required")
            };
            assert_eq!(event.slot, 12);
            assert_eq!(event.status, status as i32);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stream.message())
                .await
                .is_err()
        );
    });
    exit.store(true, Ordering::Relaxed);
    drop(runtime);
    drop(handle);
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

            for (level, slot) in [
                (CommitmentLevel::Confirmed, 10),
                (CommitmentLevel::Finalized, 9),
            ] {
                let commitment = Some(level as i32);
                let height = client
                    .get_block_height(GetBlockHeightRequest { commitment })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(height.block_height, slot + 31);
                let latest = client
                    .get_latest_blockhash(GetLatestBlockhashRequest { commitment })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(latest.slot, slot);
                assert_eq!(
                    latest.blockhash,
                    bs58::encode([slot as u8; 32]).into_string()
                );
                assert_eq!(latest.last_valid_block_height, slot + 150);
                let valid = client
                    .is_blockhash_valid(IsBlockhashValidRequest {
                        commitment,
                        blockhash: latest.blockhash,
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(valid.slot, slot);
                assert!(valid.valid);
                let wrong_branch = client
                    .is_blockhash_valid(IsBlockhashValidRequest {
                        commitment,
                        blockhash: bs58::encode(TEST_HASH).into_string(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(wrong_branch.slot, slot);
                assert!(!wrong_branch.valid);
            }
            let commitment = Some(99);
            assert_eq!(
                client
                    .get_slot(GetSlotRequest { commitment })
                    .await
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
            assert_eq!(
                client
                    .get_block_height(GetBlockHeightRequest { commitment })
                    .await
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
            assert_eq!(
                client
                    .get_latest_blockhash(GetLatestBlockhashRequest { commitment })
                    .await
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
            assert_eq!(
                client
                    .is_blockhash_valid(IsBlockhashValidRequest {
                        commitment,
                        blockhash: bs58::encode(TEST_HASH).into_string()
                    })
                    .await
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );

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
                    bridge
                        .publish_bank(Commitment::Processed, bank(12), None)
                        .unwrap();
                    let sibling = Arc::new(
                        BankSnapshot::new(
                            BankIdentity {
                                slot: 12,
                                bank_hash: [99; 32],
                            },
                            Some(11),
                            43,
                            1_000,
                            vec![BankBlockhash {
                                hash: [99; 32],
                                last_valid_block_height: 193,
                            }],
                            Arc::new(Empty),
                        )
                        .unwrap(),
                    );
                    bridge
                        .publish_bank(Commitment::Processed, sibling, None)
                        .unwrap();
                    bridge
                        .publish_bank(Commitment::Processed, bank(11), None)
                        .unwrap();
                    assert!(
                        !bridge
                            .publish_bank(Commitment::Processed, bank(11), None)
                            .unwrap()
                    );
                    bridge
                        .hub
                        .publish(BridgeEvent::Slot(SlotEvent::new(12, SlotPhase::Confirmed)));
                    bridge
                        .hub
                        .publish(BridgeEvent::Slot(SlotEvent::new(11, SlotPhase::Rooted)));
                }
            });

            let expected = [
                (11, None, SlotStatus::SlotCompleted),
                (12, Some(11), SlotStatus::SlotProcessed),
                (12, Some(11), SlotStatus::SlotProcessed),
                (11, Some(10), SlotStatus::SlotProcessed),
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

            // Accounts filters are served now — but their unsupported
            // sub-conditions still fail closed at subscribe time.
            let mut token_state = SubscribeRequest::default();
            token_state.accounts.insert(
                "x".to_string(),
                SubscribeRequestFilterAccounts {
                    filters: vec![SubscribeRequestFilterAccountsFilter {
                        filter: Some(
                            bm_stream::proto::geyser::subscribe_request_filter_accounts_filter::Filter::TokenAccountState(true),
                        ),
                    }],
                    ..Default::default()
                },
            );
            let status = client
                .subscribe(Request::new(stream_iter(vec![token_state])))
                .await
                .expect_err("token_account_state refused")
                .message()
                .to_string();
            assert!(
                status.contains("token_account_state"),
                "message names the condition: {status}"
            );

            let mut transactions = SubscribeRequest::default();
            transactions
                .transactions
                .insert("x".to_string(), Default::default());
            let status = client
                .subscribe(Request::new(stream_iter(vec![transactions])))
                .await
                .expect_err("transactions filter refused")
                .message()
                .to_string();
            assert!(
                status.contains("transactions"),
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
            assert_eq!(missing, Code::Unavailable);
            assert_eq!(client.get_slot(GetSlotRequest::default()).await.unwrap_err().code(), Code::Unavailable);
            assert_eq!(client.get_block_height(GetBlockHeightRequest::default()).await.unwrap_err().code(), Code::Unavailable);
            assert_eq!(client.is_blockhash_valid(IsBlockhashValidRequest { blockhash: bs58::encode(TEST_HASH).into_string(), commitment: None }).await.unwrap_err().code(), Code::Unavailable);
        });
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}

#[test]
fn account_subscriptions_stream_net_write_sets() {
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

    let owner = [7; 32];
    let other_owner = [8; 32];

    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async move {
            let mut client = GeyserClient::connect(format!("http://{addr}"))
                .await
                .expect("gRPC connect");

            // Owner-filtered accounts-only subscription. No slots filter:
            // this exercises the accounts-only path (no slot-hub
            // subscription, no slot updates on the wire).
            let mut request = SubscribeRequest::default();
            request.accounts.insert(
                "owned".to_string(),
                SubscribeRequestFilterAccounts {
                    owner: vec![bs58::encode(owner).into_string()],
                    ..Default::default()
                },
            );
            let response = client
                .subscribe(Request::new(stream_iter(vec![request])))
                .await
                .expect("accounts-only subscribe accepted");
            let mut stream = response.into_inner();

            let publisher = std::thread::spawn({
                let bridge = Arc::clone(&bridge);
                move || {
                    wait_for_account_subscriber(&bridge);
                    // Slot 12's net delta: two changed accounts, only the
                    // owner-matching one is deliverable.
                    let mut batch = vec![
                        AccountUpdate {
                            pubkey: [1; 32],
                            lamports: 5,
                            owner,
                            executable: false,
                            rent_epoch: 3,
                            data: std::sync::Arc::from(vec![9, 9, 9].into_boxed_slice()),
                            write_version: 0,
                        },
                        AccountUpdate {
                            pubkey: [2; 32],
                            lamports: 6,
                            owner: other_owner,
                            executable: false,
                            rent_epoch: 0,
                            data: std::sync::Arc::from(vec![1].into_boxed_slice()),
                            write_version: 0,
                        },
                    ];
                    bridge.publish_account_updates(12, &mut batch);
                    // Slot 13: another owner-matching update — versions are
                    // global and keep advancing across batches.
                    let mut next = vec![AccountUpdate {
                        pubkey: [3; 32],
                        lamports: 7,
                        owner,
                        executable: true,
                        rent_epoch: 4,
                        data: std::sync::Arc::from(vec![].into_boxed_slice()),
                        write_version: 0,
                    }];
                    bridge.publish_account_updates(13, &mut next);
                }
            });

            // The matching update from slot 12.
            let update = tokio::time::timeout(DEADLINE, stream.message())
                .await
                .expect("update within deadline")
                .expect("stream still open")
                .expect("update ok");
            assert_eq!(update.filters, ["owned"]);
            assert!(update.created_at.is_some());
            match update.update_oneof.expect("oneof set") {
                UpdateOneof::Account(account) => {
                    assert_eq!(account.slot, 12);
                    assert!(!account.is_startup);
                    let info = account.account.expect("account info");
                    assert_eq!(info.pubkey, vec![1u8; 32]);
                    assert_eq!(info.lamports, 5);
                    assert_eq!(info.owner, owner.to_vec());
                    assert!(!info.executable);
                    assert_eq!(info.rent_epoch, 3);
                    assert_eq!(info.data, vec![9, 9, 9]);
                    assert_eq!(info.write_version, 0);
                    assert_eq!(info.txn_signature, None, "no per-tx attribution");
                }
                other => panic!("expected an account update, got {other:?}"),
            }

            // The matching update from slot 13 carries the next version.
            let update = tokio::time::timeout(DEADLINE, stream.message())
                .await
                .expect("update within deadline")
                .expect("stream still open")
                .expect("update ok");
            match update.update_oneof.expect("oneof set") {
                UpdateOneof::Account(account) => {
                    assert_eq!(account.slot, 13);
                    let info = account.account.expect("account info");
                    assert_eq!(info.pubkey, vec![3u8; 32]);
                    assert!(info.executable);
                    // Versions are stamped at publish for the WHOLE batch
                    // (slot 12 took 0 and 1; its second update was filtered
                    // but still consumed a version), so this is 2 — global
                    // and monotone, identical for every subscriber.
                    assert_eq!(info.write_version, 2);
                }
                other => panic!("expected an account update, got {other:?}"),
            }

            // The non-matching owner from slot 12 never arrives; nothing else
            // was published.
            let quiet = tokio::time::timeout(Duration::from_millis(300), stream.message()).await;
            assert!(quiet.is_err(), "filtered update never delivered");

            publisher.join().expect("publisher thread");
        });
    }

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}
