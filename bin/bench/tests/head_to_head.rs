//! Offline integration: two in-process bm-stream servers over live
//! bridges, fed the same slot lifecycles with a fixed stagger, must declare
//! the earlier side the head-to-head winner with the expected median lead.
//! Exercises the real client path — connect, subscribe, arrival stamping,
//! window gating, comparison, and rendering — with no network dependency.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use bm_bench::collect::{BenchOpts, EndpointConfig, Side, run_bench};
use bm_bench::report::{Report, Verdict};
use bm_bench::status::StatusKey;
use bm_bridge::{Bridge, BridgeEvent, SlotEvent, SlotPhase};

/// How much later B hears each event than A.
const STAGGER_MS: u64 = 40;
/// Slots fed to both bridges.
const SHARED_SLOTS: u64 = 12;

fn config(side: Side, label: &str, addr: SocketAddr) -> EndpointConfig {
    EndpointConfig {
        side,
        label: label.to_owned(),
        display: format!("http://{addr}"),
        uri: format!("http://{addr}"),
        x_token: None,
    }
}

fn wait_subscribers(a: &Bridge, b: &Bridge) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while a.hub.subscriber_count() == 0 || b.hub.subscriber_count() == 0 {
        assert!(
            Instant::now() < deadline,
            "bench never subscribed to both hubs"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Publish the observable lifecycle for one slot: committed (processed)
/// then confirmed-gate (confirmed).
fn publish(bridge: &Bridge, slot: u64) {
    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
        slot,
        SlotPhase::Committed,
    )));
    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
        slot,
        SlotPhase::ConfirmedGate,
    )));
}

#[test]
fn staggered_bm_stream_pair_declares_early_side_winner() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge_a = Arc::new(Bridge::new());
    let bridge_b = Arc::new(Bridge::new());
    let server_a = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge_a),
    )
    .expect("spawn server A");
    let server_b = bm_stream::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        Arc::clone(&bridge_b),
    )
    .expect("spawn server B");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let run = runtime.block_on(async {
        let bench = tokio::task::spawn(run_bench(
            config(Side::A, "A", server_a.local_addr()),
            config(Side::B, "B", server_b.local_addr()),
            BenchOpts {
                duration: Duration::from_secs(3),
                progress_every: None,
            },
        ));

        let publisher = {
            let (bridge_a, bridge_b) = (Arc::clone(&bridge_a), Arc::clone(&bridge_b));
            thread::spawn(move || {
                wait_subscribers(&bridge_a, &bridge_b);
                // Settle past the both-live gate so nothing straddles t0.
                thread::sleep(Duration::from_millis(300));
                for slot in 0..SHARED_SLOTS {
                    let slot = 1000 + slot;
                    publish(&bridge_a, slot);
                    thread::sleep(Duration::from_millis(STAGGER_MS));
                    publish(&bridge_b, slot);
                    thread::sleep(Duration::from_millis(200 - STAGGER_MS));
                }
                // Coverage-only slots: processed on one side each.
                bridge_a.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                    1999,
                    SlotPhase::Committed,
                )));
                bridge_b.hub.publish(BridgeEvent::Slot(SlotEvent::new(
                    2999,
                    SlotPhase::Committed,
                )));
                // One rooted (finalized) pair, staggered like the rest.
                bridge_a
                    .hub
                    .publish(BridgeEvent::Slot(SlotEvent::new(1000, SlotPhase::Rooted)));
                thread::sleep(Duration::from_millis(STAGGER_MS));
                bridge_b
                    .hub
                    .publish(BridgeEvent::Slot(SlotEvent::new(1000, SlotPhase::Rooted)));
            })
        };

        let run = bench.await.expect("bench task").expect("bench window");
        publisher.join().expect("publisher thread");
        run
    });

    assert_eq!(run.a_ended, None, "A stream must survive the window");
    assert_eq!(run.b_ended, None, "B stream must survive the window");

    let report = Report::compare(&run, 1.0);

    let Verdict::Winner {
        label,
        first,
        common,
        median_ahead_ms,
    } = report.verdict(StatusKey::Processed)
    else {
        panic!("expected a processed winner");
    };
    assert_eq!(
        (label.as_str(), first, common),
        ("A", SHARED_SLOTS as usize, SHARED_SLOTS as usize)
    );
    let median = median_ahead_ms.expect("median lead");
    assert!(
        (median - STAGGER_MS as f64).abs() <= 15.0,
        "median lead {median} ms should track the {STAGGER_MS} ms stagger"
    );

    let processed = report.row(StatusKey::Processed).expect("processed row");
    assert_eq!(processed.a_only, 1, "slot 1999 is A-only");
    assert_eq!(processed.b_only, 1, "slot 2999 is B-only");
    assert_eq!(processed.a_first, SHARED_SLOTS as usize);
    assert_eq!(processed.ties, 0);

    let confirmed = report.row(StatusKey::Confirmed).expect("confirmed row");
    assert_eq!(confirmed.common, SHARED_SLOTS as usize);
    let finalized = report.row(StatusKey::Finalized).expect("finalized row");
    assert_eq!(finalized.common, 1);
    assert!(
        !report.has_status(StatusKey::Completed),
        "no window-complete events published"
    );

    let text = report.render(StatusKey::Processed);
    assert!(
        text.contains(&format!(
            "winner (processed): A — first on {}/{} common slots",
            SHARED_SLOTS, SHARED_SLOTS
        )),
        "{text}"
    );
    assert!(text.contains("52%"), "confirmed caveat present: {text}");

    drop((server_a, server_b));
    assert!(!exit.load(Ordering::Relaxed));
}
