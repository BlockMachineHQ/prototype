// Kept independent of the new snapshot API so the identical fixture can also
// run against the parent revision. Synthetic index shapes isolate planning;
// the contention worker performs real (duplicate) shred insertion.
use super::*;
use std::{
    hint::black_box,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

fn percentile(samples: &mut [u128], percent: usize) -> u128 {
    samples.sort_unstable();
    samples[(samples.len() * percent).div_ceil(100).saturating_sub(1)]
}

#[test]
#[ignore = "manual matched-revision lock contention benchmark"]
fn repair_lock_benchmark() {
    for shape in ["late_gap", "early_gap", "sparse", "duplicate", "admission"] {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let mut reply = None;
        for slot in 20..148 {
            let (_, data, _) = build_shreds(slot, slot - 1, false, 0);
            window.insert_payload(data[0].payload()).unwrap();
            if slot == 20 {
                reply = Some(data[0].payload().to_vec());
            }
            if shape != "admission" {
                let mut inner = window.inner.lock().unwrap();
                let meta = inner.slots.get_mut(&slot).unwrap();
                // Large but protocol-valid index bounds; no payload copies are
                // needed to benchmark the repair planner's index-only reads.
                meta.last_index = Some(4095);
                meta.received_height = 4096;
                meta.received = match shape {
                    "late_gap" => (0..4095).collect(),
                    "early_gap" | "duplicate" => (0..4096).filter(|i| *i != 1).collect(),
                    _ => [0, 4095].into(),
                };
                meta.consumed = if shape == "late_gap" { 4095 } else { 1 };
            }
        }
        if shape == "duplicate" {
            window.set_repair_selection(RepairSelection {
                root: 19,
                duplicate_repairs: (20..148).map(|slot| (slot, Hash::new_unique())).collect(),
                ..Default::default()
            });
        }
        let reply = reply.unwrap();
        let version = window.repair_version(20, layout::get_merkle_root(&reply).unwrap());
        let operation = || {
            if shape == "admission" {
                black_box(window.repair_response_matches(&reply, version));
            } else {
                black_box(window.repair_targets(128, 128, 0, &[]));
            }
        };
        for _ in 0..10 {
            operation();
        }
        let mut wall = Vec::new();
        for _ in 0..100 {
            let start = Instant::now();
            operation();
            wall.push(start.elapsed().as_nanos());
        }
        let p50 = percentile(&mut wall, 50);
        let p99 = percentile(&mut wall, 99);
        let stop = AtomicBool::new(false);
        let barrier = std::sync::Barrier::new(2);
        let (mut waits, mut inserts, iterations) = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut waits = Vec::new();
                let mut inserts = Vec::new();
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    let guard = window.inner.lock().unwrap();
                    let wait = start.elapsed().as_nanos();
                    drop(guard);
                    waits.push(wait);
                    let start = Instant::now();
                    window.insert_payload(&reply).unwrap();
                    inserts.push(start.elapsed().as_nanos());
                    std::thread::sleep(Duration::from_micros(100));
                }
                (waits, inserts)
            });
            barrier.wait();
            // Same offered load on both revisions: 100 planning ticks/s (10x
            // production) or 128 response checks/tick. Avoid an unfair-mutex
            // saturation loop starving the contender for the entire run.
            let iterations = 100;
            for _ in 0..iterations {
                let tick = Instant::now();
                for _ in 0..if shape == "admission" { 128 } else { 1 } {
                    operation();
                }
                std::thread::sleep(Duration::from_millis(10).saturating_sub(tick.elapsed()));
            }
            stop.store(true, Ordering::Relaxed);
            let (waits, inserts) = worker.join().unwrap();
            (waits, inserts, iterations)
        });
        assert!(!waits.is_empty());
        let wait_p99 = percentile(&mut waits, 99);
        let insert_p99 = percentile(&mut inserts, 99);
        eprintln!(
            "repair_lock_benchmark shape={shape} plan_or_admit_p50_ns={p50} p99_ns={p99} contended_wait_p99_ns={wait_p99} wait_max_ns={} insert_p99_ns={insert_p99} insert_max_ns={} contender_samples={} iterations={iterations}",
            waits.last().unwrap(),
            inserts.last().unwrap(),
            waits.len()
        );
        fs::remove_dir_all(dir).unwrap();
    }
}
