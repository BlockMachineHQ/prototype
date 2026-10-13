# Repair window lock-scope reduction — October 14, 2026

## Identity

Local implementation on `fix/repair-window-lock-scope`, based on clean `v0.1`
`a925037b082125ae2410421924d01d77b256d196`. Agave remains pinned to
`81df517003e157faf79b712424ba2c58550f4fd6`; its Cargo checkout was verified before
comparison. Measurements below compare that BM parent with this working patch,
not a deployed or published revision.

## Implementation

- `ShredWindow::repair_targets` captures eligible candidates under the window
  mutex and enumerates missing indexes after releasing it. Snapshots contain
  repair identities, received-index vectors and scalar bounds, not payloads,
  FEC buffers or entire slot structures. The contiguous primary prefix is
  omitted from the copied index range.
- Candidate filtering precedes the result cap, preserving duplicate-first and
  frontier-first ordering, confirmed-gap exclusions, stale-selection behavior,
  shared heads, disconnected-fragment discovery bounds and zero budgets. Gap
  enumeration walks sorted received indexes instead of repeatedly querying a
  tree for every numeric index. Duplicate ranges retain per-range limits and
  ordered deduplication before the final cap.
- Response batches capture root/filter context once. Payload validation and
  Merkle extraction run outside the window mutex; per-candidate identity checks
  still take it. Decode performs full insertion-time validation, including the
  current filter, root, selection, generation and duplicate ticket. An obsolete
  snapshot can cause an unnecessary request/check, but cannot authorize stale
  insertion. FEC eligibility remains outside the lock with its existing 250-ms
  observation semantics.
- Window lock profiling samples every planning acquisition and one in 64
  admission/insertion acquisitions. Guards unlock before accumulating sampled
  timings. Decode emits them at its reporting cadence; no metrics-registry
  registration occurs in the per-shred critical section.

This follows Agave's separation of repair reads from insertion more closely,
while retaining BM's in-memory window and its existing insertion-time fences.
It does not establish equivalence of overall repair scheduling with Agave.

## Matched local measurement

Host: local Apple Silicon macOS, release build, Rust `1.99.0`. The identical
ignored `repair_lock_benchmark` fixture ran first on the parent in a temporary
detached worktree, then on the patch, sequentially. The temporary worktree was
restored and removed afterwards. Both used the same dependency lock and target
directory. Each shape uses 128 slots and synthetic 4,096-index metadata. These
are index-shape microbenchmarks, not a replay or shred-recovery throughput test.

The isolated wall samples use 10 warmups and 100 measured calls. Contention
uses 100 ticks at 10-ms intervals (10x production repair planning cadence),
with a competing thread probing the same mutex and then inserting an actual
duplicate shred every 100 microseconds plus execution/scheduling overhead.
Admission uses 128 checks per tick; its isolated wall column is per response.
The admission fixture invokes the test adapter, which additionally captures
context per response rather than amortizing it across the production batch.

| Shape | Parent median call | Patch median call | Parent contender p99 wait | Patch contender p99 wait |
|---|---:|---:|---:|---:|
| Dense prefix, late gap | 6.654 ms | 0.018 ms | 6.156 ms | 0.083 µs |
| Dense indexes, early gap | 6.362 ms | 1.806 ms | 5.717 ms | 0.821 ms |
| Sparse indexes | 0.072 ms | 0.017 ms | 0.125 µs | 0.084 µs |
| Explicit duplicate, dense primary | 6.297 ms | 1.811 ms | 6.015 ms | 0.825 ms |
| Response admission | 7.375 µs | 7.375 µs | 1.104 ms | 0.125 µs |

The contender produced 3,008–8,087 samples per parent shape and 7,411–8,266 per
patch shape. Its insertion p99 was roughly 16–17 µs on both revisions. This is
not an independent decode latency claim: the probe immediately preceding each
insertion absorbs much of the contention. The probe's wait is the relevant
contention measurement. Sleep granularity and scheduling affect these results;
sub-microsecond percentiles should not be interpreted as stable speedup ratios.

A separate `repair_capture_benchmark`, 100 iterations on the patch's dense
early-gap shape, measured mean capture wall **1.003 ms**, off-lock finish wall
**0.827 ms**, and **2,097,152 bytes** of received-index vector capacity per
128-slot snapshot. The byte count excludes scalar/vector headers, candidates,
output allocations and allocator overhead. Capture includes mutex acquisition
and profiling bookkeeping, not just hold time. Copying many dense indexes still
costs time under the mutex; the target cap is not a constant-time lock guarantee.
Snapshots are per call and are released as planning finishes, rather than
retained in the insertion path.

Reproduce:

```sh
cargo test -p bm-shred --release --locked repair_lock_benchmark -- --ignored --nocapture
cargo test -p bm-shred --release --locked repair_capture_benchmark -- --ignored --nocapture
```

## Correctness and gate

The initial existing suite passed all 105 tests. The next focused suite passed
110 tests with the manual benchmark ignored, including exhaustive small-index
gap equivalence, duplicate priority/deduplication, concurrent completion while a
snapshot is retained, cap-after-filtering, and prepared-response root/generation/
filter rechecks. Existing signed-shred tests cover sibling promotion, duplicate
ticket fencing, unknown discovery and repair-only completion.

`RUSTUP_TOOLCHAIN=1.96.1 make gate` passed formatting and workspace all-target
checking, but stopped at pre-existing replay `nonminimal_bool` Clippy errors in
`driver.rs:5654–5656`, `feed.rs:994–995` and `fees.rs:92–93`. The same lint in the
touched repair response expiry check was addressed with the equivalent
`is_none_or` expression. Rust 1.99 additionally reports a pre-existing
`AtomicU64::fetch_update` deprecation in `next_generation`; no global toolchain
selection or dependency pin was changed. The remaining gate components were
checked separately on installed Rust 1.96.1:

- `cargo +1.96.1 clippy -p bm-shred --all-targets --locked -- -D warnings`: passed.
- `RUSTUP_TOOLCHAIN=1.96.1 make test build profile-selftest`: passed. All workspace
  release tests and doctests passed, including 111 shred tests (two manual
  benchmarks ignored), 480 replay tests (five existing manual ignores), the
  workspace release build and both profiler selftests. The new sampled-guard
  test also verifies unlock on return and acquisition sampling.
- Both ignored repair benchmarks were run explicitly on Rust 1.99 as described
  above. They are measurements, not timing-threshold assertions in the gate.
- `git diff --check`: passed.

## Live follow-up

Use `bm_shred_window_lock_samples_total`, `bm_shred_window_lock_wait_ns_total`
and `bm_shred_window_lock_hold_ns_total`, labeled by `operation` (`repair_plan`,
`repair_admission`, `insert`). Divide wait/hold counter rates by the matching
sample rate to obtain sampled means in nanoseconds. The `max_wait_ns` and
`max_hold_ns` gauges report sampled maxima since the previous decode report,
not all-acquisition maxima. Independently accumulated counters can straddle a
report boundary; use multi-report windows for ratios.

Matched live validation still needs repair requests, useful insertions and
completions, queue/drop rates, replay advancement, CPU and memory alongside
these lock samples. The local benchmark supports lock-scope improvement, not
live replay performance acceptance or closure of an Agave-alignment phase.
