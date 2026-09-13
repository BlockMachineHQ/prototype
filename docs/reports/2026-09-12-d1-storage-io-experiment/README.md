# D1 real-write-shape I/O experiment — 2026-09-12

## Decision

Linux io_uring/O_DIRECT works on D1 and batched submissions materially outperform
depth1 in this experiment. **No current-store replacement or replay speedup is
established.** The current mmap writer wins the measured commit phase in this
empty-store, cache-friendly workload. Representative cache pressure, backing-read
service, persistent indexing and reclamation remain necessary comparisons before
selecting a full-engine implementation.

## Inputs and method

- Input: [completed real rooted-write shapes](../2026-09-12-d1-storage-write-shape/README.md),
  SHA256 `e710c0b7eb76d56cd87e1ae3565ff5e22e0c16a590ffc644c259400ea38253f7`.
- Identical120 roots, keys, data lengths and deletes across all cases. Payloads
  are deterministic synthetic blake3 XOF output seeded by key and modification
  slot, not original account contents.
- Benchmark source: `lib/store/examples/write_shape_io.rs`; provenance runner:
  `ops/run-storage-io-bench.py`. Linux release build and example clippy passed.
- The example uses the existing lockfile pin io-uring0.7.14 as a Linux-only dev
  dependency. No package version changed. Initial selection of0.7.11 failed
  dependency resolution against Agave's existing requirement; corrected by
  inspecting and reusing Cargo.lock's0.7.14 identity.
- Isolated checkout `/home/bm/prototype-storage-io-bench` at d2a4fd4 plus the
  captured source diff. It never replaces the replay checkout's executable.
- D1 replay PID584566 clean-stopped with exit0 and verified checkpoint before
  timing; the runner refuses a live bm process. Tests run one at a time on fresh
  child directories of `/home/bm/.blockmachine/logs`.
- Bounds: trace16MiB/256 frames, per-frame payload128MiB and aligned buffer128MiB,
  packed output8GiB, queue depth1..128. Each request is at most64KiB. Required
  alignment is exercised with4096-aligned offsets/buffers and real O_DIRECT;
  unsupported/short/error completions fail the isolated experiment.

`store` executes the current AccountsStore path (including the measured sync and
buffering fixes), starts with no snapshot base, and verifies final live and
deleted accounts against the deterministic expected state, including modification
slots and metadata. `direct` packs records contiguously within each root, rounds
only the root tail to4KiB, and writes through io_uring in bounded groups. It then
reads all packed bytes through io_uring/O_DIRECT and checks their blake3 digest.
**Direct mode is append-only transport, without a persistent index or reclamation.**

Setup, synthetic-data generation, commit, readback verification and final sync
are separately timed. The final sync is after verification in both modes; earlier
writeback can overlap verification. Current-store sync includes its synthetic
checkpoint/index, while direct sync has no such index. These are deliberately
different store surfaces, not equivalent crash/restart or read-performance tests.

## Results

All cases write the same logical live records,1,187,061,089 encoded bytes. Root
packing rounds this to1,187,319,808 bytes, versus the modeled2,376,241,152 bytes
for individually4KiB-padded records. `packed_bytes` in store-mode output is this
comparison model, not its actual on-disk allocation or physical write traffic.

| Case, execution order | Commit seconds | Verification seconds | Final sync seconds |
|---|---:|---:|---:|
| store-1 |1.4368 |0.1843 |0.8128 |
| direct depth1 |12.0770 |7.7612 |0.0016 |
| direct depth32 |2.2110 |1.4875 |0.0082 |
| direct depth8 |4.2505 |3.1308 |0.0002 |
| direct depth64 |2.0799 |1.0833 |0.0059 |
| store-2 |1.5018 |0.2155 |0.7904 |
| direct depth32 repeat |2.6200 |1.5210 |0.0047 |

Every case exited0 and passed readback. Setup was0.006–0.013s and synthetic-data
generation0.277–0.304s. Depth32 variability is large enough that this small sweep
does not select32 versus64 as a production depth. Direct reads verify all
historical packed bytes; store reads verify only final account state, so their
verification times cannot be compared as account-read throughput.

The packed direct path has no file-backed write faults, but completing device
writes still costs more than copying into hot mmap pages in this fixture. The
roughly12–13ms/root current-store commit here is much smaller than the live
root-barrier observations. The fixture omits existing delta residency and replay
memory pressure, overlay/cache publication and required read service. It does
not recreate the live bottleneck or justify a causal end-to-end speedup claim.

Raw JSON results alongside this report retain commands, revision/diff, executable
and trace hashes, return codes, UTC envelopes and host CPU/memory/disk endpoints.
Benchmark scratch directories are synthetic artifacts, not reusable runtime
stores. No benchmark output is installed into the default ledger.
