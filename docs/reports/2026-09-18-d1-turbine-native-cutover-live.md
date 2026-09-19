# D1 first live turbine run of the native cutover branch (2026-09-18/19)

Branch `bm-native-driver-cutover` at `eab2ef0`, host `bm-eu-d1`
(12 vCPU EPYC 9645, 31.34 GiB RAM, ext4 root), tmux sessions
`bm-d1-turbine-{2..17}`, logs `/tmp/bm-run{2..17}-console.log` on the host.
First Linux/live validation of the native executable cutover. ShredStream/F1
unavailable for the whole session, so ingress ran in **turbine** mode
(8→12 TVU sockets, advertised via gossip), catching up on repair as
predicted (3,000 verified repair peers; repair drives the window full).

## Result

Replay reached a **sustained ~1.2–1.3 slots/s** (measured
`bm_replay_executed_slots_total` over 10-minute windows) from a fresh
bootstrap ~14–18k slots behind tip, against cluster production of
~2.5–3.8 slots/s. The >3 slots/s goal was **not** reached; the measured
floors and the identified structural path are below. Total speedup of the
live pipeline across the session: ~60x (0.02 → 1.26 slots/s).

## Environment deltas applied on D1 (operator-authorized in this task)

- `ops/hosts/nftables.conf`: added `udp dport 8000-10000 accept`
  (applied with `sudo nft -f` on D1 only) — turbine TVU sockets.
- Launch: `--ingress turbine --gossip-host 0.0.0.0:8002 --repair-port 9001`,
  `--shred-ram-slots 2048 --shred-ram-bytes 2147483648`,
  `--account-view-bytes 12884901888` (12 GiB; the 4 GiB default exhausted
  during fast catch-up, see below), `--snapshot-peer GMy4…@89.42.231.33:8899`
  (pinned after two slow-peer watchdog aborts at 8–15 KB/s),
  `--tvu-recv-buffer-bytes 8388608` (rmem_max was already 128 MiB),
  `--replay-exec-threads 12` (no gain vs 8), env
  `BM_INDEX_PREFETCH_BYTES=33554432`, `BM_BASE_PREFETCH_BYTES=268435456`
  (this snapshot's base prefetch floor is 135,020,744 B; 128 MiB is refused).
- Deviation note: run 10's mid-download process ignored SIGTERM for >12 min
  (the streaming fetch has no mid-stream cancellation; documented boundary).
  With no checkpoint at stake and the store in this task's delete-authorized
  class, it was SIGKILLed and the partial store deleted.

## Bugs found and fixed (all landed on the branch)

1. **Linux gate flake → flock vs spawn windows** (`c88f4f7`): parallel
   `bm-store` tests failed ~30% on Linux with spurious `StoreError::Locked`.
   Root cause: a `posix_spawn`/fork child duplicates parent descriptors
   until exec; flock lives on the open file description, so an already
   dropped store's flock stays held through the exec window.
   `acquire_exclusive_lock` now retries WOULDBLOCK for 500 ms; a real second
   owner still fails loud. 0/30 failures after the fix at fd limit 1024
   (previously ~5/6). Also `bm` now raises RLIMIT_NOFILE soft→hard at
   startup like an Agave validator.
2. **Turbine ingress fatal after base admission** (`05330ce`): an unspecified
   `--gossip-host` left `ContactInfo::gossip()` None and TVU setup exited
   with "ContactInfo has no gossip socket". An unspecified gossip host now
   binds the wildcard while advertising the entrypoint-discovered public IP
   (152.53.86.48 on D1), matching native validators.
3. **Account-view byte accounting was O(all views' maps)** (`ed2b3d6`):
   `admit()/used()` scanned every view's anchors/writes on each handler
   store under the write lock. With children inheriting parent anchors back
   to the last root, the scan serialized scheduler handlers to ~47 tasks/s
   (~30–44 s slots, sessions ending only via the scheduler's 12 s timeout
   listener). Now per-State cached totals maintained by exact deltas;
   slots dropped to ~4.5 s immediately.
4. **4 GiB view budget exhausted during fast catch-up** (run 9 abort
   "shared RAM budget exhausted"): the conservative model charges every
   surviving view for inherited anchors; at ~38-slot root lag the sum
   exceeded 4 GiB. Raised the launch budget to 12 GiB (config, not code).
5. **Every read-only account load re-decoded from mmap** (`b44b5eb`):
   per-slot cold working sets (~1.5k txs, ~1.5k entries) cost seconds of
   decode/copy on the handler path. Added a bounded LRU of decoded values
   in the seam (half the view budget; every durable write evicts its key;
   bytes count toward `used()`). Slots dropped to ~0.5–0.8 s; sustained
   rate 1.2–1.3/s.

Diagnostic-only commits: live-runner wait observation, per-slot
publish/root/native timing split, bank-create cost and slot shape,
`BM_EXECUTION=rayon` comparison hatch.

## Measured floors at ~1.5k tx/slot (12 vCPU)

- `process_single_slot` ≈ 525–790 ms dominates the serial per-slot path
  (bank create 4–7 ms; feed publish/root phases < 500 ms each; no slow root
  refresh). CPU ~4.8/12 cores, disk ~0, major faults ~146/s — the slot is
  latency-bound, not throughput-bound.
- Inside a slot, ~1,850 tasks complete in ~1 s (~6 ms/task/handler wall,
  handlers ~90% off-CPU): the unified scheduler's single-thread dependency
  round trips (handler → scheduler thread → handler per completion) set the
  floor. `BM_EXECUTION=rayon` (batch-parallel native path) measured **1.12
  slots/s** — slightly worse, so the scheduler is not a regression; the
  serial slot pipeline is the constraint.
- Root cadence is ~1 root/slot; roots, refresh, publish, repair selection
  and window pruning all track the frontier cleanly (duplicate
  confirmations ~2 s behind execution; no mismatches; the earlier
  "confirmed-root drain timed out" shutdown failure did not recur once
  replay was healthy — it was a crawl symptom).

## Path to >3 slots/s (not implemented)

Overlap slot pipelines: the feed executes strictly one slot at a time
("serial coordinator") through one scheduler session, so per-slot latency
serializes 1:1 into replay rate. Native validators overlap verification of
slot N+1..N+k across pooled scheduler sessions. Matching that in
`lib/replay` (multiple concurrent completion candidates, out-of-order
freeze, ordered root/publication) is the structural change the 3/s target
requires; per-slot floor would need ≤333 ms, below the measured ~600 ms
native floor on this host for this workload.

## Validation

- Full local `make gate` green at `eab2ef0` (fmt, provenance, check,
  strict clippy, tests, release build; 29 ok suites, 0 failed).
- D1 `make gate` green at `c88f4f7` mid-session; final-tip gate re-run
  recorded in `/tmp/bm-gate-final.log` on D1.
- Clean stop with verified checkpoint succeeded on runs 12, 13, 14, 15, 16,
  17 (make stop rc=0; `~/.blockmachine/ledger/extracted/db/state.bin`).
  The store remains on D1 in clean resumable state at root ≈ 448235,4xx
  from run 17 (unified engine, eab2ef0).
- Two pre-existing flaky test families were observed and are NOT caused by
  this session's changes (reproduced with them stashed): the shutdown
  scheduler-teardown race (`live_unified_scheduler_roots…`,
  `invalid_poh…` ordering) and slow-peer watchdog aborts (transient peers).
