# Bounded slab delta — the storage soak fix

> **Current work boundary:** [Agave replay alignment](agave-replay-alignment.md)
> defers account-layer optimization until RA-5, after baseline assessment and
> explicit design approval in [STATUS](../../STATUS.md). Historical allocator
> plans and benchmark results below do not bypass that gate through root/rebase work.

> **Document class:** landed rationale plus historical plan. Current allocator,
> schema, metrics, and failure behavior come from `lib/store/src/` and its tests.
> Acceptance criteria below do not authorize a host run.
>
> **2026-08-16 schema-v10 `v0.1` baseline:** the bounded slab/free-list
> allocator remains because append-only churn previously reached 419 GB. Crash
> generations do not. Readers now retain their pubkey shard read lock through the
> owned mmap copy; the writer obtains the shard write lock, repoints the index,
> and immediately recycles the old slot. This removes crossbeam epochs, deferred
> callbacks, Loc generations/retries, pending-free accounting, and generation
> pins while preserving the measured workload-capacity plateau. Free-lists still
> rebuild only after a clean shutdown checkpoint.
>
> **2026-08-07 schema-v9 integration:** integrated `wip` removes a deleted
> key entirely when it is absent from the immutable base and retains `Loc::Tomb`
> only to shadow a base row. Generation writes serialize directly from held
> shard guards through a hashing writer, eliminating the flattened index and two
> full serialization buffers. v8 stores rebuild rather than migrate. The exact
> cold run validated those mechanisms but failed the 32-GiB memory envelope; see
> `docs/reports/2026-08-06-store-v9-cold-memory-guard.md` and Backlog #36.
>
> **2026-07-27 memory-envelope qualification:** "bounded" still does not bound
> delta-index cardinality. Exact baseline `a6d0682` OOMed with 20.19M indexed
> keys, including 12.22M tombstones; a uniform sample projects about 9.49M
> tombstones whose keys are absent from the immutable base and therefore need
> not remain indexed. Generation persistence also flattens the complete sharded
> index and holds two full serialization buffers before opening `state.bin.tmp`,
> producing an estimated ~3.5-GiB transient for the 903-MB generation. Both OOM
> runs ended at `durable + 512 + 64 + 1`. Crash-safe tombstone removal,
> preallocation, direct-to-temp serialization, and all-memory telemetry are
> `wip-oom` work →
> [terminal report](../reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
>
> **2026-07-13 Phase-2 update:** qualification (2) below is superseded. The
> allocator remains a workload reuse plateau, but durability is now periodic COW:
> every Loc referenced by the last checksummed state generation is held out of
> reuse/unlink until a newer generation publishes. Unclean restart restores that
> generation; transactional `commit_slot` prevents torn slot publication. This
> mechanism continues under v9. The original allocator plan remains below as history.

> **Status (2026-07-13): LANDED** (branch `wip-storage`, retired; store schema
> **v6**; 24 h host soak 2026-07-04 — capacity plateaued, 98.8% slot reuse).
> Two as-built qualifications (audit
> `../reports/2026-07-13-full-implementation-audit.md`):
> **(1)** "bounded" is a **workload reuse-plateau**, not a hard capacity bound —
> a workload with an ever-growing live set still grows the delta (the disk-runway
> guard is the actual hard stop). **(2, historical)** the old `state.bin` was
> clean-exit-only; the Phase-2 COW contract above replaced that mechanism.

## COW qualification (historical schema v8/v9)

The allocator still has one mutable current location per pubkey, but a superseded
location can be in three states: reader-epoch pending, generation-pinned, or reusable.
Publishing a new index location never immediately reuses the old one if the current
`state.bin` can name it. Such Locs remain in `generation_pins`; drained segments that
contain them likewise cannot unlink. Only after the replacement state envelope is
synced, renamed, and directory-synced does `release_generation_pins` hand them to the
normal epoch-deferred reclamation path.

This is crash COW for metadata-referenced records, not a second complete delta copy
and not a WAL. The periodic threshold is measured in slot IDs; a crash can also lose
the bounded 64-request sealed-slot queue, and skipped slots widen the numeric rollback
distance. See `resumable-replay-checkpoint.md` for the startup matrix and the
[host smoke](../reports/2026-07-13-phase2-cow-oracle-smoke.md).

Implementation branch: `wip-storage`.

This is intended as a one-shot implementation plan: land the bounded delta,
vote-timestamp memoization, hard-fail storage error handling, and the lean
storage metrics together. Do not land the allocator alone and then discover
whether replay is sliding from the outside.

Two overnight host soaks (`docs/reports/2026-06-30-jito-soak-prepare-slot-divergence-sigbus.md`,
`docs/reports/2026-06-30-mmap-store-cold-start.md`) exposed one architectural
storage failure with two faces:

1. **SIGBUS** — the append-only delta grew to 419 GB, filled the disk, and a
   segment-extend mmap couldn't be backed.
2. **Throughput regression** — a per-slot 2k-vote-account scan (`gather_recent_timestamps`)
   faulted to the oversized delta once it blew past page cache.

Neither was a fidelity divergence among the 75,863 oracle-reconciled slots
(`bankhash_mismatched=0`; P0-1 coverage is not total).

## Why the delta grew unbounded

The delta is **append-only**: an overwrite appends a new record and orphans the
old one. `maybe_shrink` (the within-delta segment repack) can only reclaim a
segment once it is >50% dead, so hot accounts rewritten every slot strand
superseded copies in half-alive segments that never fully drain. Over 76k slots
that stranding — not the true live working set — is the hundreds of GB.

The delta's *true* live set (one current record per distinct account touched
since the snapshot) is far smaller and **plateaus** toward the active-account
set, well under the base size. The problem is purely that append-only never
reuses freed space.

## We are NOT agave-faithful here

Fidelity discipline (CLAUDE.md) is scoped to **protocol-touching** code (bank
hash, fees, sysvars, sigverify, FEC). The storage engine touches none of it — it
only has to return correct account bytes. So the store is designed to bm's
*exact* requirements, not agave's generality:

- **Single version per pubkey.** The 52% duplicate-confirmation-style monotone
  latch hands the store one irreversible bm-selected linear sequence → no MVCC,
  no version chains, no fork machinery. This is a storage-interface invariant,
  not a claim that current fork-choice vote inputs prove canonicality; the
  verified gossip supplement exists, but execution-unverified descendant-block
  harvest votes leave P0-2 open.
- **Single writer** (the flush worker), many readers.
- **Durability is generation-based.** There is no per-write WAL; periodic COW
  generations bound crash replay while keeping the hot write path mmap-only.
- **Point lookups by pubkey.** No range scans (the one full vote scan is memoized
  away — see WS1 below).

Agave's storages/clean/shrink/re-base machinery exists to serve forks,
multi-version, and crash durability — three things bm does not carry. Porting it
would import complexity for requirements we do not have.

## One-shot scope

Land these together on `wip-storage`:

- **WS1 vote-timestamp memoize** (see below), so the serial `prepare_slot` path no
  longer reads ~2k vote accounts from the store every slot.
- **Bounded slab/free-list delta**, replacing append-only growth and retiring
  `maybe_shrink` from steady replay.
- **Hard-fail storage errors**: corruption, malformed records, impossible allocator
  invariants, preallocation failure, or disk runway exhaustion halt non-zero. Do
  not mask a `StoreError` as `None` and continue.
- **Lean storage metrics** (see "Storage metrics"), emitted at the existing replay
  log cadence or from already-cold flush paths. No per-read/per-write metrics
  facade calls.

Do **not** include lazy base append-vec mmap in this pass. It can improve startup,
but it can also move `open+mmap` latency into replay reads. Keep that as a
separate follow-up after the bounded-delta soak is stable.

## The fix: in-place slab/free-list delta

Make the delta **reuse freed space** instead of appending. Then an overwrite of a
hot account recycles its slot, and the delta bounds to the live working set
(plateaus at ≤ ~base). No re-base, no base rewrite, no whole-store generation
swap, no stop-the-world.

### Allocator model

- Segments stay mmap files. Normal slab segments are **class-homogeneous**: one
  segment contains slots of exactly one size class. This makes restore and
  free-list rebuild deterministic without scanning record headers.
- Size classes: 64 B granularity through 1 KiB, then powers of two. A record
  larger than the max normal class gets a dedicated one-record segment.
- Keep one active bump segment per class. Allocation first pops the class
  free-list, else bump-allocates from that class's active segment, else creates a
  new segment for that class.
- `Loc::Live` records `seg`, `off`, true record `size`, slot `class`, slot size,
  and a per-slot generation. The generation prevents ABA when a slot is freed and
  later reused at the same `(seg, off)`.
- Track both true live record bytes and occupied slot bytes. Do not repurpose
  `alive_bytes` into a slot count; fragmentation must stay visible.

### Write path (reuse without racing readers)

An overwrite allocates a *new* slot for the new value (free-list first), writes
it, atomically repoints the index entry, then frees the previous slot. A slot is
therefore freed only *after* its owning entry has been repointed or tombstoned.

Reader safety is **epoch-guarded optimistic re-check**, extending the retry loop
`Delta::get` already has for the segment-drop case:

1. enter a lightweight delta reader epoch,
2. read the index `Loc`,
3. clone the segment `Arc`,
4. memcpy the record bytes,
5. re-read the index `Loc`, including generation,
6. accept only if it is byte-for-byte the same `Loc`; otherwise retry.

Because a slot is freed only after its entry is repointed, any reader whose entry
changed observes the changed `Loc` on the re-read and retries. Because a freed
slot is not returned to the reusable free-list until all reader epochs that could
have observed the old `Loc` have drained, a reader cannot decode bytes that were
reused for another pubkey while it was in flight.

One-flush-batch deferral is acceptable only as an optimization. It is not the
correctness mechanism; epoch quiescence is.

### Segment reclamation (replaces `maybe_shrink`)

Track per-segment occupied-slot count and occupied-slot bytes. When a non-active
segment reaches zero occupied slots, unlink it — still Arc-guarded, so a reader
mid-read keeps the inode + mmap alive until it drops the `Arc`. With in-place
reuse there is no dead-heavy stranding to repack, so the old `maybe_shrink` /
`SHRINK_INTERVAL_SLOTS` cadence is retired.

There must be no stop-the-world compaction or re-base in the replay loop. Segment
unlink is O(1) on the writer path and any slow filesystem errors are fatal.

### Persistence

`snapshot`/`restore` do **not** serialize the free-lists. Persist segment metadata
(`id`, capacity, class, dedicated-vs-slab, active cursor where relevant) and the
index `Loc` (including class and generation). On `restore`, rebuild free-lists by
scanning the index's occupied slots against each class-homogeneous segment's slot
grid and marking the remainder free. Bump `SCHEMA_VERSION`; this is a derived
artifact, so incompatible old stores should fail fast and be rebuilt.

### Fragmentation

Size classes trade bounded internal fragmentation for reuse. Account data sizes
cluster small, so a fine low-end granularity keeps waste low; oversized records
keep their dedicated-segment path.

Fragmentation is acceptable only if it plateaus. The implementation must expose
occupied slot bytes separately from live record bytes so Grafana can show whether
slab waste is stable or drifting.

## Hard-fail storage discipline

Storage layout is not agave-faithful, but account bytes returned to replay are
critical. Therefore:

- A `StoreError` from replay-visible reads is fatal. Do not convert it to `None`
  with `.ok().flatten()`.
- A malformed delta/base record is fatal.
- A missing segment referenced by the index after restore is fatal.
- An impossible allocator invariant should be an `assert!` or fatal `StoreError`,
  not a silent fallback.
- Before creating a new segment, preallocate or otherwise prove disk runway. If
  the store cannot reserve backing space, halt non-zero before an mmap write can
  SIGBUS.

The goal is to fail loud before corrupt or partial storage state can feed replay,
not to limp forward or pause replay for a long cleanup.

## Storage metrics

Keep the existing storage/replay metrics:

- `bm_overlay_delta_segments`
- `bm_overlay_delta_alive_bytes`
- `bm_overlay_delta_capacity_bytes`
- `bm_overlay_flush_backlog`
- `bm_overlay_flush_error`
- `bm_replay_prepare_slot_ns_total`
- `bm_replay_svm_load_ns_total`

Add only the lean set below. These are enough to see sliding behavior before a
crash without turning observability into hot-path overhead.

| Metric | Type | Purpose |
|---|---:|---|
| `bm_overlay_delta_occupied_slot_bytes` | gauge | Slab bytes currently occupied by live records. Compare with `alive_bytes` for fragmentation. |
| `bm_overlay_delta_allocations_total` | counter | Allocation denominator for reuse health. |
| `bm_overlay_delta_reused_allocations_total` | counter | Free-list hits. Reuse ratio should rise once hot churn warms up. |
| `bm_store_disk_available_bytes` | gauge | Filesystem runway before segment allocation would fail. |
| `bm_overlay_flush_commit_ns_total` | counter | Time spent committing flushed slots into the durable store. Detects storage sliding before backlog explodes. |
| `bm_replay_vote_timestamp_ns_total` | counter | Cost of the WS1 timestamp path. Confirms the old serial vote-account scan is gone. |

Derived checks:

- Delta still growing: `rate(bm_overlay_delta_capacity_bytes[10m])`.
- Reuse working: `rate(bm_overlay_delta_reused_allocations_total[5m]) / rate(bm_overlay_delta_allocations_total[5m])`.
- Fragmentation: `bm_overlay_delta_occupied_slot_bytes - bm_overlay_delta_alive_bytes`.
- Disk runway: `bm_store_disk_available_bytes`.
- Flush sliding: `rate(bm_overlay_flush_commit_ns_total[5m]) / rate(bm_overlay_slots_committed_total[5m])`.
- Timestamp fixed: `rate(bm_replay_vote_timestamp_ns_total[5m]) / rate(bm_replay_slots_total[5m])`.

Deliberately omit per-class gauges, active-reader gauges, dedicated-segment
counters, free-slot bytes, tail bytes, and segment create/remove counters unless a
soak proves the lean set is insufficient.

## Complementary fixes (same effort)

- **WS1 — vote-timestamp memoize.** Keep a resident
  `HashMap<Pubkey,(Slot,UnixTimestamp)>` on `BankHashState`, seeded once and
  updated in commit order from vote-program writes in `slot_final`.
  `gather_recent_timestamps` becomes a pure in-RAM filter (zero store reads).
  Byte-identical: updated from committed writes in replay order, never from the
  ahead-of-frontier vote harvest. Store read errors while seeding are fatal.
- **WS3 — disk-free guard.** Check disk runway before creating a new segment and
  fail hard before the mmap can SIGBUS. This is not a graceful long pause or a
  replay throttle.

## Deferred

- Optional **base-fold** to reclaim stale base copies (push total below 1×base) —
  unnecessary once the delta is bounded.
- **WS4 — lazy on-demand AV mmap.** Useful for startup/resume, but deferred because
  it can move `open+mmap` latency into replay reads if not carefully warmed.
- `redb`/LMDB-for-delta — rejected in favor of the tailored hand-rolled slab (no
  MVCC/WAL parts we do not need).
- Repair bootstrap dead-gap `HighestWindowIndex` probe trim.

## Acceptance criteria

- `bankhash_mismatched=0` among oracle-reconciled slots throughout the soak
  (P0-1); this does not close fork-choice-input P0-2.
- `prepare_slot_ms` stays flat after catch-up; WS1 timestamp cost is in-memory and
  visible through `bm_replay_vote_timestamp_ns_total`.
- Delta capacity plateaus under hot churn; `capacity_bytes` does not grow linearly
  with slots once the active working set is warm.
- Reuse ratio rises during steady-state replay.
- `flush_backlog` and average flush commit time remain stable.
- Disk available bytes stays comfortably above the segment-allocation guard.
