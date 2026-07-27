# 2026-07-25 - epoch34 fresh boundary match and checkpoint-pressure OOM

**Terminal report.** Exact baseline binary `a6d0682` completed a wiped snapshot
bootstrap, oracle-reconciled the manifest-seeded 1006->1007 boundary at slot
`435024000` with no mismatch, and replayed another 133k slot IDs. Linux then
OOM-killed it after 42h02m. This is the second 32-GiB-host OOM and the first on
the unmodified baseline, so the failure is not specific to the stashed adaptive
snapshot candidate.

The terminal evidence identifies checkpoint pressure as the immediate trigger:
both OOM runs stopped at exactly `durable + 577`, which is the 512-slot
generation threshold plus the 64-request flush queue plus the next slot waiting
to seal. The latest durable state contains 20.19M delta-index entries and its
checkpoint path constructs several full-size representations before opening
`state.bin.tmp`. This is a large transient, not a classical ownership leak.

The same inspection found one confirmed monotone-retention defect: 12.22M delta
tombstones remain indexed indefinitely, and a uniform sample projects that
about 9.49M of them hide no immutable-base account. Zone-H payload growth,
bounded hot-overlay residency, and shallow ingest channels are contributors or
expected retention, not leaks in this run. Read-cache occupancy, allocator
retention, and all-inclusive account bytes were not measured, so they remain
unattributed rather than proven leaks.

Implementation and validation work belongs on `wip-oom`. The integrated `wip`
branch records this evidence and current status only.

## Identity

| | Value |
|---|---|
| Source | `wip` code milestone `a6d0682` (the former `wip-epoch` line, now integrated into `wip`) |
| Binary | `/home/sol/bins/bm-wip-epoch-a6d0682` |
| Binary SHA-256 | `b6f8df6afd611a876e321a814f02ab5a4f9e6b25f26a11f00dfcfb6dba17dfb7` |
| Agave | 4.1.2 fork `bm-4.1.2-shred-exports @ 31086c97` |
| Host | `ssh snapshot`, Nuremberg, 12 vCPU AMD EPYC 9645, 32 GiB RAM, no swap |
| Ingress | Jito ShredStream to `127.0.0.1:8001`; gossip `152.53.86.48:8002`; UDP repair; no RPC |
| Runtime | jemalloc; 8 GiB replay read cache; one-million-account hot cap; 8,192-slot/10-GiB shred ring; checkpoint interval 512 slot IDs |
| Root | `/home/sol/.blockmachine/epoch34-fresh-a6d0682` |
| Log | `/home/sol/logs/bm/epoch34-fresh-a6d0682.log` |
| Exit record | `/home/sol/logs/bm/epoch34-fresh-a6d0682.exit` = `137` |

There was no runtime watchdog, timeout, self-kill, or automatic restart.

## Qualifications

- The downloaded snapshot and manifest were trusted, not cryptographically
  verified (P0-5).
- `mismatched=0` means among oracle-reconciled slots on this exact artifact,
  host, ingress, and range. The highest reconciled frontier is not a contiguous
  verification watermark (P0-1).
- Raw descendant-block vote harvest remained a catch-up input to fork choice
  (P0-2). The hash oracle itself counted successfully replayed votes.
- Slot `435024000` was manifest-seeded: the epoch-1006 snapshot supplied frozen
  epoch-1007 stakes. Generated/restored-state acceptance remains 1007->1008 at
  `435456000`, which this run did not reach.
- The OOM establishes a failed 32-GiB memory envelope. It does not by itself
  prove that every resident byte was live Rust heap or identify the exact
  allocation instruction.

## Timeline

All times are UTC.

| Time | Event |
|---|---|
| 2026-07-23 22:13:12 | Exact `a6d0682` started from an empty root. |
| 22:14:07 | Discovery selected the 21-peer consensus pair `434740191+434798627`. |
| 22:55:32 | Base index completed: 1,148,994,738 rows scattered, 1,137,804,056 retained, 485,504 appendvecs, landed bank slot `434804327`. |
| 22:55:39 | Snapshot store became ready. |
| 22:56:49 | Replay driver became ready and the warm spool handed off. |
| 2026-07-25 00:28:41 | Replay advanced across 1006->1007 at `435024000` and installed generated leader-schedule epoch 1008. |
| 00:28:46 | Boundary replay began 1,209,276 stake rewards over 296 partitions. |
| 00:28:49 | Oracle frontier reached `435024000`, `mismatched=0`. |
| 16:10:51 | Last durable COW generation completed at `435156585` in 14.062 s. |
| 16:14:57 | Last synchronized replay/accounting sample. |
| 16:15:03 | Last `slot replayed` line, slot `435157162`; it precedes reconciliation and flush-queue handoff. |
| 16:15:06 | Last shred-window sample. |
| 16:15:09 | Linux selected bm as the global OOM victim; exit `137`. |

Total process runtime was 42h02m. The process survived about 15h46m after the
boundary and completed all 296 reward-distribution blocks, so the active reward
plan was not retained at termination.

## Boundary Evidence

The boundary log recorded:

```text
advanced replay across the epoch boundary
  new_epoch=1007 boundary_slot=435024000 leader_schedule_epoch=1008
  bank_epoch_total_stake=424445013163839681
  svm_epoch_total_stake=427137458116103083
begin partitioned epoch rewards
  rewarded_epoch=1006 boundary_slot=435024000
  stake_rewards=1209276 num_partitions=296
```

The next synchronized sample had executed `435024001`, advanced the oracle
frontier to `435024000`, and retained `mismatched=0`. This is an exact
oracle-reconciliation result for the manifest-seeded boundary. It is not the
required generated/restored 1007->1008 crossing and was not followed by an
attended clean restart.

## Terminal Accounting

The last synchronized feed sample was twelve seconds before the OOM:

| Metric | Value |
|---|---:|
| Executed frontier | `435157148` |
| Highest oracle-reconciled frontier | `435157147` |
| Durable frontier | `435156585` |
| Tip | `435159168` |
| Lag | `2,020` |
| Replay rate | `2.1003 slots/s` |
| Tip rate | `2.4113 slots/s` |
| Computed | `352,401` |
| Matched / reconciled | `352,286` |
| Mismatched | `0` |
| Explicitly aged-out unreconciled | `110` |
| Pending | `5` |
| Cluster-only | `0` |

The identity closes exactly:

```text
352401 computed = 352286 matched/reconciled + 110 explicitly unreconciled + 5 pending
```

Fourteen later `slot replayed` lines through `435157162` occurred after this
sample. They are intentionally excluded because `slot replayed` is emitted
before oracle reconciliation and `seal_slot`.

The final shred-window sample was:

| Metric | Value |
|---|---:|
| Resident primary shred payload | `2,143,338,183` bytes |
| Resident slots | `2,029` |
| Complete slots | `2,028` |
| Incomplete slots | `1` |
| Window span | `2,030` slots |
| Disk spill | `0` bytes |
| Promotions | `0` |
| Prefetch faults | `0` |

The resident identity was exact (`2,029 = 2,028 complete + 1 incomplete`) and
resident slots, complete slots, span, lag, and bytes rose together. Replay was
about 0.31 slots/s slower than the tip, so this is expected Zone-H retention
under widening lag. It contributed about 2.00 GiB but does not explain the
28.00-GiB anonymous RSS.

## Pipeline And Gate Evidence

The final dashboard interval showed:

| Signal | Terminal observation |
|---|---:|
| receive -> prefilter depth | `0` |
| prefilter -> sigverify depth | `1` |
| sigverify -> decode depth | `1` |
| repair -> decode depth | `0` |
| decode -> replay completion depth | `109` |
| Pipeline loss/disconnect rates | all `0/s` |
| Replay buffered | `1,919` |
| Acceptance/harvest window buffered | `128` |
| Parent stall | `0` |
| Fork-choice gate waiting | `0` |
| Heaviest-child progress | about `192%` of threshold |
| Flush backlog | `64` (full) |
| Hot accounts | `998,581` |
| Delta segments | `1,997` |
| Base read-cache hit rate | `72.2%` |
| Base cache evictions | `0/s` in the displayed terminal interval |

These observations rule out packet-channel accumulation, repair starvation,
completion-channel growth, parent repair, and the confirmation gate as the
terminal memory trigger. The hot map was close to its configured count cap but
did not grow past it. Its account-data bytes were not measured.

Zero cache evictions in the displayed interval does not establish the read
cache's occupancy. It may have remained below its 8-GiB logical watermark or
been at a prior high-water state. Current metrics expose hits/misses/evictions,
not logical bytes, entry count, hash capacity, overshoot, or allocator-resident
bytes; no cache-leak claim follows from this run.

## OOM Termination

At `2026-07-25 16:15:09 UTC`, a shred receiver thread incurred the allocation
failure that invoked the global OOM killer. That thread is the messenger, not an
allocation-ownership attribution. Linux selected PID 2739312
(`bm-wip-epoch-a6`) as the victim:

| Kernel field | Value |
|---|---:|
| Anonymous RSS | `29,364,108 KiB` (28.00 GiB) |
| Page tables | `997,364 KiB` (0.95 GiB) |
| Total virtual memory | `636,894,432 KiB` (607.4 GiB) |
| File RSS | `608 KiB` |
| Swap | `0 KiB` |

The host had only about 237 MiB free at the dump, with essentially no evictable
file cache. bm had no opportunity to emit terminal counters or clean-checkpoint.

The root retains a zero-filled 4-KiB `delta/dirty` marker. Neither
`meta/poisoned` nor `state.bin.poisoned` exists. The last authoritative
`state.bin` is 903,063,205 bytes at durable slot `435156585`; no
`state.bin.tmp` remained after the kill. No bm process is running. The root is
preserved and has not been reopened automatically.

## Recurrent Checkpoint Alignment

The latest run ended at the exact queue geometry:

```text
last durable generation       435156585
next 512-slot threshold       435157097
last slot replayed            435157162
difference from durable              577 = 512 + 64 + 1
```

`lib/replay/src/overlay.rs` uses `FLUSH_QUEUE_CAPACITY = 64`. The feed emits
`slot replayed` before it reconciles, constructs the checkpoint, and sends the
slot's `FlushRequest`. The terminal dashboard independently shows
`flush_backlog=64`. The consistent interpretation is that the flush worker had
taken the threshold request, all 64 later requests filled the queue, and the
feed replayed the next slot before blocking on its handoff.

The adaptive r3 OOM has the same terminal position:

```text
last durable generation       434730942
last slot replayed            434731519
difference from durable              577 = 512 + 64 + 1
```

That run's last synchronized sample ended four slots earlier, which is why its
terminal report recorded a 573-slot synchronized gap. Including its qualified
post-sample replay lines yields the same 577-slot position.

This repetition plus the full-queue gauge makes checkpoint pressure the
immediate-trigger finding. Without checkpoint-stage or allocator profiles it
does not prove which allocation inside `persist_state` failed.

## Durable-State Anatomy

A read-only parse of the latest authoritative `state.bin` found:

| Component | Value |
|---|---:|
| File bytes | `903,063,205` |
| Durable bank slot | `435156585` |
| Delta index entries | `20,193,083` |
| Live delta entries | `7,970,787` |
| Tombstones | `12,222,296` |
| Delta mapped capacity | `11,561,189,804` bytes |
| Stored replay checkpoint | `749,074` bytes |
| Replay-stakes section | `646,823` bytes |
| Oracle section | `74,544` bytes |

The checkpoint blobs are under 1 MiB, so per-slot checkpoint copies in the
64-request queue are not the main memory class. Account write sets in those
requests remain unmeasured.

The delta index is the dominant `state.bin` payload. A uniform sample of 11,873
tombstones found 2,656 keys present in the immutable base and 9,217 absent:
77.63% base-absent. Projected across the 12,222,296 tombstones, about 9.49M hide
no base account. The projection is not an exact full-base join, but the sampled
entries are individually confirmed and the result establishes a large
structural-retention class.

A tombstone is required when deleting an immutable-base account because it must
shadow that base row. A post-snapshot account that is later deleted and is
absent from the base needs no tombstone: removing its delta-index key still
resolves to absence. `Delta::tombstone` currently replaces the key with
`Loc::Tomb` and no production path removes it. This is confirmed monotone
retention rather than a reference-cycle leak.

## Checkpoint Memory Path

`AccountsStore::persist_state` currently performs these operations in order:

1. Flush all delta mmaps.
2. Clone the current checkpoint and flatten all 256 delta-index shards into a
   new `Vec<([u8; 32], Loc)>`.
3. Bincode-serialize that complete `StoredState` into `payload`.
4. Construct a `StateEnvelope` containing `payload` and bincode-serialize it
   again into `bytes`.
5. Only then call `fs::write(state.bin.tmp, bytes)`, sync, rename, directory-sync,
   advance the durable slot, and release prior-generation pins.

The source is `lib/store/src/store.rs:732-776` and
`lib/store/src/delta.rs:1007-1044`. The absence of `state.bin.tmp` places the
kill before successful entry into step 5, consistent with a queue-wait,
snapshot, or serialization-stage failure.

For the latest 903,063,205-byte generation, the two serialization byte vectors
account for exactly about 1.68 GiB while both are live. The 20.19M-entry snapshot
vector requires at least about 1.13 GiB of logical tuple storage; because it
starts at `Vec::new()` and grows geometrically, its likely terminal allocation is
about 1.88 GiB. The resulting source-level estimate is roughly 3.5 GiB of large
checkpoint-local allocations, excluding:

- the source sharded HashMaps;
- the trigger request and 64 queued requests;
- generation pins and free lists;
- read cache, hot overlay, stake cache, shred ring, and channel payloads;
- jemalloc active/retained slack;
- mapped-page tables.

These values are dropped after a successful generation. This is a repeatable
peak, not a source-level ownership leak. It is nevertheless too large for the
observed steady footprint on a 32-GiB no-swap host.

## Finding Classification

### Confirmed

- **Immediate trigger: checkpoint pressure.** Both OOMs align at
  `durable + 512 + 64 + 1`; the latest dashboard shows a full flush queue, and
  the last completed generation is a 903-MB state file.
- **Monotone retention: base-absent delta tombstones.** The index retains every
  distinct deleted key; sampled evidence projects about 9.49M semantically
  unnecessary entries.
- **Lag-coupled contributor: resident shred payload.** It grew to 2.00 GiB as
  replay fell 2,020 slots behind, with internally exact slot accounting and no
  disk spill or prefetch fault.
- **Large bounded contributor: hot overlay.** It was at 998,581 of one million
  entries. Count stayed bounded; bytes were not measured.
- **Kernel contributor: page tables.** The 607-GiB mapped account-store address
  space carried 0.95 GiB of PTEs. This is retained kernel memory, not anonymous
  heap leakage.

### Ruled down for this run

- Ingest, repair, and completion channels were shallow and loss-free.
- Repair and parent continuity were healthy (`incomplete=1`, `parent_stall=0`).
- Fork-choice confirmation was not holding replay (`gate_waiting=0`, child
  subtree above threshold).
- Active partitioned-reward state was released after 296 distribution blocks,
  about 133k slot IDs before the OOM.
- No poison, mismatch, fatal flag, or prefetch fault preceded the kill.

### Unresolved

- Read-cache logical bytes, entries, capacity, and overshoot.
- Hot-overlay account-data bytes and per-request queued write bytes.
- Jemalloc allocated/active/resident/retained and arena high-water behavior.
- FEC buffers, coding payloads, and channel byte capacities beyond observed
  message depths.
- Exact `persist_state` stage and allocation stack at OOM.

No evidence supports calling those unresolved classes leaks.

## Remediation Scope (`wip-oom`)

The implementation branch should, in order:

1. Add generation-stage telemetry (`flush_segments`, `snapshot`, `payload`,
   `envelope`, `write`, `sync`, `rename`, `release_pins`) and expose the
   worker-applied slot separately from the durable frontier.
2. Pre-size `DeltaSnapshot.index` from the exact shard lengths instead of
   geometric growth.
3. Serialize the envelope directly into `state.bin.tmp`, retaining checksum,
   temp-file isolation, file fsync, atomic rename, directory fsync, and
   post-publication pin release while eliminating the second full-size byte
   vector.
4. Remove delta tombstones for keys absent from the immutable base, including a
   crash-safe path for normalizing persisted legacy generations.
5. Export delta live/tomb counts, generation-pin count/capacity, free-list
   capacity, queued write/checkpoint bytes, read-cache bytes/entries/overshoot,
   hot account bytes, and jemalloc statistics.
6. Use a conservative 4-GiB read-cache setting for the next 32-GiB host run;
   evaluate throughput before selecting the final production budget.
7. Re-evaluate the 64-request flush queue after byte accounting. A smaller queue
   bounds account-version retention but moves checkpoint backpressure into the
   shred ring and may reduce replay throughput.

The first fixes are memory-envelope changes, not protocol-state changes. They
still require byte-identical generation restore tests and the persistence
fault-injection matrix before host validation.

## Acceptance

The next candidate does not pass memory stability until one exact artifact:

1. Runs at least 48 hours on the 32-GiB no-swap host, exceeding both failure
   windows.
2. Crosses an epoch, completes reward distribution, and clean-restarts before a
   generated/restored N+1->N+2 boundary.
3. Publishes repeated generations with `state.bin >= 903,063,205` bytes or a
   documented smaller size caused by tombstone cleanup.
4. Sustains and recovers from at least 2,400 slots of lag while generations
   continue.
5. Shows attributed checkpoint peaks returning to a stable baseline, with no
   unexplained upward `RssAnon`, jemalloc-retained, cache, hot, delta-index,
   channel, or PTE slope over the final 12 hours.
6. Has zero OOM, swap, mismatch, fatal, prefetch fault, and channel-drop events.
7. Clean-stops and clean-reopens the generation it wrote.

## Disposition

- Backlog #34 remains open. This run exact-reconciled manifest-seeded
  1006->1007 but did not perform the required attended clean restart or reach
  generated/restored 1007->1008 at `435456000`.
- Backlog #35 remains open. The baseline reproduced the OOM, so adaptive
  bootstrap is not established as its cause; the stashed candidate still lacks
  a passing terminal soak and must not land.
- Backlog #36 is now attributed far enough to start `wip-oom`: checkpoint
  pressure is the immediate trigger and base-absent tombstones are confirmed
  monotone retention. The stable 32-GiB envelope remains unproven.
- The preserved root is dirty but not poisoned. No restart, cleanup, watchdog,
  or automatic recovery is authorized by this report.
- `wip` receives this evidence/status update only. Implementation fixes and
  their tests land on `wip-oom` before any integration decision.
