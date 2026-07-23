# 2026-07-23 - adaptive cold r3 boundary match and OOM

**Terminal report.** The corrected adaptive-bootstrap r3 artifact completed a
wiped full + incremental snapshot bootstrap, built and opened the account store,
handed 19,544 completed spool slots to replay, and exactly reconciled the
manifest-seeded epoch-1005->1006 boundary at slot `434592000`. Replay then
advanced another 139k slot IDs before Linux OOM-killed the process after 31h52m;
exact reconciliation over that interval remained bounded and non-contiguous.

This is a mixed result. It validates the adaptive cold path through live replay
and completed that run's then-current manifest-seeded intermediate checkpoint.
It is not a successful terminal soak: memory stability and the
zero-prefetch-fault requirement failed, shutdown was unclean, and r3 did not
reach its generated/restored-state 1006->1007 target at `435024000`. P0-6 and
Backlog #34/#35/#36 remain open; the replacement control's targets are recorded
under Disposition.

## Identity

| | Value |
|---|---|
| Source | Uncommitted candidate: base `742031a` + code-diff SHA-256 `bb05bac459b9cd043332c95c6f34203e2d8ed2a550842a7b6be13be6b62d8c87` |
| Binary SHA-256 | `3cc1bdff14534cf12f6aecbcbcb5d4a9e7fe291a6645e6661301c7dd3550b427` |
| Agave | 4.1.2 fork `bm-4.1.2-shred-exports @ 31086c97` |
| Host | `ssh snapshot`, Nuremberg, 12 vCPU AMD EPYC 9645, 32 GiB RAM, no swap |
| Ingress | Jito ShredStream -> `127.0.0.1:8001`; gossip `152.53.86.48:8002`; UDP repair; no RPC |
| Runtime | jemalloc; 8 GiB replay read cache; checkpoint interval 512 slot IDs; no watchdog, timeout, or auto-restart |
| tmux | `adaptive-cold-r3` |
| Root | `/home/sol/.blockmachine/adaptive-cold-r3-3cc1bdff` |
| Log | `/home/sol/logs/bm/adaptive-cold-r3-3cc1bdff.log` |

The artifact identity is deliberately expressed as a base plus exact diff hash.
It was not a commit and must not be described as `wip-epoch @ 742031a`.

## Qualifications

- The downloaded snapshot and manifest were trusted, not cryptographically
  verified (P0-5).
- `mismatched=0` below means among oracle-reconciled slots on this exact build,
  host, ingress, and range. Exact coverage is bounded and non-contiguous (P0-1).
- Raw descendant-block vote harvest remained a catch-up input to fork choice
  (P0-2). The hash oracle itself counted successfully replayed votes.
- Slot `434592000` was manifest-seeded because the landed epoch-1005 snapshot
  carried epoch-1006 frozen stakes. Under r3's plan, generated/restored-state
  acceptance had moved to `435024000`; the replacement control later moved it
  again to `435456000`.

## Timeline

All times are UTC.

| Time | Event |
|---|---|
| 2026-07-22 06:47:36 | r3 started from an empty root. |
| 06:50 | The first usable manifest locked full `(434439507, 9cjQPyruBwQ1zV5VzjDUge4rxkenWgFUnfoQQ7HajBP3)` and started the full-slot-anchored Jito spool. |
| 07:08:24 | After five automatic slow-stream aborts across six search cycles, cycle 6 started the full stream that completed. |
| 10:01:36 | Full stream and extract completed. |
| 10:02:22-10:02:27 | Freshest compatible incremental `434488254` streamed and extracted. |
| 10:04:20 | Per-shard base index completed for bank slot `434488254`. |
| 10:04:27 | Store was ready, 3h16m51s after process start. |
| 10:05:54 | Handoff harvested 19,544 completed spool slots; replay became ready. |
| 10:13:31 | Replay entered the catch-up band at lag 39 after 456.96s; it later reached lag 2 immediately before the boundary. |
| 22:08:49 | Boundary preflight selected `434592000` and activated the pending VAT feature. |
| 22:08:51 | Replay advanced to epoch 1006 and installed generated leader-schedule epoch 1007. |
| 22:09:00 | Oracle frontier reached `434592000` with no reconciled mismatch. |
| 2026-07-23 14:34:51 | Last durable COW generation completed at `434730942`. |
| 14:39:39 | Last synchronized replay/accounting sample. |
| 14:39:45 | Linux selected bm as the global OOM victim and killed it. |

## Adaptive Bootstrap

The completed full was:

| Field | Value |
|---|---:|
| Full slot | `434439507` |
| Full hash | `9cjQPyruBwQ1zV5VzjDUge4rxkenWgFUnfoQQ7HajBP3` |
| Completing peer | `8uPW9msN75rfaKiwy8y8NxEX5zSk2WejtVv5YhZr3jCo` at `45.139.132.38:8899` |
| Compressed bytes | `117,139,678,849` |
| Stream + extract wall time | `10,392.14 s` |
| Derived average | `11.27 MB/s` |
| Files extracted | `425,329` |

The adaptive search ran six cycles, logged 470 successful full probes, and
classified exactly five streams as automatically slow before accepting the
cycle-6 terminal-fallback stream. The first manifest kept every later retry on
the exact locked full hash; the running spool remained rooted at the guaranteed
full slot rather than at a not-yet-selected incremental.

After the full completed, bm re-resolved incrementals inside the locked bucket:

| Field | Value |
|---|---:|
| Incremental slot | `434488254` |
| Completing peer | `8uPW9msN75rfaKiwy8y8NxEX5zSk2WejtVv5YhZr3jCo` at `45.139.132.38:8899` |
| Probe rate | `210.59 MB/s` |
| Compressed bytes | `470,624,962` |
| Stream + extract wall time | `5.21 s` |
| Derived average | `90.25 MB/s` |
| Files extracted | `48,697` |

The resulting store contained 474,026 appendvecs. Index construction scattered
1,142,968,615 account rows and retained 1,135,787,535 latest rows after dedup.
Base mmap open took 5,151 ms. The landed bank slot/hash was
`(434488254, 7aiUdiHoQBsssaRgCCQnMdwsNxdyNeGS3LNAVcWFXJ9E)`.

This supplies Backlog #35's host evidence through full and incremental stream,
extract, exact-full locking, base-index construction, store open, spool handoff,
and live replay. It does not land the stashed candidate or establish a stable
32 GiB operating envelope.

## Boundary Event

The boundary log recorded:

```text
epoch boundary will activate pending features (generic gate-account write)
  new_epoch=1006 boundary_slot=434592000
  pending_features=[VAT9huvhPjRN9cyrPytq9rwvEJ3J4ADtjdncgZRyANJ]
advanced replay across the epoch boundary
  new_epoch=1006 boundary_slot=434592000 leader_schedule_epoch=1007
  bank_epoch_total_stake=426264021098027022
  svm_epoch_total_stake=424445013163839681
feature activated
  feature_id=VAT9huvhPjRN9cyrPytq9rwvEJ3J4ADtjdncgZRyANJ slot=434592000
begin partitioned epoch rewards
  rewarded_epoch=1005 boundary_slot=434592000
  stake_rewards=1199509 num_partitions=293
```

At `22:09:00`, the synchronized sample had executed `434592001`, advanced the
highest oracle-reconciled frontier to `434592000`, increased matched/reconciled
accounting through the boundary, and retained `mismatched=0`. INFO logging did
not emit the two hash strings for this slot; the oracle frontier plus the zero
mismatch counter is the exact-reconciliation evidence.

This is live evidence for the VAT activation that actually occurred. It is not
live coverage of every VAT edge or of the Alpenglow-and-VAT conditional burn.

## Exact Accounting

The last synchronized feed sample was six seconds before the OOM kill:

| Metric | Value |
|---|---:|
| Executed frontier | `434731515` |
| Highest oracle-reconciled frontier | `434731514` |
| Durable frontier | `434730942` |
| Tip | `434733918` |
| Lag | `2,403` |
| Computed | `242,630` |
| Matched / reconciled | `242,563` |
| Mismatched | `0` |
| Explicitly aged-out unreconciled | `66` |
| Pending | `1` |
| Cluster-only | `0` |

The identity closes exactly:

```text
242630 computed = 242563 matched/reconciled + 66 explicitly unreconciled + 1 pending
```

The produced-slot replay range for that sample was
`434488255..=434731515` (243,261 slot IDs). The highest reconciled frontier is
not a contiguous verification watermark. Four more `slot replayed` lines through
`434731519` followed the synchronized sample and are intentionally excluded from
the accounting identity.

The nearest synchronized health observations were:

| Metric | Value |
|---|---:|
| Resident shred payload | `2,858,366,496` bytes |
| Complete resident slots | `2,403` |
| Disk overflow | `77,288,220` bytes |
| Promotions | `706` |
| Prefetch faults | `2` |
| Buffered-slot drops | `0` |
| Repair insertion drops | `0` |

The spill/promotion path was exercised, but the two prefetch faults violate the
required zero-fault condition. At the last sample replay was slower than the tip
(`1.91` versus `2.28` slots/s), lag was widening, and resident shred memory was
therefore still growing.

## OOM Termination

At `2026-07-23 14:39:45 UTC`, the kernel reported a global OOM on the no-swap
host and selected PID 1869 (`bm-wip-epoch-ad`) as the victim:

| Kernel field | Value |
|---|---:|
| Anonymous RSS | `29,254,956 KiB` (27.90 GiB) |
| Page tables | `1,178,916 KiB` (1.12 GiB) |
| Total virtual memory | `636,183,428 KiB` (606.7 GiB) |
| Swap | `0 KiB` |

The kernel reaped the process five seconds later. bm had no opportunity to emit
a fatal flag, flush terminal counters, or clean-checkpoint. The last durable
generation was `434730942`, 573 slot IDs behind the last synchronized executed
frontier, and its pre-OOM `state.bin` was 753,096,627 bytes.

The evidence establishes memory exhaustion, not one exact root cause. The 8 GiB
read-cache budget, hot overlay, bounded-delta index and mmaps, checkpoint
serialization peaks, stake/reward state, packet/FEC channels, allocator
retention, and the lag-coupled shred ring were not independently byte-accounted.
The final 2.86 GB resident-shred payload and widening lag are observed growth,
but they do not explain all 27.90 GiB of anonymous RSS. Calling this a proven
leak would overstate the evidence.

The in-process `delta/dirty` marker remained present after SIGKILL. A pre-resume
check found both poison paths absent. Later on 2026-07-23, the operator launched
baseline `a6d0682` against this root. It successfully took the unclean-reopen path
at durable slot `434730942`, continued exact matching, then honored Ctrl-C and
clean-checkpointed `434734882` with `rc=0`. Its terminal identity was:

```text
245996 computed = 245929 matched/reconciled + 66 explicitly unreconciled + 1 pending
mismatched=0 cluster_only=0
```

No fatal, panic, poison, or bank-hash-mismatch record appeared in the recovery
log. This proves that r3's last durable generation survived the OOM and could be
cleanly advanced, but it used a different binary and began as an unclean
recovery. It is not Backlog #34's required attended clean restart. The recovered
564,090,332,845-byte root was subsequently retired under operator authorization
for disk runway; its counters are kept separate from r3's terminal identity.

## Disposition

- Backlog #34 remains open. Manifest-seeded 1005->1006 passed and the OOM
  generation recovered, but the current fresh epoch-1006 control must treat
  1006->1007 at `435024000` as another manifest-seeded checkpoint, clean-restart,
  then exact-match generated/restored-state 1007->1008 at `435456000`.
- Backlog #35 remains open. The adaptive implementation, tests, design, and
  status edits are preserved in `stash@{0}` (`wip: adaptive snapshot bootstrap`)
  rather than active in the baseline. Its terminal soak failed memory stability
  and the zero-prefetch-fault condition, so it must not land without current
  review and clean validation.
- Promotion gates remain unchecked. The snapshot is still trusted rather than
  verified, r3 did not finish caught up, and generated-state epoch validation is
  incomplete.
- Backlog #36 tracks the required 32 GiB memory envelope. It must add enough
  telemetry to attribute RSS/PTE growth and prove a bounded configuration under
  sustained lag, checkpoints, and an epoch transition.
