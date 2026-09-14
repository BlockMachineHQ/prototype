# Design rationale: frontier-anchored resident shred ring

**Status:** landed rationale, not current implementation truth or authorization.
Current behavior and limits are defined by `lib/shred/src/window.rs`,
`lib/shred/src/repair.rs`, `lib/shred/src/decode.rs`, and their tests. Current
replay/window coordination lives in `lib/replay/src/live.rs` and `feed.rs`;
admission and native repair selection in `ingress.rs` and `policy.rs`.
The latch-era integration, vote oracle and old implementation references below
are superseded; the 52% replay latch has been removed.

> **Historical target interaction (2026-08-31; superseded):**
> [`agave-observer-bank-parity.md`](agave-observer-bank-parity.md) removes the
> custom 52% replay gate and requires block identity plus multiple RAM-only
> processed forks above the durable state. Zone-H/root anchoring, completion
> ownership, repair targeting, and the memory budget will need redesign before
> that proposal can land. This records the then-proposed work, not current behavior.

The design was implemented in `70fbede` and host-validated by the ~19 h
2026-07-05 soak
([`docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`](../reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md)):
`window_bytes=0` (zero disk spill), `prefetch_faults=0`, resident set bounded — the
death-spiral did **not** recur under a 7.8k-slot lag excursion + a repair-only
~103k-slot catch-up, `mismatched=0` among oracle-reconciled slots throughout.
**Motivates:** the shred-window death-spiral RCA in
[`docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md`](../reports/2026-07-04-shred-window-lock-contention-death-spiral.md)
(the defect this design fixes).
**Touches:** `lib/shred/src/window.rs`, `lib/shred/src/repair.rs`,
`lib/shred/src/decode.rs`; interacts with `docs/design/continuous-spool-to-tip.md`
(spool-to-tip is PRESERVED) and `docs/design/agave-parity-throughput.md` (the
throughput-margin lever, W3/W5).

> **As-built corrections (2026-07-13,
> `../reports/2026-07-13-full-implementation-audit.md`):**
> - **"Bounded" bounds only the primary data map**: `ram_bytes` excludes FEC
>   buffers/coding payloads/metadata/channel envelopes, and Zone H can exceed the
>   budget without limit; there is no disk cap.
> - **Historical 2026-07-05 limitation:** that soak held `window_bytes=0`, so it
>   did not validate spill/promotion. The later Phase-2 host smoke exercised
>   72 MB overflow and 1,725 promotions with `prefetch_faults=0`
>   ([report](../reports/2026-07-13-phase2-cow-oracle-smoke.md)); retryable I/O
>   failure handling remains open. Window I/O transitions are not transactional (`take_slot` removes
>   metadata before the disk read; promotion pops its hint before I/O and doesn't
>   requeue on error).
> - Current capacity/transition signals are `bm_shred_window_bytes` for disk
>   overflow, `bm_shred_resident_bytes` for resident payloads, and
>   `bm_shred_pending_promotions` for queued disk-to-RAM promotions.
> - **P0-7:** completion-hint trimming can permanently strand complete blocks
>   (`feed.rs` trim vs `window.rs` hint set).
> - **Historical P0-8 (fixed 2026-07-13):** open now requires/adopts the marked
>   window child and refuses protected or unowned non-empty directories; it no
>   longer recursively deletes an unchecked operator path.

---

## 1. The invariant

Replay consumes slots **in order at the frontier**. On the shred-storage path it
starves when the selected next slot is not complete-and-resident when replay
reaches it. The full feed can also wait intentionally on the 52% fork-choice gate,
and P0-7's lossy completion hint remains an independent wedge risk. Everything
else — the multi-thousand-slot spool lead, the on-disk window — is *insurance*,
not the shred read critical path.

The 2026-07-04 soak collapsed because the current window lets the insurance
(far-ahead spool) compete with the critical path (near-frontier working set) for
the **same RAM, the same lock, and the same repair budget**. Two size-of-window
amplifiers then turned a small throughput dip into a 100 k-slot collapse:

1. **O(N) `repair_targets`/gauge scans under the single window mutex** (every
   100 ms), serializing against `take_slot`.
2. **Page-cache eviction** once the window (27–37 GB) exceeded the 31 GiB box, so
   `take_slot` faulted to cold disk.

There was no restoring force, because sustained replay (~2.5/s on 12 cores) sits
exactly at cluster pace with zero margin.

This design removes both 2026-07-04 amplifiers *by construction* and makes the
resident working set's completion latency independent of total lag. That prevents
the old page-cache/O(N)-scan starvation spiral; it does not eliminate confirmation
waiting, lossy completion hints, or retryable-I/O gaps.

## 2. Two zones, treated asymmetrically

Partition shred storage by distance from the replay frontier. The asymmetry **is**
the design: all pressure is shed onto the lead; the working set is sacrosanct.

### Zone H — resident working set `[frontier, frontier + K]` (the ring)

- **Always RAM-resident** — shred payloads held in memory (not just location
  pointers). `take_slot` reads from RAM and **never faults to disk**.
- A **ring over slot-space**, anchored at the frontier: as the frontier
  advances, consumed slots are freed at the bottom and new slots admitted at the
  top. `K` is the configured target width, not a complete process-memory bound:
  protected slots can exceed it during a confirmation stall, and FEC buffers,
  coding payloads, metadata, and channels are outside the primary payload budget.
- **Inserts here are always fast RAM, never blocked** — back-pressure never touches
  the hot path.
- **Repair's contract:** keep Zone H complete, frontier-first (see §4).

### Zone C — spool lead `(frontier + K, tip]` (the shock absorber)

- Turbine/spool shreds arriving ahead of the working set — pure insurance (if lost,
  Zone-H repair re-fetches when the frontier arrives).
- Held in RAM up to a headroom budget; **rough spots (bursts, transient replay
  dips) are absorbed here in RAM.**
- On overflow, spills to **disk as a prefetch-overflow tier** (§3). Disk-write
  slowness is the **natural back-pressure**: the far-ahead insert path slows, the
  upstream decode/sigverify channels back up, and *far-ahead* turbine shreds drop
  at the socket — which is exactly the right thing to shed, and never touches
  Zone H.

## 3. Disk = prefetch overflow (not a dumb spill)

Disk serves **only** the far-ahead Zone C, and only as a prefetch tier:

- When Zone C exceeds its RAM headroom, the **farthest-from-frontier** slots spill
  to the existing segment store (`window.rs` segment machinery, reused), keeping
  only their `ShredLocation` pointers in RAM.
- As the frontier advances, a spilled slot crosses `frontier + K` into Zone H.
  Because that crossing happens **K slots before replay consumes it**, the
  disk→RAM read is a **prefetch, off the hot path** — never a `take_slot` fault.
  The K-slot lead hides disk latency entirely.
- The window remains **ephemeral** (wiped on open) — disk has no durability role,
  so this is pure memory-relief, and the frontier-safety `enforce_disk_cap` guard
  (which today tolerates unbounded overage) is **removed**: Zone H is never on
  disk, and Zone C overflow is explicitly evict-safe.

## 4. Repair aligned to the resident window

The pre-ring implementation scanned the whole span and spread a fixed budget
across ~20 k slots (`target_missing_shreds` ~77 k). The landed implementation
uses a maintained incremental incomplete index and a bounded, frontier-first
target set:

- **Zone H is repair's primary, frontier-first target set.** `repair_targets` draws
  incomplete slots from `[frontier, frontier + K]` in ascending order, so replay's
  *next* slot is always the best-served. Bounded to K ⇒ O(K) selection via a
  maintained incremental incomplete-index (§5), **not** an O(N) scan under the
  lock. This is the "repair fixes the resident buffer first, not far in the future"
  requirement.
- **Leftover budget opportunistically pre-completes Zone C**, nearest-first, so a
  slot is already complete when it promotes into Zone H (promotion finds it ready).
  The existing forward frontier-probe is retained for discovery.
- Effect: repair's completion latency for replay's next slot is **decoupled from
  total lag** — the core reason the old shred-availability starvation spiral no
  longer recurs.

## 5. Data-structure changes (`window.rs`)

- `SlotMeta` gains resident payload storage for Zone H (e.g. `payloads:
  BTreeMap<u32, Vec<u8>>`), while Zone C keeps the current `locations:
  BTreeMap<u32, ShredLocation>` disk pointers. A slot flips representation on
  spill/promote.
- **Maintained incremental indexes** replace the O(N) scans, updated on
  insert/complete/take/prune:
  - `incomplete_in_zone_h: BTreeSet<Slot>` → O(K) `repair_targets`.
  - `incomplete_above_root` / `complete_above_root` counters → O(1) gauges (no more
    whole-map scans in `decode.rs`).
- `take_slot` fast path reads resident payloads (no `read_payloads`); disk read only
  for a not-yet-promoted spilled slot (rare; a promotion race).
- Consider splitting the lock so target-selection/gauges never block `take_slot`
  (RwLock or a metadata/IO split) — secondary once the O(N) work is gone.

## 6. Config & metrics

- `--shred-ram-slots K` (default 8192): Zone H width. Coexists with
  `--read-cache-bytes`; document the combined RAM budget vs the base mmap.
- Capacity/transition signals: `bm_shred_zone_h_resident_slots`,
  `bm_shred_resident_bytes`, `bm_shred_window_bytes`,
  `bm_shred_promotions_total`, `bm_shred_pending_promotions`, and
  `bm_shred_prefetch_faults_total` (a nonzero prefetch-fault rate means K is too
  small for the current lag/throughput).

## 7. Why it removes the old starvation mechanism

- **No hot-path disk faults** — Zone H is RAM; disk serves only Zone-C prefetch,
  hidden by the K-lead.
- **No O(N) lock work** — repair + gauges are O(K)/O(1) via maintained indexes.
- **Repair latency decoupled from lag** — repair always works the working set.

Consequence: if steady replay ≥ cluster, lag to bm's gossip-vote tip proxy can
reach 0 and Zone C tracks that tip; this is not zero distance to the raw
shred-ingest edge. The current 100 ms proxy/listener cadence removes polling delay,
but confirmation depth remains. If steady replay < cluster (execute-bound), replay
continues chewing a complete, resident Zone H at max rate while Zone C sheds the
far lead: the old storage/page-cache mechanism no longer starves it under
successful I/O. P0-7, retryable-I/O failures, and protected Zone-H growth during
an indefinite confirmation stall remain separate wedge or memory-exhaustion
risks. The design removes the old page-cache/O(N)-scan feedback loop; it does not
prove globally bounded degradation.
Closing the throughput component of proxy-relative lag is the throughput-margin
work in `agave-parity-throughput.md`, separable from storage stability and
fork-choice confirmation depth.

## 8. Historical phased implementation

1. **Zone H residency + O(1) index.** Hold Zone H payloads in RAM; add the
   incremental incomplete-index + counters; make `take_slot` read RAM and
   `repair_targets`/gauges O(K)/O(1). Removes both amplifiers with the window still
   disk-backed for Zone C via the existing segments. *(Highest impact, lowest risk.)*
2. **Repair realignment.** Point `repair_targets` at Zone H first + leftover Zone C
   pre-completion. Focuses repair bandwidth on the critical path.
3. **Disk = prefetch overflow.** Formalize spill-by-distance + K-ahead promotion
   prefetch; remove `enforce_disk_cap`'s evict-above-root tolerance.
4. **(Optional) lock split** if profiling still shows `take_slot` blocking behind
   target-selection.

## 9. Out of scope

- **Genuine shred unavailability at the frontier** (no peer serves a needed,
  non-skipped slot) — a repair-availability problem, orthogonal to buffering.
- **Throughput margin** (W3/W5) — the separable lever for closing the throughput
  component of lag to the gossip-vote tip proxy, tracked in
  `agave-parity-throughput.md`; it does not remove confirmation depth or define
  distance to the raw ingest edge.
- **Bounding the spool span / lowering the disk cap** — explicitly rejected in
  this historical design. Current memory and disk decisions require a new
  operator decision against the observed stall/OOM evidence in `STATUS.md`.
