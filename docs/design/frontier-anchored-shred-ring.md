# Design: frontier-anchored resident shred ring (never-starve replay)

**Branch:** `main` (landed).
**Status:** LANDED — implemented in `70fbede`, host-validated by the ~19 h
2026-07-05 soak
([`docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`](../reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md)):
`window_bytes=0` (zero disk spill), `prefetch_faults=0`, resident set bounded — the
death-spiral did **not** recur under a 7.8k-slot lag excursion + a repair-only
~103k-slot catch-up, `mismatched=0` throughout.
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
> - **The disk spill/promotion tier is host-unvalidated**: the 2026-07-05 soak
>   held `window_bytes=0` throughout, so the overflow path never exercised under
>   load. Window I/O transitions are not transactional (`take_slot` removes
>   metadata before the disk read; promotion pops its hint before I/O and doesn't
>   requeue on error).
> - The `bm_shred_zone_c_disk_bytes` gauge below **does not exist**; the actual
>   disk-overflow gauge is `bm_shred_window_bytes`.
> - **P0-7:** completion-hint trimming can permanently strand complete blocks
>   (`feed.rs` trim vs `window.rs` hint set).
> - **P0-8:** `--shreds-dir` is recursively deleted on open, unchecked.

---

## 1. The invariant

Replay consumes slots **in order at the frontier**. It **starves iff the slot at
`frontier` is not complete-and-resident when replay reaches it.** Everything else —
the multi-thousand-slot spool lead, the on-disk window — is *insurance*, not the
critical path.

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

This design removes both amplifiers *by construction* and makes the working set's
completion latency independent of how far behind we are — so replay **never
starves**, regardless of lag.

## 2. Two zones, treated asymmetrically

Partition shred storage by distance from the replay frontier. The asymmetry **is**
the design: all pressure is shed onto the lead; the working set is sacrosanct.

### Zone H — resident working set `[frontier, frontier + K]` (the ring)

- **Always RAM-resident** — shred payloads held in memory (not just location
  pointers). `take_slot` reads from RAM and **never faults to disk**.
- A true **ring over slot-space**, anchored at the frontier: as the frontier
  advances, consumed slots are freed at the bottom and new slots admitted at the
  top. Bounded at `K × ~0.8 MB/slot` (K = 8192 ≈ ~6.5 GB).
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

Today `repair_targets` scans the whole span and spreads a fixed budget across ~20 k
slots (`target_missing_shreds` ~77 k). Redesign:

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
  total lag** — the core reason replay can never starve.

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
- New gauges: `bm_shred_zone_h_resident_slots`, `bm_shred_zone_c_disk_bytes`,
  `bm_shred_promotions_total`, `bm_shred_prefetch_faults_total` (a nonzero
  prefetch-fault rate means K is too small for the current lag/throughput).

## 7. Why it cannot spiral

- **No hot-path disk faults** — Zone H is RAM; disk serves only Zone-C prefetch,
  hidden by the K-lead.
- **No O(N) lock work** — repair + gauges are O(K)/O(1) via maintained indexes.
- **Repair latency decoupled from lag** — repair always works the working set.

Consequence: if steady replay ≥ cluster, lag → 0 and Zone C tracks the tip; if
steady replay < cluster (execute-bound), replay still never starves — it chews a
complete, resident Zone H at max rate while Zone C sheds the far lead. Degradation
becomes **linear and bounded**, not a super-linear collapse. Closing the last gap
to lag = 0 is then purely the **throughput-margin** work (W3 overlap-verify, W5
cross-slot pipeline in `agave-parity-throughput.md`) — cleanly separable from
stability.

## 8. Phased implementation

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
- **Throughput margin** (W3/W5) — the separable lever for lag = 0, tracked in
  `agave-parity-throughput.md`.
- **Bounding the spool span / lowering the disk cap** — explicitly rejected: ample
  disk, and spool-to-tip is intentional (`continuous-spool-to-tip.md`).
</content>
