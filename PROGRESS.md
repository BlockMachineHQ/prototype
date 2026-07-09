# bm — progress tracker

Living status of the `bm` substrate prototype. This file is the **current plane
state** of the work, so a fresh session starts here. For *how it is built* read
[`CLAUDE.md`](CLAUDE.md); for *why* read `docs/design/` (design history, bannered).

**Last updated:** 2026-07-10 (D1 parent-capture-at-load landed + soaking; epoch line E0–E2 and the 2026-07-09 audit batches on `wip`; serving layer moved to the `wip-yellowstone` line)

> **Branch note.** The agave **4.1.1** migration has **LANDED on `wip`**: it builds
> clean (`cargo build --workspace`, 0 warnings), passes unit tests (`bm-replay`
> 58/58, window/FEC 11/11), and a ~20.5 h Jito cold-start soak held `lag=0` at the
> tip with **`mismatched=0` across 178 k slots**
> (`docs/reports/2026-07-09-agave-4.1-jito-soak.md`). The whole 4.1.1 stack builds
> from the `BlockMachineHQ/agave` fork (`bm-4.1-shred-exports @ d0c32ce4`) via
> `[patch.crates-io]`. See **`docs/design/agave-4.1-migration.md`** for the full
> record + decision log (the FEC-recovery fork, the fork-vs-vendor-vs-public-ABI
> analysis, and the open SIMD-0232 fee-collector risk). `main` stays at beta.7 until
> this `wip` state is promoted.

## Current state (one-liner)

`bm` is a **confirmed-commitment linear replayer**: from a mainnet snapshot + a
live shred stream (turbine or Jito ShredStream), it replays slots **bit-faithfully**
to agave 4.1.1 on `wip` (`bm_bankhash_mismatched_total = 0`; `main` remains at
4.0.0-beta.7) under **vote-driven subtree-weight fork choice**. It now **independently verifies each block** — the PoH
entry-hash chain + tick structure + tx signatures, overlapping execute (agave
`confirm_slot_entries` parity, **S1**) — and commits on the handler threads off the
feed critical path (**S2**). A **~19 h / 170 k-slot live-mainnet soak held `lag = 0`
at the tip with `mismatched = 0`** (`docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`),
and transient tx spikes were absorbed with bounded **~70-slot** wobbles — the prior
7.8 k-slot death spiral is gone. The serial `sanitize_verify` prefix collapsed from
125 ms → ~10–40 ms/slot; the residual serial cost is the **~10–13% feed-dispatch
loop** (S5 instrument), the **S4 cross-slot-pipeline** target. **D1** (parent capture
at SVM load — the agave `inspect_account` port, `6e3a901`, soaking) has since deleted
the commit path's parent `store.get`s (~13% of all store reads). Replay **crosses
epoch boundaries** (E0–E2 + the E2b commission snapshot; unported reward gates halt
loud, never diverge). The shred window is a
**frontier-anchored RAM-resident ring** (`70fbede`) that never disk-spills at the
frontier.

Bootstrap is now a **pure-pipe streaming extract** (the `.tar.zst` never lands on
disk; ~470 GB decode fully overlaps the download → ~20 min off acquisition) and
re-resolves the **freshest incremental after the full extracts** (+1.7–3.2 k slots
of head-start, dodging the discovery-incremental 404). Cold-start-to-live ≈ **~40
min** from a wiped disk.

## Landed (done + validated)

- [x] **Snapshot acquisition** — discover / fetch / unpack into the mmap
      `AccountsStore` base (schema v5); see the mmap-store item below.
- [x] **mmap account store** — replaced the rocksdb-of-accounts store + the
      `scatter → sort → SST → ingest` unpack with an immutable mmap'd snapshot
      append-vec **base** (per-shard sorted pubkey→location index + jump table) +
      an append-only mmap **delta** (sharded tombstone index, rotation,
      shrink/repack). Bootstrap lands append-vecs verbatim + scatters locator rows
      only (no data copy) → base index (no SST, no `bulk_load`); the `.tar.zst` is
      deleted post-extract (account data written once). Goal: cut
      time-to-first-replay + remove rocksdb. Durability is **Ctrl+C-only** (atomic
      `state.bin`). rocksdb is now only a transitive `solana-ledger` dep;
      `store-lt-check` deleted. `docs/design/bm-accounts-store.md`. **Host-validated
      2026-06-29** — multiple cold starts, `mismatched=0`; the `kill -9` →
      PRISTINE-open fallback (`clean_segments` wipes the orphan delta, reverts to the
      immutable base) verified working. Known cost: cold-cache reopen reads the
      ~54 GB index (~3.9 min) — see Open decisions (lazy mmap-resident index).
- [x] **Bounded slab/free-list delta** (branch `wip-storage`) — replaced the
      append-only mmap delta (which grew unbounded → a 419 GB SIGBUS) with
      class-homogeneous mmap'd slab segments + a sharded free-list index. An
      overwrite recycles a slot (free-list first) so delta capacity plateaus toward
      the live set instead of growing without bound; reader safety is epoch-guarded
      (crossbeam-epoch) + an optimistic `Loc`/generation re-check; a statvfs +
      `fallocate` disk-runway guard fails loud before an mmap store can SIGBUS.
      `docs/design/bounded-slab-delta.md`. **Host-validated 2026-07-03** — a fresh
      Jito cold-start reached and held `replay_lag_slots = 0` at the tip, ~20 min
      wipe→live, `mismatched=0` across 12 k+ consecutive slots.
- [x] **Base-index jump-table account-loss fix** (branch `wip-storage`) — the base
      index jump table silently dropped accounts whose 8-byte pubkey prefix spans a
      jump-block boundary → a deterministic bank-hash divergence; the `narrow` fix is
      host-validated through the previously-divergent slot with `mismatched=0`.
      `docs/reports/2026-07-03-base-index-jump-table-account-loss.md`.
- [x] **Catch-up ETA metric semantics** — `bm_catchup_eta_seconds` now reads `0`
      anywhere inside the caught-up band (`lag <= CAUGHT_UP_LAG_SLOTS`), not only at
      `lag == 0`; `+Inf` is reserved for genuinely falling behind. Fixes the dashboard
      flashing "∞ years" when a caught-up node hits one cluster-faster interval. The
      "Replay slots/s" panel now colors on keeping cluster pace (green ≥ 2.4), not on
      closing a cold-start gap (was green ≥ 3.0).
- [x] **Streaming extract + freshest-incremental re-resolve** (branch
      `wip-streaming-extract`) — the snapshot download is piped STRAIGHT into the
      extract pipeline (`unpack_archive(impl Read)`), so the compressed archive
      never lands on disk and decode/land/scatter overlap the download (~470 GB
      decoded under a ~92 MB/s download → download-bound, ~20 min saved vs serial).
      After the full extracts, `discover::resolve_latest_incremental` re-HEADs peers
      for the **freshest** incremental (`base_slot == full.slot`) and streams that —
      dodging the discovery-incremental 404 (the moving target rolls away ~17 min
      later) AND landing replay near tip (+1.7–3.2 k slots of head-start). A rolled
      base is a typed `BaseRolled` hard-error (re-run). `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`.
- [x] **Leader schedule** from the manifest's frozen epoch stakes (matches the
      cluster; shreds sigverify).
- [x] **TVU substrate** — receive → prefilter → sigverify → FEC decode → on-disk
      shred window (turbine), verbatim agave ports.
- [x] **Incremental lattice bank hash** — per-slot bank hash from the accounts
      lattice + fees + real active `FeatureSet`, byte-identical to beta.7.
- [x] **Free vote oracle** — cluster-attested vs computed bank hash reconciled
      from replayed votes, no external RPC. Mismatch = fatal halt.
- [x] **Fidelity validated** — 8398 consecutive matched slots, `mismatched=0`
      (2026-06-20 soak); re-validated 2026-06-27 over Jito on snapshot `429227083`.
- [x] **Vote-driven confirmation-gated fork choice** — slot-keyed
      `HeaviestSubtreeForkChoice` minus Tower; commit gate is a 52%
      `stake_voted_subtree` latch (replaces the exact-slot `(slot,hash)` tally
      that wedged mainnet). `lib/shred/src/fork_choice.rs`.
- [x] **Resumable replay** — restart resumes from a lattice checkpoint in ~9 s.
- [x] **Dependency-level parallel replay** — per-slot conflict schedule lifts
      execute parallelism ~2× → ~3.5×.
- [x] **W1 — lattice once at freeze** (`driver.rs::mix_slot_delta`) — verbatim
      `calculate_delta_lt_hash` port; O(distinct accounts) not O(writes). `mismatched=0`.
- [x] **W2 — base read cache** (`lib/replay/src/read_cache.rs`) — agave
      `ReadOnlyAccountsCache` port (sharded, byte-budget, sampled-LRU evictor),
      invalidate-on-write. **88% hit; load fraction 87% → 22%; replay ~0.8 → ~3.45
      slots/s, above the 2.5/s tip.** `--read-cache-bytes`.
- [x] **W4 — continuous-dataflow unified scheduler** (`a96553d`, default-on;
      `lib/replay/src/scheduler.rs`) — a faithful port of agave's
      `unified-scheduler-logic` Fifo path at bm's entry granularity; replaced the
      level-barrier (BSP) executor. `REPLAY_SCHEDULER=bsp` keeps the old path for
      A/B. Byte-faithful (`mismatched=0`). **UNDER-delivered its target:** a live
      180,059-slot soak measures realized parallelism **2.40× of a 3.03× DAG
      ceiling** (0.79 realized), because commit is still serial on the feed thread
      (~51% of the realized-vs-ceiling gap) — see the wip-replay execute-path line.
- [x] **Phase 0 throughput instrumentation** — `load_fraction`, `dag_ceiling`
      (true-DAG critical path), overlay hot/base + cache hit/miss/evict counters.
- [x] **Repair decoupling** — pool-scaled per-tick budget, request redundancy,
      probe-first discovery; bootstrap (deep-frontier) vs steady-state configs.
- [x] **Jito ShredStream ingress** — `--ingress jito --jito-bind 127.0.0.1:8001`.
- [x] **fork-probe** — snapshot-free, replay-free fork-choice diagnostic.
- [x] **Metrics** — tokio-free Prometheus pull endpoint (`bm-metrics`).
- [x] **Branch consolidation** — fork choice + Jito ingress + fork-probe folded
      into `wip` (fast-forward), pushed to origin.

## Recent

- [x] **D1 — parent capture at load LANDED** (`6e3a901`, 2026-07-09, soaking):
      `StoreCallback::inspect_account` is a verbatim port of agave
      `inspect_account_for_accounts_lt_hash` (`accounts_lt_hash.rs:284`) — each
      writable loaded account's pre-slot state is captured first-seen-wins during
      SVM loading, and commit reads the lattice parent from the capture instead of
      a per-write `store.get` (~13% of all store reads deleted; one bankhash-lock
      acquisition per SVM entry; a capture miss is a fail-loud panic). Salvaged
      from the retired `wip-replay-optimize` line — its D2 (single-owner commit)
      was **rejected** (agave commits on handlers; it would grow the feed-dispatch
      residual) and its D3/S4 findings folded into `wip-replay-execute-path.md`.
      The soak rides to the **999→1000** boundary — also the first live E2b crossing.
- [x] **2026-07-09 cleanup/contention audit + hot-path batches** (`wip`,
      `docs/reports/2026-07-09-cleanup-audit.md`): overlay incremental eviction
      index (no O(hot) scan under the write lock), RS-recovery outside the window
      mutex + the agave `consumed` completion counter, bounded repair→decode
      hand-off (decode is the single window inserter), Zone-H promotions off the
      feed thread, `apply_writes` bankhash-lock batching, plus dead-code removal
      and stale-docs corrections.
- [x] **Epoch-boundary line E0–E2 PROMOTED to `wip`** (rebased onto 4.1.1 as
      `wip-replay-epoch-41`, fast-forwarded, lineage branches deleted): swappable
      per-epoch `EpochContext`, cross-boundary ingest + `advance_epoch`,
      partitioned epoch rewards; a **live 998→999 crossing replayed with
      `mismatched=0`** (`docs/reports/2026-07-08-epoch-boundary-live-soak.md`).
      **E2b (`delay_commission_updates`) PORTED** (`a429527`) — awaiting the 999+
      boundary soak.
- [x] **Replay execute-path line S1+S2+S3+S5+F3 LANDED + soaked** (`wip`, 2026-07-06,
      `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`). **S1** — verify-overlap +
      PoH entry-hash chain + `verify_ticks` (cumulative tick-height, handles skipped
      slots): the 125 ms/slot serial `sanitize_verify` prefix collapsed to ~10–40 ms
      and the previously-absent PoH/tick 1:1 gaps are closed. **S2** — commit on the
      handler threads, off the feed critical path. **S3/S5/F3** — read-cache 4 GiB
      default, `feed_dispatch_ns` instrument, fail-loud protocol defaults. **~19 h /
      170 k-slot live-mainnet soak held `lag=0` at the tip, `mismatched=0`**; transient
      spikes absorbed with bounded ~70-slot wobbles (vs the prior 7.8 k excursion). The
      soak also caught + fixed a real `verify_ticks` skipped-slot false-halt. Residual
      serial cost = the ~10–13% feed-dispatch loop → the **S4** target (next).
- [x] **Frontier-anchored resident shred ring LANDED + validated** (`70fbede`,
      2026-07-05, `docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`).
      ~19 h Jito soak on `wip`: the ring killed the 2026-07-04 death-spiral — under a
      **7,858-slot lag excursion** (heavy-traffic parity margin) it never spilled
      (`window_bytes=0`) and never faulted (`prefetch_faults=0`), resident set bounded
      to ~2 slots, `take_slot` ~2 ms. Mid-soak the **Jito proxy crashed** (external
      glibc heap abort, 19:36 UTC, no supervision); **repair-only** then pulled ~103k
      slots forward, absorbed the lag peak, and drove replay back to `lag=0` at the
      confirmed tip — `mismatched=0` across **170,989** slots. The lag itself is the
      execute-path parity margin (W3–W5), not a ring or fidelity issue.
- [x] **24 h bounded-delta soak PASSED; shred-window liveness defect found → since fixed**
      (2026-07-04, `docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md`).
      Jito soak on `wip`: the bounded slab/free-list delta held over ~24 h / 112 k
      slots — capacity plateaued 5.27 GB, **98.8% slot reuse**, `read_retries=0`, no
      SIGBUS, **`mismatched=0`** throughout (primary goal MET). A *separate*,
      pre-existing shred-window defect surfaced: with zero replay margin over cluster
      pace, a transient opened a gap and replay fell to **~102 k slots behind** in a
      self-reinforcing collapse — O(N) `repair_targets`/gauge scans under the single
      window `Mutex` (every 100 ms) + page-cache eviction once the 27–37 GB window
      exceeded the 31 GiB box. **Not a fidelity divergence.** Clean Ctrl+C exit
      (checkpoint persisted, resumable). Fix designed:
      `docs/design/frontier-anchored-shred-ring.md`.
- [x] **Jito cold-start reaches + HOLDS `lag=0`** (2026-06-29,
      `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`). Fresh wipe
      → Jito bootstrap: discovery `429756373` → freshest incremental `429758077`
      (+1704, near tip), store ready, self-check **PASSED**, spool seed 2147 slots,
      hand-off warn silent. From a ~2147-slot hand-off gap replay closed to
      **`replay_lag_slots = 0` in ~11 min** and **held it continuously** (replay
      ~2.5 slots/s pacing cluster ~2.4, `gate_waiting=true`), `mismatched=0`
      throughout (2144 → 2638 matched). Resources: ~4.3/12 cores, ~7 GiB real RAM
      (25 GB RSS is mmap base), no swap. **First time the Jito path closed the gap
      and held it.** Further execute-throughput headroom is the W3–W5 target.
- [x] **Streaming extract validated end-to-end** (turbine cold-start, 2026-06-29) —
      ~40 min wipe→caught-up: ~470 GB decoded fully overlapped under the download,
      base merge 92 s, freshest incremental `429750161` (+3209 vs discovery),
      replay reconciled to `lag=0`, `mismatched=0`. The freshest-incremental change
      diverges from agave (re-resolve at download time, no disk-cached full to
      re-download) — justified as bootstrap infra, not protocol logic.
- [x] **Dashboard: clamp "slots behind" at 0** (`5e3007d`) — `live_tip −
      current_slot` reads slightly negative when replay's committed frontier runs a
      few slots ahead of the (5 s-sampled, gossip-vote) tip-proxy gauge; both panels
      now `clamp_min(…, 0)`. (`bm_tip_slot` is a ~2%-stake voted-frontier estimate,
      NOT a commitment level — the confirmed frontier is `forkchoice_confirmed_tip`.)
- [x] **Stall diagnostic** (`feed.rs`, commit `b0ea05f`) — a paused replay
      frontier now self-classifies: child-block-missing (repair) vs
      child-on-disk-but-descendant-votes-not-yet-harvested (confirmation). The
      periodic feed line carries `forkchoice_confirmed_tip` + `gate_waiting`.
- [x] **First Jito-ingress cold-start, end-to-end** (2026-06-27,
      `docs/reports/2026-06-27-jito-ingress-catchup.md`). From a fully wiped state:
      clean bootstrap, **5469 slots `mismatched=0`**, and — unlike 2026-06-20 — **no
      hard stall** (repair took over from the spool seed cleanly, the frontier
      advanced past it). Established that the catch-up *plumbing* is solved;
      execute-throughput headroom (then ~2.0× of a 2.5–4× DAG ceiling) → W3/W4/W5.
- [x] **Catch-up throughput lifted ~5×** (`631dc2b`, host A/B on `ssh snapshot`, 12
      cores). Phase 0 found account loads were **87% of SVM execute time** (the old
      "not load-bound" read was wrong). The W2 read cache (88% hit) cut that to
      ~22% and lifted replay **~0.8 → ~3.45 slots/s** — above the ~2.5/s tip in a
      lighter-traffic region, so the gap closes *there* (`catchup_eta` finite). On 12
      saturated cores the cache also frees CPU for repair (`buffered_slots` 1 →
      ~240). `mismatched=0` throughout. This resolves the prior W6b finding —
      catch-up was load-bound, not (only) repair-bound.

## Open decisions (next)

**LANDED — agave 4.1.1 migration** (`wip` @ soak-validated;
`docs/design/agave-4.1-migration.md`, `docs/reports/2026-07-09-agave-4.1-jito-soak.md`):
whole agave stack `4.0.0-beta.7 → 4.1.1`, built from a `BlockMachineHQ/agave` fork
(`bm-4.1-shred-exports @ d0c32ce4`) re-exposing the FEC `recover` that 4.1 sealed
behind `Bank`. A ~20.5 h Jito cold-start soak held `lag=0` with `mismatched=0` across
178 k slots. Follow-ups:
- **SIMD-0232 `custom_commission_collector`** fee-collector path — port only if a soak
  shows the feature active in the target epoch (fail-loud until then).
- **(optional)** upstream a `Bank`-free `recover` to anza → retire the fork.
- **Re-integrate `wip-replay-epoch`** — **DONE**: rebased as `wip-replay-epoch-41`
  and promoted to `wip` (E0–E2; lineage branches deleted).

**LANDED — replay execute-path line S1+S2+S3+S5+F3** (`wip` @ soak-validated;
`docs/design/wip-replay-execute-path.md`, `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`):
- **S1** — verify-overlap + PoH entry-hash chain + `verify_ticks` (1:1 gaps #1+#2).
  Sig-verify moved off the serial prefix; the 125 ms/slot `sanitize_verify` collapsed
  to ~10–40 ms. `verify_ticks` uses agave's **cumulative tick-height** model (the soak
  caught + fixed a skipped-slot false-halt — a real win for the hard-halt discipline).
- **S2** — commit on the handler threads, off the feed critical path (byte-identical
  by the scheduler's disjoint-dispatch discipline; parent-value read moved off the
  bankhash lock).
- **S3/S5/F3** — read-cache 4 GiB default, `feed_dispatch_ns` instrument, fail-loud
  protocol defaults (Rent from sysvar, empty-blockhash-window, explicit SVM config).
- **Soak: ~19 h / 170 k slots, `mismatched=0`, held `lag=0` at the tip**; transient
  spikes absorbed with bounded ~70-slot wobbles (vs the prior 7.8 k death spiral).

**Top priority next — S4 (W5 cross-slot pipeline).** The residual serial cost is now
measured: the **~10–13% feed-dispatch loop** + finalize/prepare. S4 overlaps
N+1 take/sanitize/verify and N−1 finalize/flush with N execute to widen the
sustained-heavy margin (the off-tip lever). Its premise is now grounded in the soak
data, not a stale estimate; the high-value form needs driver per-slot double-buffering
(`processor` swap + sysvars + bankhash) — scope on the `wip-replay` line.

**Remaining 1:1 fidelity gaps:**
- **F2 — block cost-limit check: DEFERRED (blocked).** A faithful port needs each tx's
  actual `loaded_accounts_data_size`, `pub(crate)` on the raw SVM path bm drives.
  Non-hash gate, never fires on honest data — no approximate port (fidelity discipline).
 - **Epoch-boundary (#4): E0–E2 LANDED on `wip` (rebased onto the 4.1.1 baseline).**
   The epoch line — dynamic `EpochContext` swap, cross-boundary ingest + `advance_epoch`,
   and the partitioned-reward math (agave `calculate_delta_lt_hash` / inflation pool /
   hash-partitioned distribution) — merged into `wip` (the `wip-replay-epoch-41` branch,
   deleted post-merge). Design in `docs/design/epoch-boundary-replay.md` (E0 research →
   E1 ingest-across → E2 partitioned rewards → E3 feature activation → E4 stakes recompute
   → E5 soak). Within-epoch replay stays bit-faithful; at a boundary that still needs an
   unported reward feature gate the reward calc **halts loud** rather than diverging.
   A **live 998→999 crossing replayed with `mismatched=0`**
   (`docs/reports/2026-07-08-epoch-boundary-live-soak.md`). **E2b
   (`delay_commission_updates`, active at epoch 999+) is PORTED** (`a429527` — the
   prior-epoch commission snapshot feeding the reward split, agave
   `calculation.rs:487-501`) but not yet soak-validated across a 999+ boundary; the
   guard now halts only if the manifest lacks epoch stakes for the rewarded epoch,
   and the one remaining unported reward gate is
   `stake_minimum_delegation_for_rewards` (fail-loud assert in `driver.rs`). The D1
   soak (2026-07-09→10) is riding to the **999→1000** boundary (slot 432,000,000) —
   the first live E2b crossing.

Robustness / productization (surfaced by the 2026-06-29 runs):

4. **Lazy mmap-resident base index** — the cold-cache reopen reads all ~54 GB of
   index up front (~3.9 min on the Jito resume) to build a RAM jump table; bisect
   the index mmap in place (like the base data) instead, → near-instant lazy open.
   The only place the store design hurt us today.
5. **Periodic durable checkpoint** — durability is Ctrl+C-only; a `kill -9` (or a
   single mis-sent `send-keys C-c`, as happened 2026-06-29) loses everything since
   the last clean exit and re-catches-up. A periodic `state.bin` flush + a graceful
   drain signal make restarts cheap and safe.
6. **Serving layer (gRPC)** — now the **`wip-yellowstone` line**: Yellowstone
   `geyser.proto` egress over the oracle-verified `seal_slot` tap + a
   processed-commitment tip hybrid (design doc on that branch). Supersedes the
   retired `wip-wire` `bm.stream.v1` line, inheriting its tap/transport mechanisms
   (`docs/design/bm-stream-egress.md`; the unmerged implementation is archived at
   the local tag `archive/wip-wire`). The "becomes a product" surface.

Deferred: a shred-derived tip metric (today the tip is a gossip-vote stake-weighted
proxy).

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
