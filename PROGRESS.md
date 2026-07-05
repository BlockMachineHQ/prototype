# bm — progress tracker

Living status of the `bm` substrate prototype. This file is the **current plane
state** of the work, so a fresh session starts here. For *how it is built* read
[`CLAUDE.md`](CLAUDE.md); for *why* read `docs/design/` (design history, bannered).

**Last updated:** 2026-07-05 (wip-replay: S1/S2/S3/S5/F3 implemented, pending host soak)

## Current state (one-liner)

`bm` is a **confirmed-commitment linear replayer**: from a mainnet snapshot + a
live shred stream (turbine or Jito ShredStream), it replays slots **bit-faithfully**
to agave 4.0.0-beta.7 (`bm_bankhash_mismatched_total = 0`) under **vote-driven
subtree-weight fork choice**. With the W2 base read cache it replays at
**~3.45 slots/s** — above the ~2.5/s cluster rate, so a cold-start gap closes. On
2026-06-29 a fresh **Jito cold-start reached and HELD `replay_lag_slots = 0`** at the
tip (zero mismatches), the first time the Jito path closed the gap. The shred window
is a **frontier-anchored RAM-resident ring** (landed `70fbede`) that never
disk-spills at the frontier — the 2026-07-05 soak validated it under a 7.8k-slot lag
excursion + a repair-only ~103k-slot catch-up after the Jito proxy crashed mid-run
(`window_bytes=0`, `prefetch_faults=0`, `mismatched=0`; repair-only held the confirmed
tip). Further execute-throughput headroom (realized ~2–3× of a ~2.5–4× DAG ceiling) is
the W3–W5 target — the next work line.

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

**Top priority — replay execute-path overhaul: make replay never the bottleneck,
then 1:1 agave** (`docs/design/wip-replay-execute-path.md`, on the `wip-replay`
line). The shred-window never-starve redesign is **DONE and validated**
(frontier-anchored resident ring, `70fbede`, 2026-07-05 soak — see Recent). **W4
(the unified scheduler) is ALSO already landed and default-on** (`a96553d`) — see
Landed — but it under-delivered (0.79 of the DAG ceiling). The remaining constraint
is throughput margin: replay tracks cluster pace but has **no reliable margin** to
*hold* the tip through heavy-traffic bursts (the 2026-07-05 soak opened a
**7,858-slot** lag before recovering). North star: replay slots/s comfortably clears
cluster *peak* so a tx burst never knocks us off tip.

**The plan is measured, not guessed.** A live 180,059-slot soak gives the per-slot
serial wall (ms/slot): `sanitize_verify` **125**, execute **178**, `finalize`
**21.5**, `prepare` **14**, `take_slot` **5.4**. So the levers, reordered by measured
leverage (speed first, fidelity interleaved where it's the same code):

1. **S1 — verify-overlap + PoH/tick verify** (biggest lever, one commit): reorder
   the slot to agave's `confirm_slot_entries` (spawn sig + `Entry::verify` PoH +
   `verify_ticks` async → execute → join before freeze). Hides the **125 ms/slot**
   serial prefix *and* closes fidelity gaps #1+#2. *Top throughput AND fidelity win.*
2. **S2 — commit off the feed critical path** (W4 gap): serial commit is **~51%** of
   the realized-vs-ceiling shortfall. Move commit to handlers in relaxed order via a
   commit-order-independent lattice capture (agave-faithful). *Load-bearing;
   soak-gated.*
3. **S3 — read-cache sizing**: 83.6% hit + 290k evicts → raise `--read-cache-bytes`.
4. **S4 — W5 cross-slot pipeline**: overlap N+1 take/sanitize/verify and N−1
   finalize/flush with N execute; primary off-tip spike absorber.

Fidelity gaps to close alongside (audit 2026-07-05): **#1 PoH entry-hash** + **#2
`verify_ticks`** (folded into S1), **#3 block cost-limit check**, and fragile
defaults (Rent default, `TransactionProcessingConfig` default, hardcoded burn %).
Bit-faithful **only within the snapshot epoch** today — the epoch-boundary gap (#4:
rewards / feature activation / epoch-stake recompute / rent) halts replay at a new
epoch and is a separate `wip-replay-epoch` line (Phase 2, greenlit after Phase 1).

**`wip-replay` branch status (implemented, code-complete, PENDING one host soak):**
- **S1** (`c7c1b24`) — verify-overlap + PoH/tick verification (gaps #1+#2). Top lever.
- **S2** (`e4452e9`) — commit on the handler threads, off the feed critical path
  (targets the ~51% serial-commit share of the W4 realized-vs-ceiling gap).
- **S5** (`aa0277d`) — `feed_dispatch_ns` instrumentation (residual feed-serial fraction).
- **S3** (`fab95b6`) — base read-cache default 2→4 GiB + documented sizing loop.
- **F3** (`251d825`) — harden fragile defaults (Rent from sysvar, fail-loud blockhash
  window, explicit `TransactionProcessingConfig`).
- **F2** — block cost-limit check: **DEFERRED (blocked)** — a faithful port needs each
  tx's actual `loaded_accounts_data_size`, which is `pub(crate)` on the raw SVM path
  bm uses; it's a non-hash gate that never fires on honest data, so no approximate
  port (fidelity discipline). Tracked in the design doc.
- **S4** — cross-slot pipeline: **GATED** on S1/S2 host validation + re-measurement
  (its premise is stale after S2; the high-value form needs driver double-buffering).
- **Next action:** host-soak S1+S2 on `wip-replay` (`mismatched=0`, no spurious
  `BlockVerify` halt, realized/dag_ceiling + `feed_dispatch_fraction` A/B vs
  `REPLAY_SCHEDULER=bsp`) before any merge to `wip`. All build green, 57 tests, clippy clean.

Robustness / productization (surfaced by the 2026-06-29 runs):

4. **Lazy mmap-resident base index** — the cold-cache reopen reads all ~54 GB of
   index up front (~3.9 min on the Jito resume) to build a RAM jump table; bisect
   the index mmap in place (like the base data) instead, → near-instant lazy open.
   The only place the store design hurt us today.
5. **Periodic durable checkpoint** — durability is Ctrl+C-only; a `kill -9` (or a
   single mis-sent `send-keys C-c`, as happened 2026-06-29) loses everything since
   the last clean exit and re-catches-up. A periodic `state.bin` flush + a graceful
   drain signal make restarts cheap and safe.
6. **Serving layer (gRPC)** — stand up the Yellowstone streaming server over the
   confirmed frontier (proto types compile in `lib/wire`; nothing serves them). The
   "becomes a product" surface.

Deferred: a shred-derived tip metric (today the tip is a gossip-vote stake-weighted
proxy).

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
