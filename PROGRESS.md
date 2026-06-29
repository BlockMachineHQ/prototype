# bm — progress tracker

Living status of the `bm` substrate prototype. This file is the **current plane
state** of the work, so a fresh session starts here. For *how it is built* read
[`CLAUDE.md`](CLAUDE.md); for *why* read `docs/design/` (design history, bannered).

**Last updated:** 2026-06-30

## Current state (one-liner)

`bm` is a **confirmed-commitment linear replayer**: from a mainnet snapshot + a
live shred stream (turbine or Jito ShredStream), it replays slots **bit-faithfully**
to agave 4.0.0-beta.7 (`bm_bankhash_mismatched_total = 0`) under **vote-driven
subtree-weight fork choice**. With the W2 base read cache it replays at
**~3.45 slots/s in lighter-traffic regions** — above the ~2.5/s cluster rate, so a
cold-start gap closes there. Throughput is **congestion-dependent**, though: a
2026-06-27 congested cold-start (~1300–2600 tx/slot) tracked at **~2.25 slots/s ≈
0.95× cluster**, the gap holding rather than closing. What *is* unconditional now is
the catch-up plumbing — repair takes over from the spool seed cleanly, no hard stall.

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
      `store-lt-check` deleted. `docs/design/bm-accounts-store.md`. **Code landed
      (69 tests pass); host-validation in progress on branch
      `wip-mmap-accounts-store`.**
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
      slots/s, above the 2.5/s tip in lighter traffic (congestion-dependent).**
      `--read-cache-bytes`.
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

- [x] **Stall diagnostic** (`feed.rs`, commit `b0ea05f`) — a paused replay
      frontier now self-classifies: child-block-missing (repair) vs
      child-on-disk-but-descendant-votes-not-yet-harvested (confirmation). The
      periodic feed line carries `forkchoice_confirmed_tip` + `gate_waiting`.
- [x] **First Jito-ingress cold-start, end-to-end** (2026-06-27,
      `docs/reports/2026-06-27-jito-ingress-catchup.md`). From a fully wiped state:
      clean bootstrap, **5469 slots `mismatched=0`**, and — unlike 2026-06-20 — **no
      hard stall** (repair took over from the spool seed cleanly, the frontier
      advanced past it). But it landed in a **congested region** (~1300–2600 tx/slot)
      and replay held at **~2.25 slots/s ≈ 0.95× cluster** — the gap held, not closed.
      Net: catch-up *plumbing* is solved; *convergence* is congestion-dependent, still
      bounded by the dependency-level execute path (~2.0× of a 2.5–4× DAG ceiling,
      ~6/12 cores busy) → W3/W4/W5.
- [x] **Catch-up throughput lifted ~5×** (`631dc2b`, host A/B on `ssh snapshot`, 12
      cores). Phase 0 found account loads were **87% of SVM execute time** (the old
      "not load-bound" read was wrong). The W2 read cache (88% hit) cut that to
      ~22% and lifted replay **~0.8 → ~3.45 slots/s** — above the ~2.5/s tip in a
      lighter-traffic region, so the gap closes *there* (`catchup_eta` finite). On 12
      saturated cores the cache also frees CPU for repair (`buffered_slots` 1 →
      ~240). `mismatched=0` throughout. This resolves the prior W6b finding —
      catch-up was load-bound, not (only) repair-bound.

## Open decisions (next)

Catch-up *plumbing* is solved (no stall); *convergence* is congestion-dependent —
the 2026-06-27 congested run held at ~0.95× cluster. The remaining target is the
**5 slots/s** stretch goal (`docs/design/agave-parity-throughput.md`), so replay
clears cluster pace even in congested regions; per-tx cost is no longer
load-dominated, and the true-DAG compute ceiling measures **~4×** while the
level-barrier scheduler realizes only ~2.3×. The remaining agave-parity levers:

1. **W3 — overlap verify + restore PoH parity** — spawn sig/PoH verify async
   alongside execute (agave `confirm_slot_entries`); hides the ~11% serial
   sanitize prefix and closes the missing entry-hash check. *Moderate.*
2. **W4 — unified scheduler** — continuous-dataflow dispatch (no level barriers)
   to lift realized parallelism from ~2.3× toward the ~4× DAG ceiling. *High; the
   2× lever.* Mind the handler-count caveat on 12 cores.
3. **W5 — cross-slot pipeline** — overlap the non-execute stages across slots.

Deferred: a shred-derived tip metric (today the tip is a gossip-vote stake-weighted
proxy).

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
