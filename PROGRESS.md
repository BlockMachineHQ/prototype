# bm — progress tracker

Living status of the `bm` substrate prototype. This file is the **current plane
state** of the work, so a fresh session starts here. For *how it is built* read
[`CLAUDE.md`](CLAUDE.md); for *why* read `docs/design/` (design history, bannered).

**Last updated:** 2026-06-27

## Current state (one-liner)

`bm` is a **confirmed-commitment linear replayer**: from a mainnet snapshot + a
live shred stream (turbine or Jito ShredStream), it replays slots **bit-faithfully**
to agave 4.0.0-beta.7 (`bm_bankhash_mismatched_total = 0`) under **vote-driven
subtree-weight fork choice**. It **tracks the live tip at small lag**; it does
**not** bootstrap-close a large cold-start gap.

## Landed (done + validated)

- [x] **Snapshot acquisition** — discover / fetch / unpack into a persistent
      rocksdb `AccountsStore` (CFs `accounts` + `meta`, schema v4).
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
- [~] **W6b live soak** (`bm --ingress jito` on `ssh snapshot`) — fidelity
      re-validated (`mismatched=0`), but a ~5–7k-slot cold-start gap (27-min
      download+unpack) did **not** close: catch-up is **old-slot-repair-bound**
      (~1–1.6 slots/s, below the ~2.5/s tip), so lag diverges. Confirmation is
      *not* the bottleneck (`gate_waiting=false`, `confirmed_tip` runs ahead).

## Open decisions (next)

The replayer tracks the tip at small lag but cannot bootstrap-close a
multi-thousand-slot gap. Pick a direction:

1. **Shrink the handoff gap** — keep `[snapshot, tip]` small so the live Jito
   stream feeds the frontier directly (no old-slot backfill). Matches "reach the
   confirmed tip with minimal friction." Needs faster unpack / spool convergence.
2. **Attack catch-up throughput** — profile the old-slot repair-completion ceiling
   (peer serving, 4 s nonce expiry, tail-shred redundancy) and the execute ceiling,
   to exceed 2.5/s during catch-up. Real R&D; may be unwinnable for huge gaps.
3. **Accept the limit** — fidelity on consolidated `wip` + Jito is proven; treat
   large-gap bootstrap as a documented constraint and move to the next feature.

Deferred: a shred-derived tip metric (today the tip is a gossip-vote stake-weighted
proxy).

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production, no
gRPC server (Yellowstone proto types compile in `lib/wire` only; nothing serves
them).
