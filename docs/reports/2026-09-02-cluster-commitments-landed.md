# Cluster commitments (processed/confirmed/finalized) — landed and validated

2026-09-02. Revisions `df8a7c4` (confirmed), `2d2e1c6` (finalized),
`a5f7f59` (trace comparison), `4b7e536` (algorithm-tier differential), on
`v0.1-spec-replay`.

## What landed

bm now computes and serves Agave-parity cluster commitments on the current
52%-gate runtime, additive to it:

- **`confirmed`** — exact-`(slot, bank hash)` distinct-voter tallies
  (`SlotConfirm`, now latching both the 52% duplicate and the >2/3
  supermajority crossings from one tally, truncated
  `VoteStakeTracker::check_votable_thresholds` semantics). The new
  `CommitmentTracker` (lib/replay/commitment.rs) is fed by successfully
  replayed votes and sig-verified + authorized-voter gossip votes (the raw
  peek harvest deliberately excluded, per the observer-bank input table);
  publication is slot-keyed once bm holds the committed slot
  (`notify_or_defer` parity): catch-up crossings publish immediately, tip
  crossings pend until the commit flushes ascending.
- **`finalized`** — `get_highest_super_majority_root` semantics
  (commitment_service.rs:54-66): vote-account Tower roots (gossip-carried,
  monotone per account) weighted by delegated stake; the descending-root
  cumulative >2/3 crossing, clamped to bm's committed frontier.
- **Surfaces** — `SlotPhase::Confirmed` bridge events; view
  `cluster_confirmed_slot`/`cluster_finalized_slot`; RPC and stream
  `confirmed`/`finalized` resolve to the cluster commitments (the 52%
  `ConfirmedGate` remains a separate, transitional phase);
  `bm_replay_cluster_{confirmed,finalized}_*` metrics; dashboard v18 panels.
- **Gossip vote verification now retains the attested bank hash and Tower
  root** (previously discarded — the observer-bank design's parsing change).

Documented deviations (code comments): `processed` still names bm's
committed frontier (Tower-parity votable selection is the observer-bank
Phase 3 remainder); the root aggregation consumes gossip-carried roots only
and stakes are snapshotted per voter's last observed vote epoch; both
commitments are session-local RAM state re-crossing after restart.

## Algorithm tier

`4b7e536` drives bm's `SlotConfirm` and the vendored pinned-Agave
`VoteStakeTracker` with identical heterogeneous-stake vote streams in
agave's `THRESHOLDS_TO_CHECK` shape (`[2/3, 52%]`): identical first-crossing
indices for both thresholds, silence below them. Upstream unit tests of the
vendored modules remain green.

## Node tier: 40-minute matched window at tip (P1, a5f7f59)

P1 canary `a5f7f59` (fresh snapshot, catch-up with 3,543 confirmed
crossings published via the immediate-visibility path, first supermajority
root at `443626317`), tip-held, against `api.mainnet-beta.solana.com`
`getSlot` polled at 1 s (2,107 rows; window 07:00-07:40Z,
2,026 time-aligned samples; reference poller + report under
`/home/bm/matched-window-20260902/` on P1).

Time-aligned `reference − bm` lead/lag (slots; positive = bm behind):

| commitment | median | p5 | p95 | min | max |
|---|---|---|---|---|---|
| processed | +1 | −1 | +3 | −2 | +10 |
| confirmed | +1 | 0 | +4 | −2 | +11 |
| finalized | +5 | +3 | +7 | +1 | +12 |

Containment (every slot the reference observed must exist on bm's side):
processed 2025/2025; confirmed 2023/2025 (two slots `443635030`,
`443641797` the reference confirmed but bm's tally never crossed —
momentary vote-coverage loss healed by the next crossings; both sides
re-converged to median +1 immediately). Finalized containment is
step-granularity (bm publishes its own crossing subset, always behind:
min lead +1, never ahead of the reference RPC) — consistent with the
design's finalized contract (later is allowed, earlier than the observed
supermajority root is not; bm publishes exactly the observed root).

Live spot check at 07:00Z: bm processed `443634215` = reference processed
exactly; confirmed −1; finalized −3.

## Runs

- P1 canary `a5f7f59`: healthy at tip through the window (zero
  mismatch/fatal/drop; heals active). Continues as the commitments canary.
- A1 soak `db3ae38` (Phase 1 core + blocker-4 fix): reached tip in ~45
  minutes from a fresh snapshot (lag 3, ETA 0; 5,972 matched, 0 mismatched,
  0 drops; 1,257 heals; 52 GiB available). Continuing as the Phase 1 soak.
