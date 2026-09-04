# Agave processed/confirmed parity plan and the switch-proof assembly (session 9)

Revision evidence names `v0.1-spec-replay` commit `d529d7f` (2026-09-04,
session 9). This report records the operator's parity-completion plan and
the S1 landing that opens it. Runtime behavior is defined by the code; the
shadow stack remains evidence-only and the 52% latch untouched.

## Operator decisions recorded (2026-09-04)

1. **Ingress (blocker 7, design gate 2): closed.** F1 is confirmed to
   remain available after the 2026-09-05 Jito ShredStream shutdown; F1 is
   the named ingress for post-deadline runs and fixture capture.
2. **Blocker 3 + oracle starvation sequencing.** The account-view-hole
   investigation stays deferred while Phases 4-5 land, and is fixed during
   the divergence-evidence window before the acceptance soak — the 48 h
   exact-accounting gate cannot pass with the deterministic ALT fatals
   (four reproductions across both hosts, twin artifacts preserved) and
   the ~3 h starvation onset otherwise.
3. **Latch removal scope.** The one-shot (big-bang) 52%-latch removal is
   the plan's final step, executed only on explicit operator go with the
   divergence-evidence report in hand (per the standing 2026-09-02
   authorization's gate).
4. **Epoch boundaries in the unrooted confirmed chain.** Speculation keeps
   refusing boundary slots; the Phase 4 work adds loud evidence (metric +
   warning) when the confirmed chain approaches a boundary unrooted.
   Branch-local epoch artifacts stay deferred unless the soak shows real
   divergence. (~2.5-day boundary cadence means a 48 h soak likely
   crosses one; the refusal surfaces as a bounded processed/confirmed
   stall, attributed by the new evidence.)

## The recorded sequence

S1 (this session) → Phase 4 (freeze-keyed confirmed visibility, RAM
confirmed chain over frozen observer banks, pending-root evidence set,
violation fatal + extraction poisoning) → Phase 5 (root application from
supermajority root: durability, `finalized`, `Rooted`, and the reroot
family move from commit-time to root-time; the store never writes above
the highest applied root; older stores refused) → the shutdown root-drain
lifecycle (gossip stays alive to feed root aggregation; checkpoint only
when the pending-root set is empty + flushed; 15-minute configurable
timeout aligned with `make stop`'s 900 s) → `processed` publication +
fanout commitment-aware serving (pinned frozen-bank handles; `ConfirmedGate`
machinery removal) → the A1 divergence-evidence window **with the
blocker-3 fix** → the one-shot latch removal (operator gate) → the
acceptance soak on A1 (48 h uninterrupted from first exact match, zero
mismatch/fatal/channel/prefetch/store failures, processed/confirmed
transition-exact vs the node-tier reference, clean stop → checkpoint →
reopen ≥128 matches in 2 h, memory envelope + retention caps held).

Every slice: `make gate` green → P1 canary → A1 rotation → dated report.
Post-Phase-5 legs start `--fresh-snapshot` (root-semantics change refuses
older stores under reuse-is-clean-only).

## S1: what landed (`d529d7f`, gate green)

Vendored (pinned `3e51643`):

- `core/src/unfrozen_gossip_verified_vote_hashes.rs` — verbatim plus one
  import rewrite; its upstream unit test passes unmodified. Gossip votes
  for unfrozen banks park by exact `(slot, hash)` and drain into the
  latest-votes map at the matching freeze (agave's replay-stage path).
- `Tower::make_check_switch_threshold_decision` + `SwitchForkDecision`
  re-homed into `tower_selection` as free functions over the vendored HSF
  and the vendored `LatestValidatorVotesForFrozenBanks`. Recorded
  deviations (function header + DEPENDENCIES.md): upstream's FIRST
  accumulation loop counts per-bank `LockoutInterval` progress-map
  evidence bm does not track — the replayed latest-frozen-vote map
  approximates it with the exact predicate upstream applies to gossip
  votes; ancestry resolves hash-exactly (votes for versions bm never
  froze are skipped where upstream's slot-keyed BankForks would credit
  the version it holds); the stray-last-vote paths are unreachable for
  the never-restored session tower; the duplicate-rollback purged-vote
  check is hash-exact containment.
- `LatestValidatorVotesForFrozenBanks::max_replay_frozen_votes()` — a
  `[bm-parity]` accessor upstream does not need.

bm-side wiring:

- The shadow selector owns the vendored latest-votes + parking pair.
  Replayed votes and the FULL verified gossip stream (new
  vote-listener → feed channel, one batch per 100 ms tick) both enter it
  hash-exactly; gossip never weights HSF subtrees (the design's rule).
  Parking drains at every freeze — canonical and speculative sibling
  alike — and prunes below the root.
- `ShadowTower::select` now runs agave's `select_vote_and_reset_forks`
  order: the switch decision FIRST (a diverging best without an assembled
  proof is refused — `FailedSwitchThreshold` / duplicate-rollback —
  counted in `bm_replay_shadow_switch_refused_total`; a SameFork verdict
  under hash-exact divergence is the duplicate-slot slot-keyed collision
  and is refused conservatively; an assembled proof switches, counted in
  the new `bm_replay_shadow_switch_proof_total`), then votability
  (`is_recent` / `has_voted` / `is_locked_out` / thresholds) with NO
  ancestry descent (upstream does not descend; the previous
  descend-and-count was the recorded approximation), and only depth-8
  threshold failures veto (the shallow 4/5-depth `SWITCH_FORK_THRESHOLD`
  experiment checks upstream marks "log only" are demoted to evidence —
  `can_vote_on_candidate_bank`'s `vote_depth >= threshold_depth` guard).
- `set_root` clears the last vote when its slot falls at/below the fresh
  root (upstream `adjust_lockouts_after_replay`'s behavior) so a stale
  last vote cannot feed later switch checks against a pruned key.

Observer-profile degenerations recorded rather than ported: upstream's
failed-switch super-refresh reads `progress.my_latest_landed_vote` — the
zero-stake observer never lands votes, so upstream too would keep the
failed-switch decision and simply not vote; `heaviest_slot_on_same_voted_fork`
stays cut for the same reason (DEPENDENCIES.md notes it).

## Verification

- `make gate` green (fmt / check / clippy / 300+ workspace tests / release
  build).
- Ten shadow-module tests including the new: proof assembled across a
  clean fork split (with the lockout veto exercising the fresh-vote
  window first), insufficient proof refused (30% < 38%), duplicate-slot
  collision conservatively refused, gossip votes parking until their
  exact version freezes (a decisive 30% → 40% shape), and the
  shallow-threshold no-veto predicate.
- Upstream lockout expiry verified empirically against the pinned
  `solana-vote-program`: a count-1 lockout at slot N is locked at N+1/N+2
  and free at N+3 — the test shapes match exactly.

## Known edges carried

- The duplicate-slot collision refusal is liveness-only and rare on
  mainnet (the Phase 0 A1 corpus saw 36 duplicate-proof slots); if the
  soak shows it mattering, the fix is hash-exact ancestry inside the
  vendored predicate (a gate-6 conversation).
- The lockout-interval approximation counts strictly less evidence than
  upstream's progress-map loop in shapes where a validator's tower
  lockout outlives its latest observed vote; the direction is
  conservative (switch refused, tower waits), consistent with the shadow
  evidence role. Live A1 telemetry (`switch_proof_total` vs
  `switch_refused_total`) will size the gap.

Next: Phase 4 — freeze-keyed confirmed visibility and the RAM confirmed
chain over frozen observer banks.
