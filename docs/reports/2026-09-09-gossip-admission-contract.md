# Pinned Gossip Admission Contract

## Identity and Scope

Operator-approved local continuation on 2026-09-09. bm-only slice: the
admission kernel is pure/explicit-input at the pin and was ported verbatim
rather than exported (the surrounding listener is Bank-coupled; `VoteStakeTracker`
and `UnfrozenGossipVerifiedVoteHashes` were already shared at the pin). Agave
remains `1eec90b0590d7d995d1dd32e99e1a87238d1b645`. No host, running
executable, store reuse, or original-worktree edits occurred.

- bm base: `4c27c32c8073345ee287928469ff26f44d632d47`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested diff and has the above base as its parent.

## Admission Kernel (lib/shred/vote_tally.rs)

`SlotConfirm` now carries the pinned `SlotVoteTracker::add_optimistic_vote`
contract (core/src/cluster_info_vote_listener.rs:82-121):

- `MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT = 2`: a voter whose budget is exhausted
  seeing a new hash is dropped entirely — no tally insert, no crossing, no
  budget charge (`hash_capped`, verbatim :105-108). At-cap re-votes of an
  admitted hash are observationally identical to the pin's all-false return.
- Budget increments only on an admitted first (voter, hash) (:110-118);
  re-votes are free; zero-stake voters are charged like the pin.
- Crossings are per-hash one-shot with the pinned floor formula
  `old_stake <= T && T < new_stake` (vote_stake_tracker.rs:30-31), computed
  latch-independently: a second distinct hash crossing 0.52 after the slot
  latch reports `newly_duplicate_crossed = Some(hash_b)` with
  `newly_confirmed = false`. Slot-level latches remain as bm composite state.
- `#[serde(skip)]` on the budget keeps the bincode checkpoint layout
  byte-identical; oracle CHECKPOINT_VERSION 3 and `reject_trailing_bytes`
  normalization are untouched.

The cap now also binds the oracle and bank-evidence consumers of `SlotConfirm`,
matching the pin (its `add_optimistic_vote` caps replay votes identically).

## Conflicting-Crossing Fatal (commitment.rs, feed.rs)

Pinned ReplayStage asserts process-fatal on a second duplicate-confirmed
notification naming a different hash (replay_stage.rs:2657-2666). bm now
records a sticky `conflicting_duplicate_confirmed (slot, latched, crossed)`
when `newly_duplicate_crossed` differs from the latched hash — including after
the 2/3 latch (the previous optimistic-stop early-out was removed so post-2/3
flips are detected; no double publication or latch churn occurs, asserted by
tests). `publish_repair_selection` checks the flag first and returns a typed
`ReplayFeedError::RetainedInvariant` — bm's quarantine fail-closed path, not a
raw assert — quoting both hashes and the pinned split-tolerance rationale.

Three tests that previously codified silent survival now assert the fatal; the
local-precedence behavior (local replay confirmation beats a conflicting gossip
hash; mismatch only logged) is retained as its own test and remains pinned
parity via cluster_slot_state_verifier.rs:756-786.

Confirmed-slot re-observation (F1 fix) skips intake charging and
tracked_slots/pending re-insertion while still re-creating the per-hash tally
for conflict detection — bounded by voters × 2 hashes and retired with the
applied root — so benign echo on confirmed slots cannot exhaust the terminal
intake quota. Canary and quota tests were extended to prove both properties.

## Listener Contract (vote_listener.rs, main.rs, metrics.rs)

- Future bound: gossip votes whose last-vote slot exceeds
  `supermajority_root() + 50_000` are dropped at intake
  (`MAX_VOTE_SLOT_DISTANCE_FROM_ROOT`, pinned :65/:828-836), counted as
  `bm_votelistener_too_far_ahead_total`. bm's parse retains only the last-vote
  slot; for well-formed ascending votes this equals the pin's any-named-slot
  check (documented; malformed far-future middle slots have no state impact).
- Forwarding gate: a vote is forwarded to the shadow channel exactly once per
  (voter, slot, hash) when its kernel outcome is `counted && !hash_capped`
  and stake > 0 — the pinned is_new gate (:764-770). A listener-owned
  `ForwardGate` dedups the kernel's counted re-fire after 2/3 tally retirement
  and is pruned at the tracker's `applied_floor()` (F2 fix), holding the
  `[applied_floor, supermajority_root)` band so nothing re-forwards there.
- Channel: `bounded(1024)` batches (~102 s of 100 ms ticks; tens of MB at
  mainnet vote rates), `try_send` with full AND disconnected drops counted
  (`bm_votelistener_shadow_send_dropped_total`); the listener keeps ticking
  and commitment still latches while the channel is full (end-to-end test).
- Feed gossip drain is drain-until-empty (≤64 batches/iteration,
  completion-channel pattern); Disconnected handling unchanged.

Documented deviations (named, not blended): bm admits `slot == applied_floor`
(boundary adjudication) where the pin rejects `<= root`; bm's future bound is
last-vote-keyed; the ForwardGate is listener-session RAM (a listener-only
restart re-forwards live-tally votes once; parking dedups — pin-equivalent).

## Validation

Scoped runs during development: bm-shred vote_tally 7/7 inline + 7/7 parity
differential (five new cases incl. exact floor boundaries and two-hash
streams); bm-replay filtered 63 then full 389→390 after fixes; bm bin 16→51
after listener tests. Two intermediate failures were fixed (a band-test
fixture missing the bootstrap floor prune; a ForwardGate re-fire after 2/3
retirement requiring the gate).

Integrated `make gate` (before review fixes): 767 passed / 0 failed. Five
review findings — F1 confirmed-slot intake exposure (MEDIUM), F2 forward-gate
prune band (MEDIUM-LOW), F3 disconnected drop accounting, F4/F5 doc
inaccuracies — were fixed and the full gate re-run passed: **767 passed / 0
failed / 0 ignored** (390 replay, 96 shred, 51 bm, 54 snapshot, 43 store),
zero warnings, release build green. The previously-observed flaky
`retained_compiled_cache...` test passed in both runs. One unrelated flake
appeared once in a first gate invocation
(`bm_snapshot::tests::streamed_bootstrap_verifies_image_and_identity`, mock
HTTP 404) and passed on rerun and in the clean gate; it predates this slice's
files and is worth watching. Expected panic-path test output and the
pre-existing proc-macro-error2 future warning were non-fatal.

Cargo.lock untouched; no new dependencies.

## Limits and Remaining Work

Local, source-verified parity of the producer contract. Not established: the
split fatal's deferral window is at most one speculative sub-iteration (the
only consumer in that window is fail-closed against the latched hash);
independent runtime reproduction (STRAND, restart incidents) is unproven;
dead-bank repair transitions, epoch/sysvar seams, bootstrap cancellation and
retry policy, and all performance gates remain open. A1 remains protected and
untouched.
