# P1 root-cost iteration 1: rebase hot-path reduction (2026-09-15)

Operator authorized an iterative fix/measure/stop/analyze/resume loop on P1
against the root-application cost ranking from
[the 2026-09-15 profile session](../logs/) (rebase 18.3 > submit 10.35 >
adopt 9.11 ms per application, near-tip). This report records iteration 1 on
branch `bm-replay-root-cost-experiment`.

## Candidate

Two commits over `fa69331` (runtime-identical to `772ea5e`):

- `cde382c` ops: label truncated JIT-map leaves as SBF execution in profile
  analysis. Analyzer-only; no runtime effect. `perf` names anonymous exec
  memory `/tmp/perf-<pid>.map` and nothing writes that file, so JIT-region
  samples resolved to `[unknown]` leaves and were mislabeled "Exec pool /
  rebase / helpers" (~19% of session CPU). The enumeration-based
  reclassification (rBPF JIT is the only anon-exec producer in the dependency
  graph at these pins) moves them to "SBF execution (JIT leaf,
  unwound-truncated)"; `unresolved_cpu_leaf_pct` still counts them.
- `53684e8` replay: cut per-root stakes rebase hashing and batch-constant
  work, all output-identical:
  1. rebase-ephemeral `BranchStakesDelta` maps, the rebase `visited` set and
     the `adopt_root` key set use a local Fx-style hasher with capacity
     presizing (live maps and `ReplayVoteAccounts` stay on the vendored std
     hasher that `clone_and_filter_vote_accounts_for_vat` pins);
  2. `BranchStakesDelta` shares `StakeHistory` through an `Arc` (rebase no
     longer clones the Vec per bank; publication materializes one copy);
  3. the parallel batch computes the shared baseline's sizing inputs and key
     universe once per batch instead of once per bank, preserving the
     charged byte total exactly (admission behavior unchanged).

  New regression: two caches from the same seed drive an identical
  bank/adoption sequence, rebase one side serially and the other via the
  parallel batch, adopt the same rebased descendant, and must produce
  identical `checkpoint_blob` bytes. Full local and P1 Linux `make gate`
  passed (450 replay tests, 2 ignored; profiler self-tests included).

Red-team note carried into this iteration: the proposed
`VoteAccountInner::eq` pointer fast path was dropped before implementation.
`Arc<T>: PartialEq` already short-circuits pointer equality, so the hot
compare pairs (distinct Arcs from distinct executions) would not hit it; the
remaining rebase cost is dominated by byte-equal-distinct-Arc vote-account
compares, whose honest fix is content interning — a separate proposal.

## P1 loop (host bm-eu-p1)

- Baseline: PID 2330324 on clean `fa69331`, tmux `bm772`, at tip.
  Window 12:16:25–12:22:01Z, 1092 slots advanced, gap 16→1.
- `make stop` from the same unchanged checkout: exit 0, clean checkpoint
  verified (`ledger/extracted/db/state.bin`).
- Checkout `bm-replay-root-cost-experiment` (`53684e8`), full Linux gate
  passed, `make run` resumed the checkpoint (resume_slot 447248971,
  no re-extract), caught up to tip (gap 14) in ~19 min.
- Post-fix window 12:53:15–12:59:03Z, 1108 slots advanced, gap 11→8.
  Same metric differencing method both windows
  (`bm_replay_wall_stage_ns_total` deltas over processed-slot deltas).

## Measurement (ms per advanced slot, near-tip)

| stage | baseline | post-fix | delta |
|---|---|---|---|
| root.rebase | 16.13 | 13.73 | **−2.40** |
| root_write.submit | 10.66 | 9.23 | −1.44 |
| root_write.adopt | 8.15 | 6.27 | −1.88 |
| root.apply (incl. root_write) | 21.48 | 18.02 | −3.45 |
| feed.root total | 41.27 | 35.36 | **−5.91** |
| feed.candidate | 169.83 | 179.86 | +10.03 (noisy) |
| slot.execute | 121.22 | 132.50 | +11.28 (noisy) |

Attribution: rebase and adopt were changed directly (adopt contains
`adopt_root`, whose key set is now Fx-hashed and presized). submit is
untouched code; its movement is within observed window variance. execute and
candidate moved with transaction mix and are single-window noisy; both legs
held tip with zero mismatch. Correctness over the post window:
mismatch 0 (135,797 matched cumulative), prefetch faults 0, unreconciled
178→180 (+2, bounded age-outs), flush errors 0.

## Limits

- Two single ~6-minute at-tip windows; per-stage deltas of ±1.5 ms are within
  window noise. The rebase and feed.root improvements exceed that band and
  are mechanically expected from the change.
- No CPU profile of the fixed binary yet; the 2026-09-15T103258Z session
  pinned rebase at ~4.6% CPU (deep vote compares 2.4%, visit closure 2.0%,
  SipHash 1.4%), of which only the hashing/structure share was addressed.
- Remaining ranked headroom: rebase ~13.7 (deep compare share unaddressed),
  submit ~9.2, adopt ~6.3 ms per application.

## State after this iteration

P1 leg live on clean `bm-replay-root-cost-experiment` @ `53684e8`, tmux
`bm772`, at tip. Default-path store reused after verified clean stop. No A1
or snapshot changes. Next queued work (operator loop continues): submit/adopt
sub-stage attribution before any further code change (sibling wall scopes or
an operator-gated focused capture), and the vote-account compare/interning
proposal for the remaining rebase cost.
