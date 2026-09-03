# Phase 2 session: window multi-take/head-sharing, exact ancestry (+ regression wedge), observer groundwork, cost admission, Tower vendoring

Revision evidence in this report names `v0.1-spec-replay` commits
`9f61f8a`, `a8f878c`, `9e9dc32`, `1c7db41`, `6b8384e`, `2ae1b4d`
(2026-09-03, session 6). Nothing here changes protocol behavior beyond
what the commits' tests and the named runs demonstrate.

## Landed (gate green after every commit; 35 suites, 420+ tests)

1. **`9f61f8a` — window multi-take + head-sharing versions** (Phase 1
   remainder / P0-10): head-sharing sibling completion verified by the
   chained merkle root against the primary's previous FEC set (the same
   relation agave's blockstore checks between consecutive sets); per-set
   root maps with chained-root routing so a multi-set conflicting version
   stays one sibling; sibling completion under a complete primary
   publishes its own `InsertResult::Completed`; head-aware promotion
   (P0-7 rescue extended to later-set versions);
   `take_slot_version(slot, root)` + `completed_versions(slot)`. bm-shred
   76 tests (4 new, 1 updated). Also fixed en route: the feed's
   per-version classification already handled second completions, so no
   feed change was needed for signaling.
2. **`a8f878c` — exact observed fork ancestry** (`ForkAncestry` replaces
   `SingleForkGraph`): (slot→parent) completion edges above the committed
   root, ordering below it, fork branches `Unrelated`, unobserved slots
   `Unknown`; feed inserts edges on completions and advances the root on
   commits. 4 new semantics tests.
3. **`9e9dc32` — observer-bank groundwork**: `SpeculativeScratch`
   (private-write CoW view over the shared overlay, read-through to the
   committed frontier's view, zero W2/durable pollution, `take_writes`
   for the future promote path); `ObserverBank` (identity + cheap exact
   branch-scalar snapshot + typed dead-class ledger); `ObserverForks`
   (bounded 8,192-bank registry, root supersession, oldest-first
   eviction) — **live in the feed**: every completed conflicting version
   flows in by identity. Execution integration is the recorded next
   slice.
4. **`1c7db41` — per-slot block-cost admission** (Phase 2 item): the
   pinned `solana-cost-model` crate consumed directly (per
   DEPENDENCIES.md's resolution) — per-slot `CostTracker` on
   `BranchLocalState`, estimated `CostModel::calculate_cost` per
   sanitized tx, exact upstream `try_add` first-offender semantics.
   Evidence mode on the single-fork runtime (warn +
   `bm_replay_cost_admission_rejected_total`); the fatal/dead-bank
   decision moves to actual-executed-cost parity.
5. **`6b8384e` — Tower processing-selection leaf set vendored**
   (Phase 3 prep): `is_recent`/`has_voted`/`is_locked_out`,
   `check_vote_stake_thresholds` (+ single-threshold helper, optimistic
   bypass), the switch kernel, `is_valid_switching_proof_vote`,
   GCA/descendant helpers; `VOTE_THRESHOLD_SIZE` re-declared without the
   solana-runtime dependency. 5 new tests.
6. **`2ae1b4d` — the ancestry regression fix** (see below).

## The exact-ancestry regression (both canaries wedged; fix landed, live validation pending)

`a8f878c`'s edge wiring covered only the live completion handler's
first-completion arm. Two paths bypass it:

- the **parallel-bootstrap spool seed** (`run`'s `initial` map): every
  spool-seeded slot above the root lacked its edge;
- the **blocker-4 completion-map hole healing** (harvest
  `run_or_request`).

Consequence: the program cache's `extract` visibility predicate
(`deployment_slot <= latest_root_slot || relationship(deployment_slot,
batch_slot) ∈ {Equal, Ancestor}`) answered `Unknown` for programs
deployed inside the seeded gap — and because bm never calls the cache's
`reroot` (ordering below `latest_root_slot` alone answered everything
under `SingleForkGraph`), the fallback relationship was load-bearing for
the first time. The loader re-enqueued forever:
`ProgramCache::assign_program() failed` × 757k (P1) / 9.2M (A1), wedging
one slot mid-execution.

**P1 canary** (`a8f878c`, resumed ~443830.5k): deployed program at slot
`443830867` inside the resume spool; frontier froze at ~`443831063` at
01:10:14Z; SIGINT stop at ~01:35 timed out at 900 s (no escalation, per
policy); process pid 1789977 still spinning at last check 01:53Z.

**A1 soak** (rotated onto `6b8384e` at 01:29Z, resumed `443845210`):
deployed program at slot `443849254` inside the spool gap; frontier
froze at `443850449` at ~01:55Z; SIGINT stop at ~02:00 timed out at 900
s; process pid 727305 still spinning at 02:15Z.

The fix (`2ae1b4d`) seeds the ancestry from `initial` at feed start and
inserts healed holes' edges in lockstep (regression-asserted). It is
gate-green but **not live-validated**: both hosts' bm processes must be
cleared by the operator before any relaunch (port and store contention
with the wedged processes).

### Recovery state (for the operator decision)

- Both wedged legs published **no checkpoint**. The on-disk checkpoints
  are the prior legs' clean ones (P1 `state.bin` 00:59:30Z from the
  `a8f878c` canary stop; A1 `state.bin` 01:27:59Z from the accepted
  `1fcef18` soak stop). Each wedged process holds unflushed hot writes
  beyond its checkpoint, so after the processes are killed **the stores
  are dirty at the frontier** — under reuse-is-clean-only the next legs
  must start `--fresh-snapshot` (or the operator names another decision).
- Exact wedge signatures to clear: P1 pid 1789977, A1 pid 727305
  (`target/release/bm --ingress jito ...`). `make stop` from the current
  checkouts refuses (binary identity changed after the pull); direct
  signals beyond the policy's single SIGINT are the operator's call.

## Host evidence (chronological)

- **A1 Phase-1 + commitments soak, `1fcef18`** (22:04Z→01:28Z clean
  stop): **3 h 24 m continuously at tip, 140,864 matched,
  `bankhash_mismatched=0`, `buffered_slots_dropped=0`**, clean stop and
  checkpoint verified. This is the Phase-1 A1 soak window the STATUS
  recorded as outstanding; the leg that followed (on `6b8384e`) is the
  wedged one above and does not subtract from it.
- **P1 canary, `9f61f8a`→`a8f878c`**: two short healthy windows (the
  `9f61f8a` leg resumed 00:52Z, 0 mismatch; the `a8f878c` leg resumed
  01:00Z and replayed 1,379 slots 0-mismatch before the wedge at
  01:10Z).
- **sahil leg-5 (minimal index)**: operator-restarted via
  `./run-agave.sh`; validator alive 2 h 30 m+ at last check (~39 GB RSS,
  index build grinding past the prior OOM band). The pane's post-start
  RPC check errored (RPC not yet up) but the validator runs on. Strict
  pinned-observer matched window still pending a surviving bootstrap.

## What "speculative replay" now has, and what remains

Reached tonight: multi-version windows (head-sharing + per-version
take), exact fork topology, the observer-bank registry live on real
traffic, per-slot cost admission, and the Tower selection leaves
vendored. Remaining to actual speculative EXECUTION (Phase 2 core):
replay over a `SpeculativeScratch` (the driver execution re-platforming:
per-bank bank-hash/LT-hash machinery, sysvars/reward state CoW), the
replay scheduler over `ObserverForks`, status-cache insertion ancestry,
actual-cost admission reconciliation, retention metrics; then Phase 3
(HSF-fed selection, Tower-processed publication, one-shot 52%-latch
removal).

## Addendum (03:30Z): fix live-validated on both hosts

The operator cleared both wedged processes, wiped `~/.blockmachine`, and
relaunched `make run` (default `--fresh-snapshot`) on `2ae1b4d` at 02:37Z
(A1) / 02:39Z (P1) — each bootstrap reproducing the exact wedge shape (a
large spool seed over the full snapshot-to-tip gap). By 03:29Z:

| Host | State | Matched | Mismatch | Drops | `assign_program` errors |
|---|---|---|---|---|---|
| A1 | tip (lag 3), slot 443868387 | 7,826 | 0 | 0 | **0** |
| P1 | tip (lag 0), slot 443868372 | 7,612 | 0 | 0 | **0** |

A1's catch-up crossed the region where the `6b4384e` leg wedged
(`443849k`-`443850k`) with zero errors. Both hosts remain running on
`2ae1b4d` as the Phase-2 soak (A1) and canary (P1) lines.

sahil leg-5: the 2.5-hour minimal-index validator ended (another
restart cycle); a fresh attempt began ~03:23Z — still operator-managed,
strict pinned-observer window still pending a surviving bootstrap.

Recorded follow-up (next session): call the program cache's
root-advance (`reroot`) at commit so committed deployments answer via
the `≤ latest_root_slot` fast path — structural defense-in-depth beyond
the seeded-edge fix, matching agave's root-advance lifecycle; needs care
around bm's own epoch/environment swap.
