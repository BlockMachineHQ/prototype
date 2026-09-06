# STRAND and Oracle Local Hardening

## Scope and Identity

Local implementation and validation on 2026-09-06, following the operator's
approval of the urgent-blocker plan. Branch: `v0.1-spec-replay`.

- Base revision: `5678e5ff85e0e0931f31d6a066687b1693e8169b`.
- Candidate: uncommitted working-tree changes; no commit, push, or deployment.
- SHA-256 of `git diff --binary -- bin lib` at validation:
  `743ebee45df9247b0bb8dba3e3524755267a0ca8751c36555cb96787952075bb`.
- Agave source verified against the Cargo pin:
  `3e516432e5d4029c16ee88c59a9bda02e997cb5a`.
- Validation platform: local macOS. No P1/A1 access, live network replay,
  historical RPC request, or preserved runtime-store operation occurred.
- Dependency pins, checkpoint schema and oracle-v3 field layout, the oracle
  evidence source, its threshold, and the replay latch were not changed.

This is local correctness evidence, not live attribution of the historical
STRAND family or acceptance of oracle coverage. Current gates belong to
`STATUS.md`; current host authorization belongs to `CLAUDE.md` and
`docs/development/hosts.md`.

## Implemented Boundaries

`SpeculativeScratch` now owns open/frozen/taken state under the write-map mutex.
Freeze compares all raw final keys and account values against the independent
hash-input map before the hash fold filters unchanged rewrites. Zero-lamport
values normalize to deletes. No extra full account history is retained. Each
scratch has an identity, birth slot, and execution mode for tracing.

Canonical promotion requires a matching frozen canonical scratch, once.
Preparation cannot replace a leftover scratch. Direct bootstrap writes remain
available only before the driver's first replay preparation: a missing scratch
after promotion/discard cannot silently route later writes into pending state.
Failure remains supervised/fail-closed. Individual diagnostic scratch probes
cannot abort fatal-artifact publication when a consistency assertion poisons
the scratch mutex; normal execution does not recover from poison.

Three demonstrated account-view/isolation defects were corrected:

- Zero-lamport scratch writes no longer expose a live-looking account.
- ALT lookup resolves scratch/read-through once, so a scratch deletion does not
  resurrect a shared table. Read-through provenance is preserved.
- Speculative freeze no longer inserts a delta into the canonical slot-keyed
  account-publication stash, including when canonical replay skips that slot.

The overlay cache has an independently reproduced concurrency defect: a reader
can copy an old durable value, pause, then cache it after promotion and flush
have installed a newer value or deletion. Holding the hot read guard through
cache lookup/refill closes that interval. Uncached base reads release the guard
before accessing storage. The test pauses at the exact copy/refill boundary
using channels, not sleeps; it covers both overwrite and deletion.

The cache regression failed before the fix with modification slot 1 returned
instead of durable slot 2, then passed after it. This establishes a real stale
view bug, but not that it caused the table with 20 rather than 27 addresses in
the preserved A1 incident.

## Oracle Evidence

The production feed and deterministic harness share oracle initialization.
The harness now retains actual oracle state, reconciles real harvested votes,
and serializes the live partial tallies rather than synthesizing a new head-only
oracle at shutdown. No restore repair/reset mechanism was added.

The existing boundary fixture had two independent reasons not to establish
successful voting: it placed PoH blockhashes in vote bank-hash attestations, and
it omitted the native vote/system program accounts. Processor builtin cache
registration does not substitute for invoked program accounts. The strengthened
test initially failed at slot 41 with no successfully harvested vote; the
missing program produced a fees-only result in pinned SVM loading. Correcting
the fixture, not weakening success assertions, made it pass.

The reference leg alone signs entries, using completed bank hashes for votes
and valid PoH blockhashes for transaction recency. The other leg consumes those
identical signed entries with different handler parallelism and three clean
restarts at slots 64, 80, and 90. Staggered validator votes leave a partial tally
at each checkpoint. Both legs end at slot 97 with:

| Computed | Matched | Computed Pending | Mismatched | Computed Age-Outs |
|---|---|---|---|---|
| 58 | 56 | 2 | 0 | 0 |

Account images are compared per slot and after durable flush, including sysvars
and a self-closing funding sequence. At slot 60 a source drains its balance
minus its fee into an absent newborn wallet; the newborn spends in a later
entry that slot and again in slot 61. After every restart the source remains
absent, the newborn has 1,979,985,000 lamports, and its recipient has
1,020,000,000 lamports. No historical store is involved.

Separate pure-oracle tests compare normalized logical checkpoint state after
every event and restore, across partial tallies, duplicate voters, adjacent
epoch contexts, both event arrival orders, mismatches, cluster-only evidence,
and more than two retention-window distances. Serialization order of HashMaps
is not treated as logical identity.

A real SVM test establishes the starvation discriminator:

| Vote Input | Result | Harvested | Payer Fee | Oracle Match |
|---|---|---|---|---|
| Funded, authorized, matching bank hash | Successful | 1 | 10,000 | 1 |
| Funded, authorized, differing bank hash | Executed failure: `SlotHashMismatch` | 0 | 10,000 | 0 |
| Missing payer, matching bank hash | Unprocessed: `AccountNotFound` | 0 | None | 0 |

The test performs sanitization, signature and PoH verification, SVM execution,
freeze, reconciliation, promotion, and flush. Failed votes do not fabricate
oracle mismatches and preserve vote-account data. This proves that earlier
local bank divergence can withhold its own attestation from a success-only
oracle. It does not identify the dominant failure class on the historical legs.

Bounded-label execution and oracle-intake counters plus separate pending/floor
gauges now expose these paths. Definitions belong to `lib/replay/src/metrics.rs`;
no per-account/signature metric labels or new per-failure log stream were added.
The successful-vote collector also includes pinned Agave's simple-vote guard.
Neither failed votes nor raw gossip were added to the oracle evidence source.

## Evidence Corrections

- Fresh starvation is recorded in the September 4 findings. A resume-only
  restored-tally explanation is not established by the available evidence.
- Current computed pending is bounded by an 8,192-slot-number retention span.
  A literally fixed oldest pending slot across a 38k-slot advancing leg cannot
  describe current retention/emission behavior. Raw timestamped samples and
  revision provenance are needed to resolve the session-10 wording.
- `vote_scan_ms` times parsing after successful execution selection, not oracle
  restoration or tally scans. Input transaction counts do not prove success.
- Missing later birth trace lines may reflect ring eviction or speculative
  discard. The ring is bounded, not a cohort retained until durability.
- A committed delta-only birth followed by a committed deletion can leave no
  account and no tombstone. That probe signature alone does not prove a write
  failed to reach `stage_commit`.

These qualify earlier narrative conclusions without rewriting dated reports.
The raw historical host artifacts were not re-inspected in this session.

## Validation and Limits

Focused tests ran first, including the failing-before/passing-after cache test,
scratch lifecycle/value checks, poisoned-artifact publication, real vote failure
controls, pure-oracle round trips, and the integrated boundary/restart fixture.

Final command: `make gate`.

- Formatting check: passed.
- Workspace all-target check: passed.
- Workspace all-target Clippy with `-D warnings`: passed.
- Release workspace tests: 488 passed, zero failed/ignored.
- Release workspace build: passed.
- `git diff --check`: passed during implementation and reviewed at handoff.
- Cargo reports an unchanged future-compatibility warning for
  `proc-macro-error2 2.0.1`; dependencies were not changed to suppress it.

Pre-existing formatting and small Clippy defects exposed by the gate were
corrected, including duplicated/misplaced argument-count allowances and the
missing `ConfirmedChain::is_empty` companion. They do not change runtime policy.

Remaining limits are material: no current-mainnet canary/soak, no recovered
444595924-964 extend transaction, no live fresh/resume equivalence proof, and no
pending/seal/flush value-receipt framework. Cache-enabled cold reads now hold
the global hot read lock during refill; throughput and page-fault contention
must be measured on the canary. The strict raw scratch check adds a per-slot
map walk, with shared-account equality avoiding unnecessary copies.

Memory/stall recovery and exact-version repair remain separate open blockers.
Independent fidelity evidence, latch removal, dirty-store disposition, and a
named clean-checkpoint reopen retain their operator decision boundaries. This
session does not authorize reopening or replacing any terminal store.
