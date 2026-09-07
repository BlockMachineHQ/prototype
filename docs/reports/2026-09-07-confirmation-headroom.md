# Required Confirmation Headroom

Base: `dd409f66b0429867db60fbc58337df3686015610`.
The [P1 canary report](2026-09-07-observer-root-p1-canary.md) owns its failed
runtime identity, preserved store/quarantine and incomplete capture.

## Diagnosis

Optional future votes could consume all 524,288 intake entries. A subsequent new
vote for a known frozen bank then set the sticky evidence failure. The original
code reproduces this with advancing roots, 524,288 entries, 1,781 tallies and
919,145,472 retained bytes: the failure requires neither byte exhaustion nor an
OOM. Root retirement releases all dynamic tracker charges in the fixture.

P1's saved samples show 487,016 verified gossip votes, about 5.965 GB shared
retention, 33 retained identities and a roughly 30-32-slot root gap before its
fatal. These are consistent with the intake-priority failure, but the old fatal
did not record intake counts or its reservation error. The precise historical
entry-versus-byte branch is not uniquely established and no leak is inferred.

## Change

- Optional intake stops at 393,216 entries, leaving 131,072 of the unchanged
  524,288-entry hard bound for frozen-bank evidence.
- Optional intake/tally and gossip-parking reservations use atomic
  `RetainedBudget::reserve_below` at three quarters of the shared byte limit.
  Required evidence retains access to the unchanged 8-GiB hard limit.
- Accepted votes/tallies are never erased to create headroom. An optional tally
  can become required on freeze and finish its threshold. Binding preexisting
  evidence is all-or-nothing and refunds all provisional charges on failure.
- Genuine required exhaustion remains terminal. Fixed-cardinality diagnostics
  distinguish intake cap, optional headroom, intake bytes and tally bytes, with
  actual allocation errors, map counts, slot bounds and global usage/limits.

No threshold, commitment meaning, snapshot/checkpoint format or dependency pin
changed. This is resource-admission priority, not new root authority or a coverage
waiver. Metrics are registered in `lib/replay/src/metrics.rs`.

## Validation

Regressions cover the hard entry-cap reproduction, preserved partial tallies,
root retirement, optional-to-frozen completion, genuine required exhaustion,
atomic soft reservations under concurrent callers, hard-limit/overflow refusal,
second-allocation refunds, and atomic binding. With exactly 512 bytes remaining,
the optional intake succeeds, tally allocation fails, and the first reservation
is refunded. Successful confirmation/root retirement reopens optional admission
without dropping the independently held pressure lease.

Full local `make gate` passed formatting, locked all-target check, strict Clippy,
735 top-level release tests (375 replay) and the release workspace build. Two
intentional loader subprocess tests are excluded. `git diff --check` passed.
Log:

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/gate-confirmation-headroom-final-20260907.log
```

The selected next diagnostic is fresh on D1. P1's terminal store must not reopen.
No live fix acceptance, sustained resource pass, or S6/S7/S8 pass is recorded here.
