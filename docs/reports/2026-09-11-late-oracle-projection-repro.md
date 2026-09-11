# Late executed-vote projection — 2026-09-11

## Finding

The live persistent writer Oracle observes computed hashes from newly applied
root paths (plus the initial trusted root), not every speculative sibling freeze.
Its computed-unreconciled age-outs therefore represent lost applied-root
exact-hash coverage. They cannot be relabeled as discarded sibling hashes.
Tower-authorized applied roots need not already have cluster-supermajority
attestation; the finding is coverage loss, not demonstrated execution divergence.

The writer projects selected-source executed votes only when their voted slot lies
between the previous and new applied roots. Once the previous root passes a still
pending computed slot, later valid votes for it cannot reach the persistent Oracle,
even though that computed entry remains inside the 8,192-slot retention window.

## Deterministic reproduction

Two tests in `lib/replay/src/observer_root.rs` are explicitly ignored known-bug
regressions, not passing production validation:

```sh
cargo test -p bm-replay --release --locked late_selected_source \
  -- --ignored --nocapture
```

Sequence: apply slot 2 with a 40%-stake vote; advance the previous-root boundary
to slot 3; execute a later selected-source transaction carrying the remaining
60%-stake vote for slot 2. The positive case uses successful real SVM vote execution.

| Case | Production interval filter | Experimental pending-only widening |
|---|---|---|
| Late correct vote | No reconciliation | Slot 2 reconciles |
| Injected wrong-hash captured vote | Accepted root operation, contradiction unseen | Typed mismatch, dirty terminal store |

The wrong-hash case injects capture corruption: a real wrong-hash SVM vote would
be rejected. Experimental mismatch detection follows existing persistent-Oracle
ordering after durable adoption; it poisons rather than rolls back storage.

Both tests fail explicitly against current production code. An experimental
predicate additionally admitting older votes only for pending computed slots
made them pass, but that production change was removed.

## Why the widening was withheld

The persistent Oracle maps do not currently establish retained-byte reservation
or a distinct-voter count bound. The 8,192-slot age limit and two-hash allowance
per voter do not bound tally bytes; zero-stake voters can allocate metadata.
Temporary source/evidence charges do not own those persistent allocations after
source retirement.

The temporary proof ledger excludes votes below its base before storing their
epoch provenance. Older-source intake would need explicit compatible context
handling; the Oracle's own missing-context intake and checkpoint refusal rules
must remain intact. Merely widening the range is not a proof of these properties.

No runtime vote filter, threshold, retention limit, checkpoint format, historical
age-out count or recovery behavior was changed. A bounded production fix needs
persistent ownership/count reservations and older-source context requirements.

## Validation and operational meaning

Normal full gate passed (475 replay passed, 6 ignored), including these two
deliberately ignored repros. Explicit execution remains red by design.
The growing live counters remain an open coverage failure even while bank-hash
mismatches are zero and replay catches up. Existing logs locate expiry ranges
but cannot enumerate every aged-out `(slot, hash)` or prove that this mechanism
caused each observed expiry. No retroactive reconciliation is claimed.
