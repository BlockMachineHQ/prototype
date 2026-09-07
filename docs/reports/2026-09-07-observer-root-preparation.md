# Observer Root Preparation

## Scope

Base: `8ac2764a49527eb54076184dd96b2acd271ca85b`. This landing prepares the
remaining account-persistence and duplicate-lifecycle machinery without activating
the S7 authority switch. Agave dependency pins and the runtime oracle source,
duplicate threshold and fatal-mismatch discipline are unchanged.

Production main/feed still run the canonical latch. No production caller acquires
`ObserverRootWriter`. A1 remains on the earlier measured cadence candidate while
this work is validated locally and on P1.

## Root Writer

`ObserverRootWriter::enable` acquires exclusive authority over the existing
overlay/flush worker only from an idle, fully rooted workspace. It refuses mixed
canonical pending writes, staging or checkpoint submission. No second writer,
store repair or new external serving API is introduced.

`apply_root` validates exact source/root identity, complete parent/block/hash
ancestry, immutable account-view seals, actual live vote-account root weights,
and current confirmation evidence before submitting frozen net writes/deletes in
ancestor order. It adopts the exact selected root's raw stake cache and running
state, publishes rooted epoch artifacts and reanchors future execution. It never
reexecutes the winner canonically or substitutes an empty canonical flush buffer.
`finish` uses the existing FIFO checkpoint barrier and metadata publication.

Authenticated >2/3 root/confirmation contradictions and concrete oracle mismatches
poison the writer before account writes, prevent retry/checkpoint publication and
force fresh snapshot on reopen. Missing or malformed proposals remain distinct.
An unresolved above-root crossing does not block a valid lower root or mask a
known below-root contradiction. Duplicate-only 52% evidence invalidates competing
versions of a slot, not the eventual rooting of an unrelated fork.

Identity-qualified successful-vote evidence is separate from the shipped slot-only
oracle. Each frozen bank is keyed by slot, bank hash and protocol block ID;
canonical reobservation does not count it twice. Root projections use only the
selected lineage, preserve missing attestations as such, reject inconsistent
epoch contexts, and never call a legitimate losing sibling a replay mismatch.

## Duplicate Lifecycle

Direct exact-hash 52% evidence is retained separately from >2/3 confirmation.
Pinned bank-local voted-stake support also supplies local duplicate confirmation
before selection, with the pinned precedence over conflicting later gossip.
Actual loser account/status/progress removal retains HSF rollback history and
records `DuplicateRejected`, not resource eviction or an SVM failure.

Multi-height resolution revalidates keys after ancestor removal. A processed
cache slot is re-resolved through current banks, including root fallback and
same-slot replacement without another Tower vote. Purging an ambiguous version
restores previously withheld landed-vote weights without reexecution.

Absent replacements create generation-qualified repair intents. These dispatch
ordinary signed Highest/WindowIndex messages even after old metadata was taken.
Bank hashes are never placed in the wire protocol or substituted for Merkle IDs.
Old invalid replies and stale/cancelled/root-moved intents are rejected. A new
candidate clears the intent only after complete chained payload validation and
real SVM replay matching the expected bank hash.

Backward repair can reuse a verified prefix from a retained rejected sibling,
not just the primary, without readmitting that sibling or overwriting the new
candidate's tail. Prefix checks include parent, LAST, layout, roots, generation
and capacity. Unresolvable frozen-count, byte or necessary-depth saturation
terminates with typed evidence rather than spinning indefinitely or guessing.

## Validation And Review

The final local `make gate` passed formatting, locked workspace all-target check,
Clippy with `-D warnings`, **730 top-level release tests** and the workspace release
build. This includes 370 replay tests and 110 shred tests; two intentional loader
subprocess runs are excluded. The log is preserved at:

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/gate-observer-root-final-20260907.log
```

Focused failing-before/passing-after review regressions cover confirmed/root
poisoning, unrelated duplicate-only orphaning, parent-view substitution before
execution, future missing confirmation masking, oracle capture corruption,
multi-height dump, processed-pointer replacement, absent-winner adoption,
bank-local ancestor confirmation, withheld HSF weight, depth-only saturation,
and backward reuse of a rejected sibling's shared prefix.

The isolated writer's 13 tests include winning-sibling writes/tombstones, exact
epoch/reward continuation after checkpoint/reopen, capability exclusion, repeated
and sparse roots, old-reader preservation and storage/publication/checkpoint
failure. The injected oracle-mismatch fixture corrupts internal capture only;
it does not claim SVM accepted an invalid-hash vote.

The three-version UDP/SVM repair fixture exercises 3 Highest requests, 63
WindowIndex requests and one recovered C shred in each data-first/coding-first
permutation. Completion alone leaves the intent pending; matching replay clears
it, while the old A/B versions remain rejected. Wrong SVM hashes and a Merkle root
misdeclared as a bank hash are negative controls.

`git diff --check` passed. The existing dependency future-compatibility advisory
for proc-macro-error2 is unchanged. These are local tests, not a claim that every
root-stall/duplicate/network interleaving is proven.

## Remaining Cutover

S7 must explicitly acquire the writer, drive retained-only scheduling instead of
canonical reexecution, supply the selected source/complete ancestry/evidence,
publish actual rooted account/bank transitions, drain the served confirmed chain,
and finish through the new capability. Only then can it remove legacy latch/raw
descendant authority and associated obsolete interfaces. No hidden production
activation or mixed-writer transition is part of this landing.

Independent S6 capture/common-window provenance remains incomplete. The reference
journal does not establish a joint visibility boundary for separate RPC
cache/fork reads or batched write guards; it must not be relabeled a strict trace.
Runtime oracle coverage, historical payer/rent attribution and sustained resource
acceptance remain open. The saturation regressions establish bounded fail-closed
behavior, not guaranteed recovery through an indefinite stall. No S6/S7/S8 pass.
