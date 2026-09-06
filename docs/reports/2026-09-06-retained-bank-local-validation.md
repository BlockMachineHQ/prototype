# Retained-Bank Local Validation

## Identity and Scope

- Base: `e65e56c32873051ebd8fe6a78c5e6c42da5957f2`, branch `v0.1-spec-replay`.
- Validated pre-commit `git diff --binary -- bin lib` SHA-256:
  `1886893bacd75eefe2b171d030cc6e8aeedc61b11a70a30acddb84e02efd3e62`.
- Pinned Agave checkout verified at
  `3e516432e5d4029c16ee88c59a9bda02e997cb5a`; dependency pins are unchanged.
- Local macOS validation finished before the 18:39:36Z identity sample.
- The operator approved commit/push of the ready candidate, P1 canary, then
  supported clean stop and a fresh isolated A1 sustained soak. No latch removal,
  terminal-store reuse/repair/deletion, or signal escalation was authorized.

This is a local retained-execution checkpoint, not full observer-bank parity,
STRAND attribution, or a runtime acceptance report. Host results are separate.

## Implemented Contracts

`OverlayStore::pin_current` captures a quiescent canonical account view without
scanning the account store. Canonical staging saves the first preimage of every
subsequently changed key, including explicit absence. Reads hold the hot guard
through saved-value lookup and canonical fallback, with W2 enabled or disabled.
All fallible capture and budget work precedes canonical mutation. Same-generation
pins share anchors; reader/lease ownership is sender-free and weak registrations
are lazily reaped. Old views remain immutable after canonical writes and flushes.

The shared 8-GiB conservative retention budget charges account payload capacity,
absence/map metadata, frozen branch state, and sparse stake-cache images. It is
not an RSS ceiling or a bound on the separate canonical unsealed layer. Private
scratch writes reserve capacity through a fallible path, without mutex poisoning.

`FrozenAccountView` owns the actual moved frozen delta and its exact parent view;
deletes terminate lookup and inherited values preserve modification slots.
`RetainedExecution` additionally captures branch scalars, sysvars, hash state,
recent-blockhash queues, and sparse cumulative stake-cache overrides. Capture
occurs before rollback. Raw cache installation preserves owner-transition history,
explicit removals, zero versus absence, and indirectly changed voter totals.

The scoped driver installs a frozen parent into a private same-epoch processor
and program cache. Successful program-management outputs merge in commit order;
descendants cold-load through their retained account ancestry. The original
canonical processor and slot-local workspace are restored on every completed
success, validation error, capacity refusal, or supervised panic. Nonce checks,
direct-write LT initial reads, and LastRestartSlot use the exact active view.
Clock timestamp inputs come from the installed live vote cache. Fee deposits
are staged before incinerator handling, preserving overlapping-destination order.

Execution is intentionally current-canonical-anchor only. An old account view can
remain readable and charged, but its execution state is retired/refused after
canonical advancement. Older epochs, active reward windows, and a deployment
requiring an unknown next-epoch environment are refused. No historical cache
rebase or branch-local epoch machinery was introduced.

`peek_slot_version` returns owned entries plus validated version tag, parent slot,
parent block ID, and terminal block ID. It snapshots under the window lock,
including spilled reads, then validates/decodes owned bytes. Parent ID comes from
index-zero chaining; block ID comes from terminal data, not a bank or PoH hash.
Validation includes exact coverage/flags, consistent parents and FEC identities,
full chained-root linkage, and pinned fixed-FEC/terminal-index alignment.
Canonical take/prune and broader intake/recovery/repair behavior are unchanged.

The feed discovers primary and sibling versions independently of a primary's
numeric parent. Exact parent lookup uses `(parent slot, parent block ID)`, then
passes the parent's computed bank hash to HSF. Snapshot block IDs are never
invented. Canonical metadata is captured before take and compared to consumed
bytes; the canonical parent hash is captured before freeze can prune it.

Persistent discovery/selection cursors and cached metadata bound each Wait visit
to four full peeks, sixteen discovery steps, thirty-two selection records, and
one execution attempt. These are work-count bounds, not time deadlines. The
registry cap is 8,192 banks including its anchor, plus a separately bounded
8,192-entry retirement ledger; depth is 512 actual parent links. Capacity pressure
evicts one reclaimable nonprotected frozen leaf or defers optional work after
restoration. Externally held views stay charged. Evicted parents can be retried
on exact descendant demand without immediate rediscovery churn.

Canonical latch selection, canonical re-execution/promotion, runtime oracle
source/threshold, root policy, and checkpoint format remain unchanged. General
execution correctness fixes above affect both canonical and speculative paths.

## Review and Regression Evidence

Independent review identified and the candidate corrected:

- Signed, parseable but non-fixed-FEC payloads that strict peek initially accepted.
- Capacity exhaustion incorrectly terminating optional speculation.
- Over-cap rediscovery repeatedly executing the same bank.
- Primary-parent filtering hiding a different-parent spool sibling.
- A valid 513-slot child losing its parent hash during freeze-time pruning.
- Unbounded full-block inspection before a runnable candidate.
- Cooperative program-loading panics stranding another handler before scope join.

The loader regression reproduced a ten-second join timeout before the fix.
Handlers now retain a waiter handle, terminally invalidate an unpoisoned orphaned
cache on panic, notify without acquiring an already-poisoned cache lock, and
cancel queued work. A panic takes precedence after join over an earlier capacity
result. Two bounded subprocess scenarios cover write-lock poisoning and a healthy
cache with an orphaned loading task. Ordinary capacity refusal does not invalidate
the cache or wake its waiter. No vendored dependency source was patched.

Actual execution tests cover two-generation sysvar/hash equality against
straight-line controls; self-closing funding and descendant spends across
same-slot siblings; durable nonce success/failure advancement; branch-local votes
and SlotHashes; program upgrades, delayed visibility, close and cache isolation;
old views after canonical flush; complete workspace restoration; and real-vote
retained execution followed by canonical reobservation with unchanged HSF weights
and `3 computed = 2 matched + 1 pending` oracle accounting.

Fairness tests include a 500,000-slot metadata map, cached missing-parent refusals,
fixed over-cap candidates, protected/external memory owners, exact-parent retry,
and a runnable sibling whose primary has an unavailable parent. Window tests use
genuine generated parent-child-grandchild chains, recovered data including LAST,
RAM/spilled head sharing, and correctly signed malformed-layout negatives.

## Validation

Focused overlay, stakes, window, retained execution, loader, and scheduler tests
ran during implementation. Final command: `make gate`.

| Check | Result |
|---|---|
| Formatting | Passed |
| Locked workspace all-target check | Passed |
| Locked workspace Clippy, warnings denied | Passed |
| Release workspace tests | 570 passed, zero failed or ignored |
| Locked release workspace build | Passed |
| Diff whitespace check | Passed |

The 570 top-level tests include 293 replay and 83 shred tests. The cooperative
loader test additionally reruns itself in two bounded subprocesses; those are
not counted again. Their intentional panic messages are negative-control evidence,
not gate failures. The existing `proc-macro-error2 2.0.1` warning remains.

## Remaining Limits

No live performance claim is made for cold private program caches, preimage
materialization under the hot write lock, or retained-state pressure. Canonical
promotion still fails closed if externally retained views exhaust required
preimage capacity; optional speculation now yields safely instead.

Status-cache ancestry, full duplicate/repair identity, historical-anchor
executability, branch-local epochs, commitment-pinned serving, lossless production
transition capture, root-evidence shortcut removal, and root-stall acceptance
remain open. Shared storage failure, invariant violation, or inability to restore
state remains terminal; this adds no recovery mode. The P1 canary and A1 soak
must validate the named executable and cannot be counted as S6/S7/S8 completion.
