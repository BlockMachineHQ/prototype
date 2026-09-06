# Speculative Replay Landing Prerequisites

## Scope and Identity

The operator approved starting the researched landing plan on 2026-09-06.
This report records the first local implementation/validation checkpoint, not
completion of speculative replay or authorization to remove the latch.

- Branch: `v0.1-spec-replay`.
- Base: `87e46b5aa8018320fa8ae0598ed69fe52df5bfa5`.
- Changes: uncommitted working tree; no commit, push, or deployment.
- SHA-256 of `git diff --binary -- bin lib` after validation:
  `8ac578745876a89739f5e7b1ca0fa123ac6d5f6b9dff24d507084403c5a5568a`.
- Local macOS release `target/release/bm` SHA-256:
  `e0b2de5253a3508032f2b3c57affc5752ad4468a41aa02dbdd1e6ee484aeb859`.
- Agave checkout verified against Cargo pins:
  `3e516432e5d4029c16ee88c59a9bda02e997cb5a`.
- `Cargo.toml`, `Cargo.lock`, checkpoint schema/sections, and runtime oracle
  evidence source/threshold are unchanged.

The initial code audit found that shadow execution completion and slot-watermark
publication had been described too broadly as full observer-bank completion.
Current gaps and ordering belong in `STATUS.md`; this report records only this
candidate's changes and validation.

## Shutdown and Flush

`feed::drain_roots` returns a typed result. `finish_clean_feed` cannot authorize
a checkpoint after root violation, timeout, incomplete application, or flush
failure. It also durably refuses extraction reuse on failure, including when a
prior clean checkpoint exists and no new durable write succeeded.

A successful drain requires equal replay/applied/durable frontiers and no
unsealed writes. Main retains the verified gossip listener through feed join,
using an independent stop-channel lifetime rather than racing global exit
against the start of a drain flag. The listener preserves its polling interval
while draining. Fallible repair setup precedes feed spawn.

Failure injection exposed another hang: a queued fatal-evidence barrier retains
its acknowledgement sender after the flush worker's queue receiver drops, while
the caller still owns a flush sender. An independent worker-lifetime channel
now wakes that barrier on worker return or unwind. Recorded store errors remain
the preferred error; a panic without one reports the worker stopped. The
shutdown-only worker probe also detects this panic promptly instead of waiting
the 840-second root timeout. The ordinary per-entry atomic error check remains.

Regressions cover root violation, zero-budget root timeout, unsealed state,
flush failure before/during drain, two sealed slots with a worker panic before
the second becomes durable, listener owner unwind, and healthy flush ordering.
The positive finish path persists/reopens a real checkpoint with account bytes,
applied-root section, and oracle state checked. Failure paths check no new
checkpoint, fatal classification, persistence refusal, and reopen refusal.

These changes do not replace the catch-up root-evidence shortcut, fix numeric
root-event ancestry, or bound a worker that is alive but stuck in I/O/locks.

## Tower Inputs

The ported threshold function now compares simulated lockouts against the
original pre-vote stack, as pinned `core/src/consensus.rs:1378-1405` does.
Previously it compared against the simulated stack itself, incorrectly taking
the optimistic bypass. Deep insufficient/zero/absent/boundary stake controls,
legitimate unchanged-lockout bypass, and shallow strict-threshold controls were
added. Shallow failures remain non-vetoing at the caller.

Integration review caught a masked caller defect: HSF direct latest-vote stake
is not the bank-local ancestor voted stake the threshold needs. The healthy
caller regression failed at candidate 9 despite 2/2 support. The completed
path projects the pinned vote-threshold portion of `collect_vote_lockouts`
from the candidate's live cached vote accounts, including expiration, the last
retained landed vote, roots, and observed zero entries. Ancestor expansion uses
the retained HSF graph, and statistics remain keyed by exact frozen `(slot,
bank hash)`. Different duplicate-version parent ancestries fail loudly rather
than selecting an arbitrary slot-keyed ancestry.

Thresholds use the live cached effective total; switch proofs retain the
candidate epoch's frozen stakes/total. Tests deliberately distinguish those
denominators. Missing bank statistics or zero live stake refuses selection;
there is no fabricated default or threshold bypass. Switch-proof lockout-
interval approximation remains separate and unchanged.

Speculation previously skipped live-cache updates altogether. The existing
serial same-epoch execution window now applies ordered successful transaction
account lists and direct writes through the same owner-directed updater as
canonical replay. A sparse undo journal restores the parent cache on success,
execution error, and caught panic. Small vote/delegated-voter maps are copied;
only touched stake entries and exception membership are journaled. The full
stake-account catalog is not copied or scanned per slot.

Capture occurs before speculative teardown and only aggregate statistics are
retained. This is not retention of executable account deltas or full observer
bank state. Opening a speculative cache window costs O(V + D + T) auxiliary
state for vote entries, delegated voters, and touched keys; live-sized overhead
was not measured. Bank capture enumerates the vote catalog and bounded vote
stacks, then expands relevant ancestry.

Startup now requires the live-cache capture input. A genuine pre-capture store
previously passed initialization but would hit the new requirement after its
first slot executed. The production-init regression reproduced that acceptance
before the fix and now verifies refusal before execution/store mutation. No
legacy-state repair or fallback was added.

## Confirmation

The tracker remembers exact frozen slots, so freeze-before-crossing is symmetric
with crossing-before-freeze, including siblings above the committed frontier.
Visibility remains slot-keyed, without an attested/served hash recheck. A commit
proves only its exact slot froze; it no longer publishes lower skipped slots.
Retained first crossings suppress tally reconstruction and repeated publication.

The existing vote-retention span prunes stale incomplete tallies and frozen
history. Pending hashes and live-window latches are not silently evicted to
meet a history count. This is not a hard memory bound under indefinite stalls,
and the tracker still lacks applied-root/eviction knowledge. Fresh crossing
synchronization into root adjudication and retired-chain reinsertion remain
separate feed-level gaps.

## Strict Comparator

An additive `bm-parity-trace strict` mode compares initial and subsequent
processed/confirmed `(slot, bank hash)` identities in source order. It returns
JSON plus exit status `pass=0`, `fail=1`, or `incomplete=2`.

The strict NDJSON v1 contract is owned by `lib/parity/src/trace.rs`: explicit
begin/end framing, full revisions, run and shared window identities, actual
commitment-bank transitions, source sequence continuity, canonical bank hashes,
and nonempty evidence. It preserves same-slot hash changes and returns to an
earlier bank. Timing and cross-commitment interleaving may differ; identities
and per-commitment sequence may not. Malformed/truncated/mixed-run evidence
cannot pass. A declared complete differing sequence fails.

The existing `diff` command remains compatible diagnostic tooling, explicitly
marked slot-only/incomplete. Replay completion, optimistic notifications, poll
samples, and frozen-bank inventory are not substituted for selected-bank
transitions. Production bm/reference capture is not wired; a strict pass only
proves equality of supplied producer-declared captures, not provenance
authenticity or completeness of instrumentation.

## Validation and Failures

Tests were added before fixes where feasible:

- Root violation and timeout initially returned `CleanCheckpointQueued`.
- The listener exited under adverse global-exit-before-drain ordering.
- Fatal barriers and the shutdown durability wait initially stranded on failed
  or panicked writers; bounded regressions exposed this without hanging the suite.
- Deep and shallow threshold tests failed against the self-comparison port.
- The caller's healthy chain failed at candidate 9 until bank-local input was wired.
- Eight confirmation regressions failed before exact-freeze/idempotence fixes.
- Strict-mode negative controls failed before implementation; a duplicate
  initial-state key initially produced a false pass and now refuses input.
- Missing live capture was accepted by production initialization before refusal.

The first integrated `make gate` failed: workspace-feature variants ran the old
19-test parity library and six-test trace suite, while package-scoped variants
ran the expected 22 and 14 tests. The old threshold behavior caused the new
insufficient-stake caller control to fail. The source files still contained the
new implementation; no expectation was weakened. Why stale artifacts acquired
apparently fresh timestamps was not established.

Scoped local build cleanup used `cargo clean -p bm-parity` and then the explicit
release cleanup `cargo clean -p bm-parity --release`. The subsequent workspace
gate rebuilt parity/replay and exercised the expected new tests. These commands
affected generated local build artifacts only, not hosts, dependencies, or data.

Final `make gate` passed on 2026-09-06 before the 07:44:55Z identity capture:

| Gate | Result |
|---|---|
| Formatting | Passed |
| Locked workspace all-target check | Passed |
| Locked workspace Clippy, warnings denied | Passed |
| Release workspace tests | 522 passed, zero failed or ignored |
| Locked release workspace build | Passed |
| Diff whitespace check | Passed |

The suite includes 252 replay tests, 32 bm tests (including production startup
refusal and integrated boundary/restart), 22 parity unit tests, and 14 trace
tests. The existing `proc-macro-error2 2.0.1` future-compatibility warning remains.
Independent reviews prompted the bank-local input, panicked-writer probe, and
startup-refusal follow-ups; they do not constitute live parity acceptance.

## Host and Next Checkpoint

A1 remained on `30c8027` throughout, not this local candidate. The
[read-only follow-up](2026-09-06-a1-canary-30c8027-followup.md) records the final
07:46Z sample: `52,660 = 52,604 matched + 44 age-outs + 12 pending`, zero
reconciled mismatch, continuing direct ingress, and incomplete coverage. No
deployment, stop, checkpoint reuse, or historical evidence request occurred.

The landing session did not proceed to retained multi-generation execution,
commitment-pinned serving, actual transition capture, S6, S7, or S8. Urgent
STRAND/oracle attribution remains open; the historical ALT-extension transaction
was not recovered. Ordinary local completion work may continue under the plan,
but this report authorizes no latch removal, terminal-store operation, or
external historical/reference source. The named scope/reuse decisions and
acceptance gates remain in `STATUS.md` and the host policy.
