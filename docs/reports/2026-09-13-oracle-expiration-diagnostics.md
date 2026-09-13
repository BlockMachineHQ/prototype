# Bounded actual Oracle-expiration diagnostics — 2026-09-13

## Evidence and identity

This follows `acea77b728be38ceb76a26d09f37fb8d54f75254` on
`night/oracle-late-evidence`, worktree
`/Users/aniket/Projects/BlockMachine/prototype-night-oracle`. Initial worktree
was clean. Before changes, `git diff 32329a HEAD` was empty for
`lib/replay/src/oracle.rs`, `lib/replay/src/observer_root.rs` and
`lib/shred/src/vote_tally.rs`. The live revision resolves locally to `32329a2`.
Agave remains pinned to `63bca54a15bd12de505a11aa6f0f5258356db537`.

Operator-supplied A1 evidence, not a host inspection by this task:

| Sample time | Age-outs | Oracle floor | Other evidence supplied |
| --- | ---: | ---: | --- |
| 05:59:40 | 79 | 446620691 | Zero age-outs in first2000 post-fix cohort |
| 06:20:59 | 86 | 446624757 | computed69946, matched69848, pending12, oldest446625674, mismatch0 |

The 21m19s difference establishes **7 additional post-fix age-outs**.
Latest accounting is69946=69848+86+12, and the oldest pending slot remains above
the current floor. The earlier initial-cohort zero does not establish ongoing
coverage. Neither sample identifies the expired slots' candidate tallies or a
cause. No retrospective attribution is made to the prior lower-bound defect,
native execution, parsing or a legitimate lack of exact-hash attestations.

## Diagnostic implementation

`Oracle::advance_retention` emits `tracing::warn!` only for computed entries
actually being removed at `slot < new_floor`. It reads the tally before the
existing removal. New floor calculation, 8192-slot window, computed and
cluster-only accounting, pruning, reconciliation and checkpoint layout stay the
same. The root writer's post-durable ordering and poison behavior are untouched.

The event `oracle_computed_expired` contains:

- `slot`, `computed_hash`: the retained computed identity being expired;
- `executed_slot`: the computed observation causing this retention advance;
- `old_floor`, `new_floor`: the eligibility boundary transition;
- `highest_candidate_hash`, `highest_candidate_stake`;
- `highest_candidate_distinct_voters`: accounts admitted for that candidate;
- `distinct_voters`: unique admitted accounts across the slot, **not** a sum of
  per-hash voter counts; zero-stake accounts are included in both counts;
- `hash_count`: number of admitted candidate hashes;
- `total_stake`, `duplicate_threshold_stake`: voted-slot epoch catalog denominator
  and the existing strict >52% cutoff. Both are optional; absent context is
  reported as `None`, not invented as a zero denominator;
- `computed_unreconciled_total`: the same cumulative `OracleStats` value used by
  existing `bm_bankhash_computed_unreconciled_total` metrics. Each detail in a
  multi-expiry batch carries the batch's final cumulative value; do not sum it.

`SlotConfirm::diagnostic_summary` reads the existing `HashTally.stake`,
`HashTally.voted.len()`, `hashes_per_voter.len()` and `tallies.len()`.
Highest stake ties select the smallest hash deterministically. No voter pubkeys,
voter sets or full candidate arrays are emitted. The new summary type is not
serialized and no fields were added to `SlotConfirm` or Oracle checkpoint state.
Pinned native tally/cap source and BM's existing fields were inspected; no
admission or threshold rewrite is involved.

### Output and work bounds

The existing computed-expiry count pass selects at most the **eight oldest**
expired slots in a fixed stack array. Only those eight candidates' tally maps
are inspected for summaries; voter sets are not traversed or copied. This adds
bounded sample selection to the already-existing scan, with no history scan,
retained allocation, queue or new metric-cardinality surface.

Up to eight detail events are emitted per `advance_retention` call. If more
expire, one `oracle_computed_expiry_suppressed` event carries `expired_count`,
`emitted_count`, `suppressed_count`, old/new floor, executed slot and cumulative
unreconciled total. Thus a large single advance emits at most **nine events**.
The cap is per computed observation/retention advance, not a global rate limit
or a cap across all intermediate banks of a multi-bank root application.
No expiration means no event, even when the floor advances.

## What it distinguishes

- `hash_count=0`, candidate `None`, stake0: no admitted retained candidate
  evidence for this computed slot at expiration. This does not prove no vote
  existed in network traffic, blocks, a discarded branch or a later instruction.
- Nonzero candidate stake below/equal cutoff: partial exact-hash coverage, with
  distance to threshold and distinct-account participation measurable.
- Multiple candidates and a highest hash different from `computed_hash`: retained
  split/different-hash evidence, without alleging a >52% mismatch. The event
  reports only the highest candidate, not every candidate's weight.
- Nonzero voters with zero stake versus zero voters: admitted zero-weight
  evidence can be distinguished from an empty tally.
- Missing epoch denominator versus a known denominator; plus small ordinary
  expiry versus a sparse/root-jump expiry with explicitly suppressed detail.

It does not identify which voters were absent, when votes arrived, which input
transactions were rejected, or which source banks contained excluded evidence.
Those require a targeted follow-up against an actually logged candidate.

## Parser and source inspection

Inspected pinned Agave `vote/src/vote_parser.rs` and
`vote/src/vote_transaction.rs`, BM `oracle::vote_bank_hash`,
`driver::execute_entry_at`/`commit_group`/retained-state capture,
`feed::collect_successful_votes`, and `ObserverRootWriter::apply_authorized_root`.

1. **Persistent Oracle capture is not simple-vote-only.** In the driver,
   `ProcessedTransaction::Executed` + `was_successful()` gates
   `oracle::vote_bank_hash(tx)` without an `is_simple_vote_transaction()` test.
   `EntryExec.oracle_votes` is appended into branch state and exposed through
   `FrozenBank::oracle_votes`, which the persistent root writer consumes.
2. **There is a separate simple-vote filter.** `feed::collect_successful_votes`
   filters successful transactions by `is_simple_vote_transaction()` before
   populating its separate outcome vote list. The driver's vote-funnel metrics
   also count simple-vote candidates. These are not an exhaustive denominator
   for the persistent Oracle's unfiltered parser attempts.
3. **Native parser checks only the first instruction.**
   `parse_sanitized_vote_transaction` does not require exactly one instruction,
   but requires the first to be a supported vote-program instruction. A vote
   behind a preceding non-vote instruction or an inner/CPI vote is not harvested
   by this parser. It uses sanitized resolved account keys, not the test-only raw
   parser's legacy-message restriction.
4. Supported payloads are Vote, UpdateVoteState, CompactUpdateVoteState and
   TowerSync, including their Switch forms. Accounting instructions return no
   vote. Switch-proof hash is not used as the attested bank hash.
5. **One tuple per parsed transaction:** `last_voted_slot_hash()` returns only
   the last voted slot and the payload's hash. Earlier tower lockouts do not
   carry separate exact bank hashes and are not expanded into invented exact
   attestations. A valid tower covering S therefore does not necessarily provide
   an Oracle hash vote for S; insufficient exact last-slot stake is possible.
6. Root-writer intake uses only successfully executed captures on the exact
   selected source path, within `oracle.floor() <= voted_slot <= new_root.slot`.
   Sibling/gossip/current-workspace evidence is not accepted. Repeated-root calls
   return before persistent intake. Computed root observations, including any
   expiry, happen **before** source votes in that application. These unchanged
   boundaries may matter in a candidate investigation; an expiry record is the
   tally at that boundary, not a claim that no later capture exists.

These facts explain why replay/cluster confirmation and exact-hash >52% Oracle
coverage need not coincide. They do **not** establish the cause of the seven
reported age-outs. The diagnostic deliberately does not change any of these
intake semantics.

## Validation

Focused release tests passed:

```sh
cargo test -p bm-shred --release --locked diagnostic_summary
cargo test -p bm-replay --release --locked expiration_diagnostics -- --nocapture
make gate
```

Ran in the Oracle worktree with
`CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-integration/target`.
No Cargo source overrides or pin changes. Full gate passed formatting,
all-target workspace check, Clippy `-D warnings`, release workspace tests and
release build: **857 top-level tests passed,4 ignored** (replay459/3, shred101/0,
binary60/1). Existing `proc-macro-error2` future-incompatibility notice persists;
no gate failures occurred.

Tests assert real trace output and strict floor boundaries for a low-stake
different-hash candidate, no evidence, reconciled exclusion, still-retained
computed slots and silent no-expiry advances. A21-slot expiry selects slots4–11,
emits8 details and one13-suppressed event, while counting all21 expirations.
Tally tests cover repeat voter/hash, two hashes by one voter, capped third hash,
zero-stake participant and deterministic ties. Read-only projections leave
serialized tally/Oracle state unchanged; existing restart, cap, mismatch and
post-durable poison tests pass in the full gate.

Local complete gate output:
`/Users/aniket/.local/share/opencode/tool-output/tool_099747491001NknDlQco95kTOt`.

Tested runtime/test source Git blobs (unchanged after the full gate):

- `lib/replay/src/oracle.rs`: `23345f59dbe4cfda6014abd93b4dc76c7303c9c4`
- `lib/shred/src/vote_tally.rs`: `c61512bb459446cbe2e88b4989dcd45b1f2228c6`

No host access or deployment occurred. No storage/page-fault/io_uring work.
Deployment and live collection remain the primary operator's decision. Past
expired tallies cannot be reconstructed by enabling these future diagnostics.
