# Pre-Latch Integration

## Scope And Identity

The operator authorized an unattended all-night implementation, including the
previously deferred epoch/reward and bootstrap/status work, parallel P1/D1/A1/
sahil use, commit/push, and necessary cleanup after evidence preservation.
The local integration is based on `v0.1-spec-replay @ 4dddb57`, whose runtime
parent is `cb2a9e5`. The landing commit owns exact source identity. Agave remains
pinned to `3e516432e5d4029c16ee88c59a9bda02e997cb5a`; Cargo.lock adds only four
existing workspace dependency edges to bm-snapshot, not dependency identities.

This report records local validation, not a mainnet or reference acceptance pass.
Host preparation and the reference run have separate reports. The legacy latch
remains enabled. Speculative execution has no production store-promotion path.

## Integrated Behavior

- Bootstrap consumes the actual snapshot protocol block ID and selected full or
  incremental `snapshots/status_cache`, validates roots against SlotHistory and
  persists an identity-bound pristine sidecar before the ready stamp. Incremental
  status replaces full status. Missing legacy input refuses initialization.
- Status checks/insertion run through production execution with exact protocol
  ancestry. Processed failures are inserted; unprocessed errors are not. Replayed
  exact banks use reversible tentative status state and verify prior hashes and
  logical results without erasing descendants. Checkpoints require status,
  executed-root identity and exact blockhash-age sections. No migration or empty
  fallback is provided.
- Historical raw cache pins retain owner history, removal and delegated totals
  across canonical writes. Frozen parents carry exact accounts, epoch contexts,
  reward progress and current/upcoming program environments. Epoch computations
  are RAM-local; artifact publication uses the adjudicated root. Bootstrap can
  execute its first retained child without a fabricated shred completion.
- Feed retains actual frozen ancestry and immutable serving snapshots. It gives
  retained work bounded turns during catch-up, Wait and shutdown drain. Account,
  status, selection, confirmation and gossip evidence consume explicit budgets.
  Canonical progress is not authority to discard all historical execution.
- Root evidence comes from the selected frozen bank's unsimulated live vote
  accounts, with all live stake in the denominator. Gossip root fields no longer
  authorize durability. Fresh evidence is checked before actual-ancestor sealing;
  confirmed-distance sealing and fabricated numeric parent events are removed.
  Shutdown keeps inputs alive while retained descendants supply root evidence.
- HSF consumes captured landed-state votes. Switch decisions use pinned lockout
  intervals, bank-local statistics and candidate-epoch stake context. Vendored
  source identities and explicit adaptations are checked against the Cargo pin.
- Shred admission and recovery are generation/version qualified. Disconnected
  authenticated repair tails remain bounded discovery fragments until chained
  identity is proven. Historical SIMD-0337 recovery filtering is explicit.
- RPC/stream requests pin one immutable commitment bank. Actual served-pointer
  changes drive processed events and optional source-sequenced bm capture. The
  transitional gate is not exposed as cluster confirmation. Account subscriptions
  remain at root cadence.

## Reproduced Review Fixes

The first integrated attempts were not runnable: status state rejected exact
canonical reobservation after speculation, root capture had test-only callers,
and earlier listener tests still expected gossip to produce roots. These were
resolved in the production callers before the final gate.

Review then found and fixed a first-slot retention charge using delegation count
instead of voter count, permanently retained bootstrap status charges, rejection
of a HighestWindowIndex tail when a middle FEC set was missing, and same-entry
duplicate messages reaching execution twice. Regressions reproduce those shapes,
including one voter with 4,096 delegations, 300 roots with 1,000 transactions per
root, turbine-off three-set repair, and one/four-handler duplicate batches.

The real-vote root/drain fixture advances bank 72 to root 40, then executes retained
descendants through bank 104 to root the fixed canonical frontier 72. Canonical
vote state remains restored at root 40. This establishes the actual bank-state
root input path rather than a test injecting a root into the tracker.

## Validation

Final local command: `make gate`, 2026-09-07 around 04:28Z.

- Formatting: passed.
- Locked workspace all-target check: passed.
- Locked workspace all-target Clippy with `-D warnings`: passed.
- Release workspace tests: 688 top-level tests passed, zero failures/ignored.
  Two intentional loader subprocess runs are excluded from the total.
- Release workspace build and `git diff --check`: passed.

The full output is retained by the local tool runner as
`tool_07a20f16f001cWVuZr36etFvfO`. Key suites include 337 replay tests, 101 shred
tests and 43 binary tests. Expected negative-control loader panics are not gate
failures. The existing proc-macro-error2 future-compatibility warning is unchanged.
Two independent source reviews were performed; identified concrete defects were
fixed, and the final review reported no new fresh-canary blocker. This is not an
exhaustive proof of correctness or performance.

## Remaining Gates

Fresh Linux/mainnet bootstrap, runtime oracle coverage, actual cache/freeze cost,
the 64-GB stall envelope and a live clean-resume pair remain to be validated on
this candidate. Historical STRAND attribution remains open; the new regression
coverage is not attribution of the preserved mainnet incidents.

Sahil's current reference artifact is explicitly a resolver source journal, not
a complete strict trace. Separate cache/fork lock reads and outer write-guard
visibility are not a proven joint bank-transition source. Shared snapshot/input
provenance and logical begin/end barriers are also unestablished. No conversion
of journal labels, polling, timestamp clipping or common-prefix matching may
stand in for that gate. Latch removal and the post-cutover 48-hour S8 acceptance
remain separate decisions/events.
