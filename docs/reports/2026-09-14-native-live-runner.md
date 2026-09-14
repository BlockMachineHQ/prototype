# Native steady-state runner — 2026-09-14

## Scope and source

Working-tree continuation of `6e5dfae` on `bm-native-driver-cutover`. The operator
requested native driver wiring and legacy removal, then explicitly deferred
bootstrap. This change supplies the steady-state boundary for an already-restored
native Bank/feed. It does **not** switch `bin/bm` to that boundary or complete old
engine deletion. No commit, host operation or deployment was performed.

Agave remains `54461e5b4249b019b07942d75a339608ce3ce740`. The Cargo checkout's HEAD
was verified; its only reported untracked item was Cargo's `.cargo-ok` marker.
Read production `runtime/src/leader_schedule_utils.rs`,
`ledger/src/shred/filter.rs`, `core/src/cluster_info_vote_listener.rs` and BM's
native execution/capture path. No tracked fork source or dependency pin changed.

## Steady-state ownership

`lib/replay/src/native_live.rs` supplies:

- A bounded exact-version completion-hint map. Hints are re-exported from the
  current window with an explicit payload limit; parent-slot inconsistencies
  fail closed. Missing parents and native capacity retain the hint. Round-robin
  candidate traversal prevents one orphan from permanently blocking siblings.
- Root-derived leader schedules, including vote addresses, from the native
  production helper. The root Bank supplies historical shred limits. Native
  archive feature transitions supply admission transition slots and delayed
  DATA_COMPLETE activation. Root-only epoch contexts reach gossip/tip readers.
- Explicit replacement requests re-authorized by the owned feed at consumption.
  A conflicting arrival alone cannot authorize retirement. Root and retirement
  refreshes complete before subsequent execution or staged account publication.
- Bounded verified-gossip batches into the feed's commitment/switch-proof intake.
  Optional gossip parking pressure drops with accounting. Gossip does not enter
  the executed oracle or independently publish a bridge Bank.

Execution uses native `process_single_slot` and its verified Rayon path. The
existing driver's private per-attempt vote/status sinks and native completion
fence are preserved. No unified scheduler pool is installed by this runner.

`native_gossip.rs` supplies the verification-only producer with an application
CRDS pull closure. Its sanitized/simple-vote signature and voted-epoch signer
verifier is the pre-existing application implementation, now shared by that
production caller. The existing malformed nonascending vote's last-slot future
bound behavior is unchanged. The native producer chunks verified batches and
never blocks on a full output channel. Its stop lifetime is independent of the
process stop flag so root drain can still receive votes.

## Shutdown and persistence

Process stop calls `begin_shutdown` once. Required inputs remain active until
the served-confirmed obligation reaches the applied root. A configured drain
timeout, mandatory input disconnection, supervisor error or unwind refuses a
checkpoint. Busy successful replay does not take the idle sleep.

`NativeWorkerGroup` supervises shred-stage members and supplied tip/listener/repair
handles. Cleanup signals ingress, drops the listener lifetime and attempts all
joins. Its Drop path handles setup failure. `run_joined` also performs cleanup on
runner error/unwind and only constructs `NativeLiveCheckpoint` after successful
worker joins. The lower-level `run` returns an unpersisted Bank/oracle handoff and
explicitly requires the caller to perform worker joins itself.

Final review found that consuming `run` dropped its input receivers before the
group's last pre-stop check. `run_joined` now holds non-consuming receiver clones
through all joins; downstream closure cannot make decode appear prematurely dead.
The regression checks a final producer send at the stop/join boundary and checks
that the receiver really disconnects after joins.

`NativeLiveCheckpoint::persist` puts native Bank/status bytes, existing oracle
bytes and `(slot, bank_hash, block_id)` oracle identity into one backend checkpoint.
Runtime BankId is not persisted. The combined capture limit subtracts oracle and
identity bytes before assigning the remainder to native Bank/status capture.
Actual genesis and scratch directory are supplied by the lifecycle caller.

Inspection found `ShredStage::join` previously logged worker panics without
returning failure. It now attempts all joins and reports failure. Both the new
worker group and existing main shutdown path refuse clean authorization on that
failure.

## Validation

- `cargo test -p bm-replay native_live --release --locked`: 11 passed.
- `cargo test -p bm-shred lifecycle_tests --release --locked`: 1 passed.
- Application gossip tests after verifier extraction: 17 passed.
- Focused all-target strict Clippy passed after correcting unnecessary casts
  and collapsible conditionals.
- Final `make gate` passed formatting, workspace checks, strict Clippy, release
  tests and release build. Replay: 518 passed/2 ignored; shred: 103 passed.
- First full gate was terminated by the tool's 200-second timeout during snapshot
  tests. The full rerun with a 600-second tool bound completed successfully.
  Focused native tests and the full gate passed again after the receiver-lifetime
  review correction.
- Earlier focused compilation caught the application's test-only `Sanitize`
  import/dependency after extraction, and an attempted serialization of the
  non-Serde native oracle handoff. The former is now a dev dependency; persistence
  keeps the existing oracle blob separate from its explicitly encoded identity.

Real-shred tests cover out-of-order parent recovery, exact hint capacity, forged
parent metadata, native Bank capacity deferral and unauthorized replacement
refusal. A fixture bounded by 100 slots repeatedly executes votes and roots,
stops moving confirmation at slot 60, drains the existing served obligation and
persists the joined handoff. Clean-store inspection verifies matching native
Bank/status, oracle bytes and oracle identity in that generation. Other tests
cover shutdown timeout, disconnected input, worker check/join failure, supervisor
unwind cleanup, and verification-only gossip batching. The shred test verifies
early-exit supervision and continued joins after a worker panic.

## Remaining boundary

`bin/bm/src/main.rs::init_replay` still constructs `ReplayDriver`; main still calls
legacy `spawn_feed`, legacy epoch attachment and legacy checkpoint restore. Those
callers prevent deleting `driver`, `feed`, `overlay`, observer/root, SVM-direct
execution helpers and their dependencies. Bootstrap adoption must supply the
actual native Bank/backend, derive the native runner's input group/configuration
and require the native oracle sections on clean resume. This report does not
authorize reopening or migrating a legacy store.

The replaced application verifier and legacy-owned forward-window helper have
been removed from their old locations. The legacy engine itself remains. Live
executable metrics adoption, installed-scheduler notification fencing and
production-scale scheduling/resource acceptance remain open. Fixture success is
not mainnet throughput, bootstrap, restart-through-main, or 32-GB RSS acceptance.
