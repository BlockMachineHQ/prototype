# Native installed-scheduler captures — 2026-09-14

## Source and scope

Working-tree continuation of the native live runner on base `6e5dfae`, branch
`bm-native-driver-cutover`. The operator requested continuation; the earlier
bootstrap deferral remains in effect. No commit or host operation was performed.

Agave remains `54461e5b4249b019b07942d75a339608ce3ce740`. Source inspection covered
`unified-scheduler-pool/src/lib.rs` (production constructor, task handler, session
completion and teardown), `runtime/src/bank_forks.rs` teardown, and BM's pinned
`process_single_slot` execution/verification wrapper. No fork changes were needed:
the existing production constructor and handler serve this integration directly.
Cargo adds an explicit workspace/replay dependency on the already-pinned scheduler
pool; existing source revisions and package identities are unchanged.

## Integration

`NativeDriver::new_with_execution` and `NativeFeed::new_with_execution` accept
`NativeExecution::Unified { handlers }`. The driver constructs the production
`DefaultSchedulerPool` with an explicit handler count and its own vote/status
sinks, then transfers the only external pool strong reference to NativeReplay.
The existing `new` constructors retain native Rayon behavior. Verification uses
the supplied Rayon pool in both modes. The driver checks that the returned
native Bank actually used the configured execution path.

The previous capture implementation closed fresh channels after each slot and
joined short-lived consumers. That cannot fence a pool retaining senders while
idle. `native_notifications.rs` now owns two persistent, bounded consumers:

1. Before replay, acknowledge a fresh capture state. Queued or already-consumed
   idle messages latch refusal instead of joining the next slot's capture.
2. Drain concurrently throughout native execution and asynchronous verification.
   Existing bounded vote/hash correlation and status-index ordering are preserved.
   On overflow or malformed evidence, keep consuming without publishing evidence.
3. Only after NativeReplay returns from execution **and** verification joins,
   send an explicit fence. Each consumer drains all remaining queued messages
   before returning its capture. Neither Freeze nor BankComplete is this fence.
4. Bind accepted capture data to the actual successful frozen Bank identity.
   Native errors take precedence over capture errors and keep the driver terminal.
5. At consuming root handoff, release native replay/pool ownership first, then
   require idle, unpoisoned collectors and join them. A late message after the last
   capture or an unfinished capture refuses checkpoint authorization.

The driver declares replay ownership before collectors so Rust's field teardown
keeps consumers alive while native scheduler teardown may still send. An unwind
does not issue a successful capture fence or make the driver reusable. The
native pool's own failure and teardown behavior is preserved.

There is one capture implementation for both native execution modes. No
slot-to-BankId guess, synthetic sender disconnection, second transaction scheduler,
new oracle source or protocol-threshold change was introduced.

## Validation

- `cargo test -p bm-replay unified_scheduler --release --locked -- --nocapture`:
  3 passed. These cover native external-store roots and joined checkpoint, the
  legacy/v0 status-vote matrix, and capture overflow with a one-message channel.
- `cargo test -p bm-replay native_ --release --locked`: 76 passed, including the
  native live/driver/feed/repair/bridge/oracle tests and new collector regressions.
- `cargo clippy -p bm-replay --all-targets --locked -- -D warnings`: passed.
- `make gate`: formatting, workspace check, strict Clippy, release tests and
  production release build passed; replay 524 passed/2 ignored, shred 103 passed.

The unified status matrix includes successful non-simple legacy/v0 parser votes,
instruction failure, fees-only failure, invalid PoH and invalid signature. The
overflow fixture presents 16 distinct signed votes to a one-message channel with
capture capacity one, returns a notification error without publishing the Bank,
and refuses checkpoint. The live fixture repeatedly selects/roots and drains its
served confirmation, then verifies native Bank/status and oracle state in one
persisted clean generation.

Collector tests use multiple joined senders across 16 attempts without dropping
the sender. They also verify that idle late messages refuse both next admission
and final close, and an unfenced capture cannot close cleanly. Real native
execution/verification rejection is tested; this continuation does not inject a
panic into Agave's production scheduler task handler.

## Remaining boundary

Installed-scheduler notification wiring is available at the native driver/feed
boundary. `bin/bm` still constructs its legacy driver and calls the old feed,
because bootstrap adoption remains deferred. That constructor/lifecycle switch,
native clean-resume oracle loading, CLI execution selection, live metrics adoption
and old-engine deletion remain application work. Entry/transaction product fanout
was not expanded. No mainnet throughput, 32-GB RSS or live restart acceptance is
claimed; native pool retention remains native policy rather than a BM byte cap.
