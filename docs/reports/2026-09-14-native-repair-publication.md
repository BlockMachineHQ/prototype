# Native repair and publication — 2026-09-14

## Source and scope

The operator requested committing archive acquisition and continuing native
cutover. Acquisition is committed at `e446d52`; this report describes its
uncommitted continuation on `bm-native-driver-cutover`. Agave remains
`54461e5b4249b019b07942d75a339608ce3ce740`, reverified against the Cargo checkout.
No fork source or dependency revision changed. `bm-native-store` is now a
production dependency of replay as well as its fixture dependency.

## Repair

NativeFeed refreshes repair after ordinary steps and after the caller acknowledges
root admission/prefilter changes. The caller no longer needs a root-only repair
substitute. Native policy refreshes duplicate validity without advancing Tower or
aggregating another selected-bank root.

Every non-root retained Bank is mapped through its exact identity, original block
and parent identities, and current window generation. The projection carries the
HSF best path, its contiguous duplicate-confirmed prefix, valid locally confirmed
off-path versions, invalid candidates and explicit unknown replacement hashes.
Bank hashes never substitute for shred tags. Taken loser versions stay excluded;
attested descendant targets survive branch retirement. Separate bank-count-sized
metadata allowances bound targets and retired-version exclusions; refusal occurs
before retirement. Matching re-execution/root advancement retires those records.

Reference behavior was checked against the existing live publisher and pinned
`core/src/repair/cluster_slot_state_verifier.rs`. Existing native policy's
fail-closed conflicting-confirmation behavior is retained.

## Bank and account publication

`attach_bridge` connects the existing bridge to the native feed and its actual
bootstrap backend. `attach_bank_bridge` is available for Bank-only observers.
The feed is the sole served-pointer writer. Processed resolves Tower's processed
slot through native retained Banks with root fallback. Confirmed changes only on
a higher visible slot; same-slot attestation refresh preserves the existing Arc.
Finalized requires the exact retained, applied supermajority-root Bank and a
retained source extending the applied root. A local Tower root alone is not
cluster finality, and missing historical Banks do not alias current accounts.

Native-store captures each selected root suffix's net per-Bank writes before root
application clears them. Captured accounts and conversion scratch are charged to
the backend's RAM allowance until release. The receipt validates only after the
complete durable target and native logical root mark succeed. Deferral releases
the capture; partial failure cannot validate it. Checkpoint persistence refuses
outstanding receipts.

Account batches are published only after successful native rooting and the
required root refresh. Per-slot sorted updates (including default tombstones)
precede that slot's root event. Confirmation events are published before pruning
can retire their newly visible slots. Existing bridge global write versions and
bounded subscriber eviction semantics remain in use.

The backend handle is the trusted bootstrap/lifecycle owner, not a generic
read-only serving API. Application adoption must pass the same backend transferred
with the Bank. No native Bank mutation handle is exported by the publisher.

## Shutdown and review corrections

The actual served confirmed lifetime is protected against incompatible roots and
duplicate retirement. `begin_shutdown` stops moving-commitment reads and retains
that obligation while ingress/replay can continue. Drain-only publications do not
move the obligation forward. `checkpoint_ready` reports completion, and consuming
root handoff refuses an unrooted served obligation.

During implementation, publisher queries through public `pin_bank` were found
incompatible with stopped-serving drain. Cached publisher-owned selections now
preserve publication after moving reads stop. Root receipt payloads are dropped
before their RAM charge is refunded. Confirmation events were moved before root
pruning, and account/root events preserve per-slot ordering.

## Validation

- `cargo test -p bm-replay native_feed --release --locked`: 10 passed.
- `cargo test -p bm-native-store root_update_tests --release --locked`: 1 passed.
- Final `make gate`: formatting, all-target check, strict Clippy, workspace
  release tests and production release build passed; replay 507 passed/2 ignored.
- First gate stopped at Clippy's items-after-test-module lint. The receipt test
  moved to its own module; the subsequent complete gate passed.

Coverage includes exact/stale repair identities, unknown replacement requests,
retired descendant intents, pre-admitted retention refusal, sticky confirmed
Bank protection and 100 real-shred slots with repeated roots. The latter checks
root batches against native root accounts, monotone bridge write versions, old
readers and stopped-serving drain. Provider tests cover multi-slot overwrite/
tombstone ordering, sibling exclusion, deferred capture refunds, missing logical
marks and injected second-slot root failure. A failed ingress refresh emits no
staged account updates and refuses checkpoint handoff.

## Remaining integration

`bin/bm` still uses legacy bootstrap, feed and shutdown. Native genesis input,
live scheduling/admission/leader and gossip ownership, supervision/worker joins,
and same-generation Bank/oracle checkpoint persistence remain application work.
Installed unified-scheduler event fencing is also unfinished. Those integrations
must precede deletion of legacy callers, implementation, metrics and dependencies.

No host work, deployment, live replay or resource acceptance was performed.
Receipt budgets exclude bridge subscriber backlog and native resources retained
by serving pins. Finite fixtures establish neither mainnet throughput nor 32-GB
RSS acceptance.
