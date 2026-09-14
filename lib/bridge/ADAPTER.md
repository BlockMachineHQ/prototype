# Commitment Bank Adapter

`Bridge::pin_bank` is the only RPC/stream unary state source. Until replay
publishes the requested bank, queries return an error. `BridgeView` watermarks
remain for substrate diagnostics only and are not a fallback. The driver, main
and feed now implement the hooks below. This document defines the adapter
contract; current validation and remaining gates are owned
by `STATUS.md` and its linked integration report.

## Replay Hooks

1. Construct `Arc<BankSnapshot>` from ONE frozen bank: `BankIdentity` is its
   computed bank hash, `parent_slot` is its actual parent (not slot minus one),
   and height, capitalization, recency and accounts all come from that bank.
   `lib/replay/src/bridge.rs::bank_snapshot` consumes the driver's exact
   `BankProjection`; its `BankAccountReader` wraps Agave's
   `FrozenExternalAccountPin` over `bm_acc_seam` account views. Preserve the
   underlying account-view lifetime, including old-reader values and tombstones.
2. Use `BankSnapshot::new_with_blockhash_validity` with the projected latest
   blockhash and native last-valid height. The validity closure retains native
   Bank recency and delegates validity to Agave rather than reconstructing a
   queue or inferring registration slots from height.
3. In `bin/bm/src/main.rs`, after validated bootstrap/restart and before plugins
   spawn, `Feed::attach_bridge` constructs the feed-owned `BankPublisher` in
   `lib/replay/src/bridge.rs`. It publishes the bootstrap root for all three
   `Commitment` values with `bridge.publish_bank(level, bank.clone(), None)?`.
   Watermark writes remain as substrate diagnostics. Failure to obtain an exact
   pin must fail startup, not expose a fabricated or mutable bank.
4. The feed-owned publisher in `lib/replay/src/bridge.rs` calls
   `bridge.publish_bank(Commitment::Processed, selected_bank, None)?` at every
   actual resolved selection change. Resolve the exact retained `(slot, hash)`
   selected by the HSF/Tower processing policy, not merely the latest freeze.
   Include replacements at the same slot, returns, and explicit root fallback
   paths. `publish_bank` compares identity, not a numeric maximum, and itself
   emits `SlotPhase::Processed` only on change.
5. Confirmed publication is a pointer change, NOT every crossing or ancestor
   notification from `publish_cluster_confirmed`. Resolve the frozen bank by
   the tracker-selected SLOT as pinned Agave's optimistic-bank tracker does.
   Publish its actual served hash with
   `publish_bank(Commitment::Confirmed, served, Some(attested_identity))` when
   evidence is available. The attested hash may differ; its slot must match.
   `None` is explicit for bootstrap/root-derived confirmation, not fabricated
   attestation. Cover pending-confirmation freeze and new-root pointer paths.
   Same-slot evidence can update attestation but retains the existing confirmed
   Bank pin; the native optimistic tracker advances only on a greater slot.
   Serialize tracker decision and publication in the owning coordinator so a
   delayed vote-listener callback cannot overwrite a newer selection.
6. Publish the exact immutable finalized selection returned by the driver via
   `publish_bank(Commitment::Finalized, bank, None)?` when it advances. Native
   local root application and published finalized commitment are distinct;
   neither a root proposal nor today's account state can stand in for that pin.
   Keep `publish_account_updates` and `Rooted` notifications on actual rooted
   ancestry, using the account seam's budgeted root-update receipt only after
   successful root application and repair refresh. Bank publication itself
   never emits account batches.

Confirmed/root lifecycle notifications remain separate explicit feed events.
With `interslot_updates`, stream additionally forwards `WindowComplete` and
actual selected-bank `Processed` events; freezing alone is not a processed
transition. Existing bounded loud eviction is unchanged. The shipped processed
unary default and account encoding defaults
remain compatibility deviations from Agave.

## Capture Producer

The production producer and serialization tests in
[`bin/bm/src/bank_capture.rs`](../../bin/bm/src/bank_capture.rs) own the NDJSON
contract. Collection and ordering are defined by
[`src/bank.rs`](src/bank.rs) and [`tests/banks.rs`](tests/banks.rs); the native
Bank adapter and its tests live in
[`lib/replay/src/bridge.rs`](../replay/src/bridge.rs). The former parity parser
tooling is removed. This commitment-bank producer remains supported and is
distinct from the retired executed-vote oracle. It uses the following API:

1. Call `bridge.start_bank_capture(capacity)` at the declared logical window
   start, after real processed AND confirmed banks exist. This atomically
   attaches collection and snapshots `capture.initial()` in
   `[processed, confirmed]` order. Concurrent publications cannot fall between
   the initial read and registration. Write and flush the strict `begin` row
   with schema 1, node `bm`, full lowercase revision, unique process `run_id`,
   matched logical `window_id`, semantics `commitment_bank_transitions`, and
   canonical base58 BANK hashes. If begin fails, drop the capture, never end it.
2. On a supervised writer thread, call `capture.drain_available(write_row)`.
   `BankTransition` has capture-global `seq` starting at 1, `observed_at`,
   `commitment.key()`, and the actual served `bank` identity. Sequence and
   timestamp are assigned under the bank publication lock before the bounded
   channel hop. Emit exactly the strict transition fields plus `run_id`, with
   a nonempty timestamp and terminating newline. No sampling, clipping,
   reordering, freeze inventory, attested-hash substitution, or deduplication.
3. Queue overflow/disconnection or a writer failure permanently marks the
   capture incomplete. Drain/finish return errors; `is_incomplete` exposes the
   sticky flag. This is a failed evidence window, not permission to restart or
   append a second begin in the same file. Serving may continue unchanged.
4. At the declared logical window end call `capture.finish(write_row)`. It
   atomically detaches collection then successfully drains every remaining
   record before returning the next sequence number. Only an Ok result AND a
   successful writer flush authorize writing a newline-terminated `end` with
   that sequence and the same `run_id`. Flush the end and report any failure as
   incomplete. Fatal/interrupted shutdown drops capture and must not write end.

Finalized and attestation-only updates are outside strict v1. Capture records
same-slot hash replacements and returns; identical consecutive identities do
not produce transitions. Both commitments still require at least one change
for a non-vacuous strict comparison. Producer provenance, logical window
coordination, output-file ownership, flushing and shutdown supervision remain
substrate responsibilities. This API alone is not independently matched evidence.
