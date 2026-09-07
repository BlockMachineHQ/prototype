# Commitment Bank Adapter

`Bridge::pin_bank` is the only RPC/stream unary state source. Until replay
publishes the requested bank, queries return an error. `BridgeView` watermarks
and `install_accounts` remain for existing substrate callers only; neither is a
fallback. The driver, main and feed now implement the hooks below. This document
defines the adapter contract; current validation and remaining gates are owned
by `STATUS.md` and its linked integration report.

## Replay Hooks

1. Construct `Arc<BankSnapshot>` from ONE frozen bank: `BankIdentity` is its
   computed bank hash, `parent_slot` is its actual parent (not slot minus one),
   and height, capitalization, recency and accounts all come from that bank.
   Implement `BankAccountReader` over `Arc<FrozenAccountView>` for retained
   execution or an exactly registered `PinnedOverlayReader` for the bootstrap
   root. Do not use `OverlayReader`, `OverlayStore`, or a mutable store fallback.
   Preserve the underlying retention charges and tombstones for the whole pin's
   lifetime. This trait is deliberately NOT implemented for `AccountReader`.
2. Supply `Vec<BankBlockhash>` newest-first from that bank's full recency window.
   Pinned Agave `runtime/src/bank.rs::get_blockhash_last_valid_block_height`
   uses bank height + bank max processing age - hash age, and
   `is_blockhash_valid` checks hash age <= bank max processing age. Use actual
   queue ages and bank-local limits, including restored snapshot queue ages;
   never infer registration slots from height or invent a seed hash.
3. In `bin/bm/src/main.rs`, after validated bootstrap/restart and before plugins
   spawn, explicitly publish the bootstrap bank for all three `Commitment`
   values with `bridge.publish_bank(level, bank.clone(), None)?`. Replace the
   mutable `OverlayAccountReader` wiring; the old watermark writes may remain
   as substrate diagnostics. Failure to obtain an exact pin must fail startup,
   not expose a fabricated or mutable bank.
4. In `lib/replay/src/feed.rs`, replace both `advance_processed_slot` sites with
   `bridge.publish_bank(Commitment::Processed, selected_bank, None)?` at every
   actual resolved selection change. Resolve the exact retained `(slot, hash)`
   selected by the processing policy, not the canonical `SlotOutcome` bank.
   Include replacements at the same slot, returns, and explicit root fallback
   paths. `publish_bank` compares identity, not a numeric maximum, and itself
   emits `SlotPhase::Processed` only on change. `Committed` is not processed.
5. Confirmed publication is a pointer change, NOT every crossing or ancestor
   notification from `publish_cluster_confirmed`. Resolve the frozen bank by
   the tracker-selected SLOT as pinned Agave's optimistic-bank tracker does.
   Publish its actual served hash with
   `publish_bank(Commitment::Confirmed, served, Some(attested_identity))` when
   evidence is available. The attested hash may differ; its slot must match.
   `None` is explicit for bootstrap/root-derived confirmation, not fabricated
   attestation. Cover pending-confirmation freeze and new-root pointer paths.
   Serialize tracker decision and publication in the owning coordinator so a
   delayed vote-listener callback cannot overwrite a newer selection.
6. In root application, publish the exact immutable applied-root bank via
   `publish_bank(Commitment::Finalized, rooted_bank, None)?` at the authorized
   root boundary. Do not pin today's overlay while labeling it an older root.
   Keep `publish_account_updates` and `Rooted` notifications on actual rooted
   ancestry at root cadence. Bank publication never emits account batches.

Confirmed/root lifecycle notifications remain separate explicit feed events.
Stream never maps `ConfirmedGate` to cluster confirmed or `Committed` to
processed, even with `interslot_updates`. Existing bounded loud eviction is
unchanged. The shipped processed unary default and account encoding defaults
remain compatibility deviations from Agave.

## Capture Producer

No `bm-parity` dependency or NDJSON serializer is added to the bridge. The
producer in `bin/bm/src/bank_capture.rs` serializes the strict contract owned by
[`lib/parity/src/trace.rs`](../parity/src/trace.rs), using the following API:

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
