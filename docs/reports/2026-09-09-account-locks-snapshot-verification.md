# Account-Lock Admission and Snapshot Image Verification

## Identity and Scope

Operator-approved local continuation on 2026-09-09. bm-only slice: both
consumed APIs were already public at the pinned Agave revision, so the fork is
unchanged (`1eec90b0590d7d995d1dd32e99e1a87238d1b645`). No host, running
executable, store reuse, or original-worktree edits occurred.

- bm base: `eac317c40062a476b24dc0b231b8e6b05b981be3`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested diff and has the above base as its parent.

## Account-Lock Validation

bm previously unioned account keys into per-entry lock sets without enforcing
the pinned per-transaction account-lock contract. The adoption:

- `tx_account_lock_limit` mirrors pinned `Bank::get_transaction_account_lock_limit`
  (runtime/src/bank.rs:3621-3629): 64 by default, `MAX_TX_ACCOUNT_LOCKS` (128)
  once `increase_tx_account_lock_limit` is active in the epoch's real feature
  set. bm omits only the RuntimeConfig override, which is `None` in production.
- `check_entry_batch` performs one pass per index in pinned first-error order:
  duplicate full message hash → `AlreadyProcessed`, then
  `solana_accounts_db::account_locks::validate_account_locks` over the
  post-ALT `SVMMessage::account_keys()` (static + loaded addresses) →
  `TooManyAccountLocks` / `AccountLoadedTwice`. This composes pinned
  bank.rs:3666-3692 with accounts-db accounts.rs:463-470.
- Failures propagate as the existing block-rejecting
  `ReplayFeedError::Transaction`: the entry never executes, no fees, statuses,
  writes, or retained publication — matching pinned replay
  (`queue_batches_with_lock_retry` determinism → `InvalidTransaction`).
- The check runs after sanitize/ALT resolution and before `EntryLocks` and
  cost admission, exactly the pinned phase order. Valid transactions are
  unaffected.

Tests: default-64 boundary (64 pass/65 reject), duplicate static key, v0
static/dynamic ALT duplicate via `SimpleAddressLoader`, lock-error precedence
over a later duplicate hash (65-key tx + re-signed copy → `TooManyAccountLocks`,
guarding the single-pass shape), limit derivation with a store-seeded feature
account (65 pass/129 fail under activation), and a feed-level regression
asserting a properly-signed duplicate-key entry rejects with zero retained side
effects. The pre-existing duplicate-hash test was restaged onto
`ReplayTransaction::try_create` with assertions unchanged (the widened
`SVMMessage` bound requires full-message transactions).

## Snapshot Image Verification and Identity Binding

bm previously trusted the manifest's lattice seed and never verified the
extracted account image or bound downloaded content to the selected identity.
The additions:

- `AccountsStore::fold_base_winners` (bm-store) iterates every immutable
  base-index winner — the exact merged full+incremental image — per shard on
  rayon, merged order-independently. Winner semantics (highest-slot-per-pubkey,
  zero-lamport dropped at merge) make the index walk equivalent to Agave's
  startup fold including tombstone identity. `init` must be a combine-identity
  (documented).
- `verify.rs` (bm-snapshot) calls the pinned `AccountsDb::lt_hash_account`
  through a zero-copy `ReadableAccount` adapter, folds `LtHash`, accumulates
  capitalization in u128 with checked adds, and enforces full 2048-byte lattice
  equality with the manifest seed (base58 checksums logged on mismatch, pinned
  `check_lt_hash` shape) plus exact capitalization equality
  (`MismatchedCapitalization` semantics). `accounts_data_len` is logged only.
- `ManifestSeed::snapshot_hash()` reproduces pinned `Bank::get_snapshot_hash`:
  the archive-name hash is the lattice checksum.
- Identity binding on all three inputs: streamed full vs discovered identity,
  streamed incremental vs its re-resolved bucket name, and local archives vs
  their parsed filenames. `IdentityMismatch` bails the ranked-peer loop
  immediately. The bail treats wrong-bytes-under-right-name as consensus-dead
  content; a single lying peer wedges the attempt — an explicit fail-closed
  availability trade-off recorded in code.
- Ordering: verification runs after the SlotHistory check and before
  `persist_manifest_bytes`, status-cache persist, and `write_bootstrap_meta`.
  Any failure leaves no reusable stamp; the next attempt wipes `db/`.
  `meta/image_verified` (slot + checksum) is stamped before `bank_slot`;
  reuse is not gated on it because legitimately hand-built stores lack it, and
  every published extracted store must have passed the gate.

Tests: golden per-account hash vs in-test blake3 over
lamports‖data‖exec‖owner‖pk (both sides of the 200-byte split; zero-lamport
identity), fold order-independence, tampered winner byte → lattice mismatch
with no bank_slot stamp, capitalization off-by-one → fail-closed, identity
mismatch (slot or checksum) → immediate bail with exact peer GET counts,
winner semantics (full-old vs incremental-new; zero-lamport incremental winner
excluded), snapshot-hash round-trip, and a bm-store fold test proving each
indexed winner is visited exactly once and stale records never. Fixture
manifest seeds are computed from the actual winner set via the same fold — no
hardcoded digests.

## Dependency Delta

`solana-accounts-db` becomes an explicit workspace dependency
(`agave-unstable-api`), already resolved at the existing fork pin; Cargo.lock
gains exactly the `bm-replay` and `bm-snapshot` consumer edges. No package
versions, checksums, or Agave changes.

## Validation

Integrated `make gate` passed: fmt, all-target locked check, warnings-denied
Clippy, **742 top-level release tests** (385 replay incl. both serial runs,
54 bm-snapshot, 43 bm-store, 16 status-cache integration), and release build;
zero failures, zero ignored. Expected panic-wake output in the passing
cooperative-loading regression and the pre-existing proc-macro-error2 future
warning were non-fatal. Scoped runs during development: replay filters
(entry_batch 5, limit/duplicate 2, duplicate 28, locks 11, sanitize 1),
provenance 4, `bm-snapshot -p bm-store` 113 — all green.

Development iterations fixed: import paths (SimpleAddressLoader /
compiled_instruction), a precedence-test fixture that accidentally built two
distinct 65-key messages, a transient `Sync` bound while agents converged,
probe-clock fixture timing, nondeterministic bucket order, and two fixture
computation bugs (wrong winner set folded; local names needing true base58
hashes). Network tests were re-run three times for flake stability.

Independent review verified pinned parity for both features (ordering, limit
derivation, post-ALT keys, winner semantics, hash preimage, stamp ordering,
fixture honesty) and found no blockers; its two low-severity findings
(fold-init identity doc constraint; identity-bail availability trade-off
wording) and one citation nit were applied before commit. Reviewers did not
rerun the gate.

## Limits and Remaining Work

This closes two named audit gaps locally. It does not establish independent
same-input runtime parity, reproduce STRAND or the historical restart
incident, fix gossip admission/epoch/sysvar seams, implement bootstrap
cancellation or retry cleanup policy, bound global extraction memory, gate on
`accounts_data_len`, or address performance gates. Real multi-hundred-GB
archive fold duration was not measured. A1 remains protected and untouched.
