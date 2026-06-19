# Replay Progress Handoff

Last updated: 2026-06-18

This is intentionally simple. Use it as the handoff note for the next agent.

## Goal

Build a lean continuous state producer that replays the rooted Solana chain from a snapshot and produces account state identical to a validator.

Correctness is non-negotiable. Optimize only things that do not affect account state.

## Locked Decisions

- Do not use `litesvm`.
- Stay on the `=4.0.0-beta.7` Solana/Agave line.
- Use `solana-svm` directly.
- Never instantiate `Bank` or `AccountsDb`.
- Use rooted-chain-only replay, no fork rollback.
- Strict halt on bank-hash mismatch.
- Natural epoch crossing from tip.
- Use durable evicting store, not transient RAM-only overlay.
- Keep `owner_index` scoped to stake/vote for now.
- Preserve `rent_epoch` in account records.

## Completed

### Checkpoint

- Committed the initial replay substrate checkpoint as `1921707 replay substrate checkpoint`.

### Dependencies / Workspace

- Added `bm-replay` path dependency to the workspace.
- Added direct workspace pins for the SVM/replay stack at versions already present in `Cargo.lock`.
- Important result: no new Solana stack was introduced.
- `cargo tree -d` duplicate header count stayed `173` before and after.

### Agave Reference

- Created beta.7 reference worktree:
  `/Users/aniket/Projects/Solana/agave-v4.0.0-beta.7`
- Use that worktree for any ported Bank/runtime logic.
- Do not port from `/Users/aniket/Projects/Solana/agave` unless intentionally comparing against newer Agave; that checkout is newer than beta.7.

### bm-store

- `lib/store` schema bumped from `1` to `2`.
- Account record layout now includes `rent_epoch`:
  - `lamports`
  - `rent_epoch`
  - `owner`
  - `executable`
  - `data_len`
  - `data`
- Existing extracted stores are now invalid and must be rebuilt.
- Added `AccountWrite`.
- Added `AccountsStore::commit_slot(bank_slot, indexed_owners, writes, deletes)`.
- `commit_slot` does:
  - account puts
  - account deletes for zero-lamport/deleted accounts
  - stake/vote scoped owner-index maintenance
  - owner-index cleanup on owner changes
  - `meta.bank_slot` update
  - `meta.len` update
- `scan_by_owner` reads the new `rent_epoch` field through `AccountView`.

### Snapshot Ingest

- `lib/snapshot/src/av.rs` now parses `rent_epoch` from AppendVec account metadata.
- `DiskMetadata` now carries `rent_epoch`.
- `Row` size changed from 120 bytes to 128 bytes.
- `lib/snapshot/src/merge.rs` passes `rent_epoch` into `bm_store::AccountEmit`.
- `lib/store/src/sst.rs` writes `rent_epoch` into SST account records.

### Snapshot Manifest Seed Parser

- Added `bm_snapshot::parse_manifest_seed` / `ManifestSeed` in `lib/snapshot/src/manifest.rs`.
- Parser scans the snapshot archive tar stream for `snapshots/<slot>/<slot>` and bincode-deserializes the beta.7 bank manifest.
- Re-declares minimal serde wire structs locally; does not depend on or instantiate `solana-runtime`, `Bank`, or `AccountsDb`.
- Extracted seed fields include bank hash, parent hash, parent slot, accounts lt-hash, lamports-per-signature, blockhash queue seed, timing fields, epoch schedule, inflation, bank-hash stats, capitalization, transaction/signature counts, accounts data len, leader id, and delta flag.

### bm-replay

Created `lib/replay` with:

- `overlay.rs`
  - `OverlayStore`
  - background flush worker
  - read-through from hot overlay to rocksdb `AccountsStore`
  - `stage_commit(slot, writes, deletes)`
  - flushes to `AccountsStore::commit_slot`
  - evicts durable hot entries when over `max_hot_accounts`
- `callback.rs`
  - `TransactionProcessingCallback` over `OverlayStore`
- `alt.rs`
  - ALT address loader over `OverlayStore`
- `driver.rs`
  - initial `ReplayDriver`
  - wraps `solana_svm::TransactionBatchProcessor`
  - registers builtins
  - executes sanitized transactions
  - stages final writable / rollback account writes into overlay

### TVU Replay Wiring Slice

- `bm_shred::DecodedFecSet` now carries replay assembly metadata:
  - `parent_slot`
  - `first_shred_index`
  - `last_shred_index`
  - `last_in_slot`
- Shred decode now deserializes entry batches with Agave beta.7's `wincode` shape instead of plain bincode.
- Added `bm_replay::spawn_feed`:
  - buffers decoded FEC sets by slot in RAM
  - releases only contiguous complete slots whose `parent_slot` matches `ReplayDriver::current_slot()`
  - sanitizes transactions with the existing `StoreAddressLoader`
  - verifies transaction signatures before execution
  - executes transaction entries through `ReplayDriver`
  - advances the TVU prefilter root/max slot after each replayed slot
- `bin/bm` now initializes the replay overlay/driver before reconnecting TVU gossip, so TVU sockets are started as soon as the TVU gossip connection is ready.
- `bin/bm` attaches the replay feed instead of the placeholder decoded-shred drain.
- No shred disk/blockstore was added. Live shreds, FEC sets, and decoded slots remain RAM-only; replay account commits flush to the existing `bm-store` RocksDB.

### Shred Disk Window + Repair Slice

- Replaced the RAM per-FEC-set recover path with a segmented disk-backed shred window in `bm-shred`.
- The window stores verified raw data-shred payloads in rolling segment logs plus a per-slot in-RAM index; coding shreds are dropped.
- `bm-shred` now emits `SlotComplete { slot, parent_slot }`; `bm-replay` calls `ShredWindow::take_slot(slot)` and replays whole slots in parent-chain order.
- Added a minimal UDP repair client with locally re-declared beta.7-compatible repair request wire types, ping/pong, nonce tracking, self-sigverify, and repair-shred ingest.
- `bin/bm` now exposes `--shreds-dir`, `--shred-disk-cap`, `--repair`, `--no-repair`, `--repair-port`, and repeatable `--repair-validators`.

## Validation Passed

Run commands already passed:

```sh
cargo check -p bm-replay
cargo test -p bm-store
cargo check --workspace
cargo test -p bm-replay
cargo test -p bm-snapshot
git diff --check
```

Additional run commands passed for the TVU replay wiring slice:

```sh
cargo check -p bm-shred
cargo check -p bm-replay
cargo check -p bm
cargo test -p bm-replay
cargo check --workspace
git diff --check
```

Duplicate count remained at baseline:

```sh
cargo tree -d 2>/dev/null | rg '^[a-z]' | sort -u | wc -l
# result: 173
```

Also checked duplicate count:

```sh
cargo tree -d 2>/dev/null | grep -E '^[a-z]' | sort -u | wc -l
# result: 173
```

## Important Current Placeholders

The current `ReplayDriver` compiles but is not yet correctness-complete.

Known placeholders:

- Uses `SVMFeatureSet::all_enabled()`.
- Uses `LAMPORTS_PER_SIGNATURE = 5000`.
- Uses `Rent::default()`.
- Does not derive feature set from feature accounts yet.
- Snapshot manifest seed parser exists, but `ReplayDriver` does not use it yet.
- Does not compute/verify lt-hash or bank hash yet.
- Does not execute slot sysvar writes yet.
- Slot assembly is disk-backed and only follows a complete parent-linked chain from the current replay slot.
- Minimal best-effort repair/backfill exists; no fork tracking or rooted vote selection yet.
- Does not verify PoH/tick counts yet.
- Live TVU replay can stall if the immediate child chain from the snapshot slot was missed before sockets came up.

Do not wire it into `bin/bm` as production replay until these are replaced.

## Files Changed Intentionally

- `Cargo.toml`
- `Cargo.lock`
- `lib/replay/**`
- `lib/store/src/encode.rs`
- `lib/store/src/lib.rs`
- `lib/store/src/sst.rs`
- `lib/store/src/store.rs`
- `lib/snapshot/src/av.rs`
- `lib/snapshot/src/merge.rs`
- `lib/snapshot/src/manifest.rs`
- `lib/snapshot/src/lib.rs`
- `lib/snapshot/Cargo.toml`

## Existing / Formatter-Touched Diffs

`cargo fmt --all` also formatted already-dirty or unrelated files:

- `bin/bm/src/cli.rs`
- `bin/bm/src/leaders.rs`
- `bin/bm/src/main.rs`
- `lib/shred/src/decode.rs`
- `lib/shred/src/sigverify.rs`
- `lib/shred/src/socket.rs`

Do not revert these unless explicitly asked. Treat them as unrelated formatting/noise.

## Next Work

### 1. Wire Snapshot Manifest Seed

Thread `bm_snapshot::parse_manifest_seed` into the snapshot bootstrap path and replay driver setup.

Immediate needs:

- Decide where the parsed `ManifestSeed` is persisted or returned alongside `AccountsStore`.
- Replace replay fee placeholder with manifest/blockhash-queue lamports-per-signature state.
- Replace replay timing/epoch/inflation placeholders with manifest-derived values where applicable.
- Keep the parser tied to beta.7 reference layout; do not port from newer Agave by accident.

### 2. Replace Driver Placeholders

Replace in `ReplayDriver`:

- `SVMFeatureSet::all_enabled()` with snapshot/slot-derived active features.
- `LAMPORTS_PER_SIGNATURE = 5000` with real blockhash queue / fee state.
- `Rent::default()` with real rent sysvar/genesis-derived rent.

### 3. Remaining Shred Reception / Contiguity Work

Extend shred output and add assembly/repair:

- Extend `DecodedFecSet` with enough metadata for replay:
  - `parent_slot`
  - `last_in_slot`
  - shred index range if needed
- Slot assembler:
  - buffer FEC sets by slot
  - order by `fec_set_index`
  - release complete slots only
- Repair client:
  - standalone UDP repair socket
  - signed `WindowIndex` / `HighestWindowIndex`
  - nonce table
  - ping/pong handling
  - feed repair shreds into existing sigverify/FEC decode
- Vote tracker:
  - parse vote transactions
  - derive rooted watermark by stake
  - extract voted bank hashes

### 4. Correct State Production

After the above, implement exact per-slot state effects:

- Clock sysvar with stake-weighted timestamp estimate
- SlotHashes sysvar
- recent_blockhashes sysvar
- slot_history sysvar
- fee burn and collector deposit
- signature count
- incremental accounts lt-hash
- bank hash verification
- epoch boundary rewards and feature activation stamps

## Hard Rules For Next Agent

- Do not add `litesvm`.
- Do not migrate to Solana/Agave `4.0.0` release line.
- Do not instantiate `Bank` or `AccountsDb`.
- Do not add a dependency that creates a new Solana/Agave version split.
- Run `cargo tree -d` after dependency changes and compare against baseline count `173`.
- Use `/Users/aniket/Projects/Solana/agave-v4.0.0-beta.7` for ported Agave logic.
- Keep tracking simple. Update this file with short bullets after each build slice.
