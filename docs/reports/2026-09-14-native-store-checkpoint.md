# Native storage promotion and checkpoint — 2026-09-14

## Scope and identity

Operator requested finishing the full native driver cutover and old-driver
removal. This working patch on `bm-native-driver-cutover` completes storage
promotion and a native checkpoint integration boundary, **not the requested full
live cutover**. BM source remains uncommitted.

The operator separately authorized committing and pushing the tested Agave
snapshot decoder export. Published on `bm-4.2.1-storage-boundary`:

- `f71c700904678edf1d5d5745c80117bc403d8bb8`: shared native file decoding and
  read-only storage inventory.
- `54461e5b4249b019b07942d75a339608ce3ce740`: metadata accessors available without
  development-only Bank-field visibility, with an external API test.

Production Cargo patches, lockfile and `lib/parity/SOURCE_MANIFEST.txt` select
the latter. The installed scheduler pool is additionally patched to that source;
its test dependencies add native PoH, ingress types and program fixture binaries.
Registry resolution adds the pool's required derive dependencies. Existing
registry versions were not intentionally upgraded. Paired checkout finished clean.

## Implementation

`lib/native-store` owns the formerly experimental backend implementation. The
paired harness includes that source; the workspace also runs the same test files
against immutable production dependencies. Snapshot conversion proof and terminal
fault-injection entry points require `dev-context-only-utils`.

`View::checkpoint_native` requires a frozen nonzero root with block identity,
native external storage, exact slot/BankId root receipt and no live unrooted
views. It uses production `SnapshotPackage` and `serialize_snapshot` with an
empty native storage inventory: account persistence is BM's single-version store.
Native Bank bytes, canonical status bytes and genesis identity are named opaque
sections in the same clean store checkpoint. The legacy running-state blob holds
a format discriminator; legacy replay state is not synthesized.

Serialization failure poisons the adapter and durably refuses persistence.
Success closes mutation throughout the shared session while existing frozen
readers remain usable. The byte limit bounds captured Bank/status file bytes;
native packaging, decoding, checkpoint section copies and store index memory are
not all covered by that limit. It is not an RSS bound.

`View::resume_native` uses a lock-held clean-only opener with strict base loading,
checks native format/genesis/root and an empty AccountsDb inventory, then decodes
the authoritative native Bank file. It marks the session dirty before native
Bank construction. Native restore verifies hashes, stakes and status state.
BankId is process-local and restored afresh, not persisted. This assumes the
ordinary clean store's account durability/integrity contract; it does not perform
a new whole-account hash scan on every restart.

`NativeReplay::into_checkpoint_root` consumes the coordinator, revalidates the
exact selected root, refuses unrooted descendants and drops BankForks to join
native scheduler ownership before returning the root. The lifecycle caller still
must reconcile its oracle and supply its metadata before checkpoint publication.
The live feed has not adopted this handoff yet.

`AccountsStore::begin_runtime_session` marks an admitted runtime dirty without
the old experiment's unconditional permanent fatal flag. Pristine attachment
remains dirty-before-use, but can now reach an explicitly authorized checkpoint.
Actual fatal/mismatch flags still permanently refuse persistence. The new
clean-checkpoint opener does not create a missing runtime tree or repair base
sidecars.

## Native seams and source inspection

The existing pinned snapshot reconstruction, status serialization, BankForks root
barrier and SnapshotPackage interfaces suffice for checkpointing. No BM protocol
serializer was moved into Agave. Archive integration needs the native decoded
storage inventory, which previously had no production public accessor.

The export uses the same decoder called by production `fields_from_stream`, and
the existing native complete-file size/consumption helper. It returns raw
serialized storage slot/id/current-length entries without sorting or remapping.
Decoding alone does not authenticate account bytes or establish archive pairing.
The native production decoder's ordering and field defaults were not replaced.

## Tests, failures and corrections

- Initial paired source-sharing suite:39 tests passed before checkpoint additions.
- Added real-entry root/checkpoint/reopen/next-child coverage, preserving hash,
  transaction status and account modification slots; failure-budget refusal;
  native scheduler teardown and unrooted-child handoff refusal.
- Added full and incremental attachment checkpoint/reopen at the initial root,
  slots32,96 and145, comparing subsequent native account values/modification
  slots, Bank hashes, capitalization, hash statistics and epoch stakes.
- The first epoch test omitted native fixture block-id completion, causing native
  serialization to panic and poisoned-lock teardown to abort. The fixture now
  invokes native DCoU identity completion; production checkpoint admission also
  rejects missing block identity before serialization. Interrupted fixture output
  is not reused.
- An uninterrupted control initially differed after the slot32 checkpoint: native
  reward recalculation rewrote an equal-content stake at33. An independently
  restored AccountsDb Bank, using copied native files and the public production
  snapshot-directory restore path, reproduces that rewrite and matches the BM
  target. No reward algorithm was changed. This covers a finite epoch fixture,
  not every reward configuration or mainnet active-reward workload.
- Initial compile corrections included a missing genesis dependency, a private
  decoder reference, renamed fixture imports, and scheduler trait-object coercion.
- The first full gate exceeded a120s tool deadline during snapshot tests. The next
  run completed all tests but failed production release compilation: development
  features had masked private Bank-field accesses. Published native metadata
  accessors fix that; the final no-development library check and full gate pass.
- An initial native formatter invocation used edition2021 and reformatted
  unrelated modules. Reformatting with edition2024 restored those unrelated
  source bytes before review/commit; the published diffs contain only the seam,
  its accessors and focused tests.

Final local macOS validation:

| Command | Result |
|---|---|
| `cargo check -p bm-native-store --lib` | Passed, production API |
| `make gate` | Passed:914 top-level tests,4 ignored; release build included |
| Workspace native-store tests within gate |43 passed: backend12, registry2, replay15, snapshot14 |
| Native `cargo test --locked -p solana-runtime --lib bank::external_snapshot_tests -- --test-threads=1` |11 passed at decoder export |
| Native `cargo test --locked -p solana-runtime --lib public_snapshot_decoder -- --test-threads=1` |1 passed after metadata accessors |
| Native `cargo test --locked -p solana-runtime --test snapshot_file_api` |1 passed |
| Native strict library/API-test Clippy |Passed |
| Paired strict all-target Clippy |Passed on final shared BM source |
| `git diff --check` |Passed |

Native/paired shell commands used the established local C/C++ and linker flags:
`CFLAGS=-fno-lto`, `CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h'`,
`RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib'`.
Paired commands additionally set
`CARGO_TARGET_DIR=../../../agave-storage-boundary/target` from the experiment.
The final BM gate used its ordinary command with no dependency overrides.
Existing dependency deprecation/unused-patch/future-compatibility notices remain.

## Remaining requested cutover

1. Bind real full/incremental acquisition to the decoded native file inventory,
   latest-write/modification-slot provenance and native reconstruction. Current
   extraction discards the full manifest when replacing bank inputs with the
   incremental and opens the store before the pristine adapter boundary.
2. Move `main.rs` initialization/shutdown to native Bank/store ownership, including
   the real genesis configuration and required oracle checkpoint metadata.
3. Connect admitted shred bytes, completion/version identities, bounded native
   ledger retention and live execution to NativeReplay.
4. Migrate feed selection, commitment, oracle, repair and bridge publication from
   old FrozenBank/OverlayStore ownership to native Banks/root barriers.
5. Delete ReplayDriver and its superseded helpers, checkpoint codecs and metrics.

No P1/A1 or other host operations were performed. Live replay, sustained catch-up,
32-GB RSS and production bootstrap/restart acceptance remain unmeasured here.
