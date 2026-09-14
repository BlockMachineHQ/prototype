# Native archive acquisition — 2026-09-14

## Identity and scope

The operator requested committing the existing native integration and continuing
the complete cutover. Baseline `d532e29` is committed on `bm-native-driver-cutover`;
this continuation is an uncommitted patch. Agave remains
`54461e5b4249b019b07942d75a339608ce3ce740`, verified against the Cargo checkout.
No fork source or dependency revision changed.

## Implementation

- `bm-snapshot::native::unpack_native` consumes a named full archive and optional
  incremental. `fetch_and_unpack_native` ranks existing discovery peers, streams
  the full and re-resolves an incremental for that exact base.
- Both use existing archive admission, landing and scatter/merge. Native
  extraction skips legacy stake capture. The outer lifecycle lock is caller-owned;
  existing db/rows output is refused and failed output retained. Feeder errors
  and unwinds join the scatter worker before releasing the caller's lock.
- Native complete-file decoding checks Bank/accounts slots and archive checksum
  identities. The incremental filename supplies its base identity independently
  of Bank streams. Both raw Bank streams survive until reconstruction completes.
- `View::pristine_archive` verifies actual archives without the test-only live
  AccountsDb transfer proof. Inventory scratch is pre-admitted; the store lock
  stays held across classification/verification/restore. Mutation is marked before
  image verification. Restore remains one-shot.
- The store binds each mapped file's slot/id/logical length to native inventory
  and scans every logical record, including obsolete writes and tombstones.
  Each indexed winner must be a real record boundary at the latest source
  location. Equal-content older writes cannot supply false modification slots.
  Live winner LT hash/capitalization/data length checks detect omitted accounts.
- Record validation extends BM's existing AppendVec parser. Pinned source reviewed:
  `append_vec.rs` length/alignment and `append_vec/meta.rs` executable/default-
  tombstone checks. Native public scans do not expose raw executable-byte/full
  sanitization in production. Native Bank/state reconstruction remains in Agave.
- Acquisition requires an actual block ID before returning its restored Bank;
  callers supply independently verified genesis configuration. Decoded inventory
  fields are dropped before native Bank reconstruction decodes its own caches.

## Validation and failed attempts

1. `cargo test -p bm-native-store --test snapshot native_archive --release --locked`:
   3 passed. Actual native full/incremental files attach, checkpoint, reopen and
   execute a child against an independently restored native control. Stale
   equal-content locations, missing/truncated files and budget refusal are covered.
2. `make gate`: passed formatting, workspace all-target check, strict Clippy,
   release tests and production release build. Replay stayed 502 passed/2 ignored.
   This gate included the local named-archive fixture.
3. Extended that fixture with loopback HTTP ranking/streaming and wrong
   incremental filename base rejection. Focused snapshot test passed, followed
   by snapshot all-target strict Clippy. Runtime source did not change after the
   full gate; unused test dependency edges were removed.

Initial failures: a private native block-ID field accessor (use the restored Bank
API), missing fixture BankForks program-cache ownership, legacy stake capture
violating pristine classification, routine Clippy issues, and a loopback response
faster than the existing 50ms ranking floor. The fixture delay now satisfies that
floor. Final checks above passed.

## Remaining boundaries and limits

`bin/bm` has not adopted these APIs. Genesis acquisition/CLI binding, native feed
loop, gossip/commitment ownership, full repair projection, bridge/root-write
fanout, scheduler event fencing, shutdown joins and same-generation root/oracle
checkpoint wiring still precede legacy deletion.

Supported inventory remains one storage per slot, with incremental storage slots
strictly above the full base. File-count verification scratch is pre-admitted;
native decoded fields, archive-entry buffers, mapped metadata and scatter/merge
allocations are separate costs. Provenance verification performs index lookups
for source records; mainnet bootstrap timing and RSS remain unmeasured.

Failed streaming extraction is not automatically deleted/retried. Another HTTP
peer may be opened before admitting its archive bytes. No host work, live native
run, push or sustained 32-GB acceptance occurred.
