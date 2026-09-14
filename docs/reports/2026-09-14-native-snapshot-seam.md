# Native snapshot seam — paired implementation, 2026-09-14

## Outcome and identity

The paired working branches now attach a verified single-version account image
to native Bank at a nonzero snapshot slot without constructing AccountsDb in the
target. Native decoding, reconstruction and validation remain production-shared.
The BM experiment verifies a distinct disk conversion against a separately
captured native source Bank. It is not yet an archive-only bootstrap pipeline.

Bases remain BM `64731171fa615777ec7bace273a0477c2c78f19f` on
`bm-agave-boundary`, Agave `63bca54a15bd12de505a11aa6f0f5258356db537` on
`bm-4.2.1-storage-boundary`. Tested source is uncommitted working bytes, not those
base commits alone. The [P1 report](2026-09-14-native-bank-snapshot-p1.md) owns
all2,003 filename/SHA identities, exact toolchains, commands, timings and artifacts.
Production manifests and locks are unchanged; the isolated experiment has its own
manifest/lock and paired local path dependencies. No commit or push was performed.

## Native entry point and ownership

`solana_runtime::serde_snapshot::bank_from_snapshot_streams_with_external_backend`
accepts `SnapshotStreams<R>` with `R: Read + Seek`, latest native status-cache
bytes, `SnapshotManifest`, a `VerifiedSnapshotImage`, real genesis/runtime/reward
configuration and a fresh parentless external provider at `(image.slot, BankId0)`.

Inputs are native full/optional incremental **bank files**, not tar archives.
Readers must start at zero. Each complete file is capped at native
`MAX_SNAPSHOT_DATA_FILE_SIZE` and must be consumed exactly. The new shared reader
boundary also serves normal native file restoration; sequential bincode extra
fields and compatibility EOF handling retain their native semantics.

The supplied archive snapshot hash is the accounts-LT checksum, distinct from the
native Bank hash. Both identities are checked. Full/incremental presence and slot
ordering, selected AccountsDb metadata statistics, full LT hash, capitalization
and data length must match. Modern bank streams do not encode the incremental's
archive base identity; acquisition must independently validate that pairing.

Native production and external paths share Bank completion and checks for
account-backed stakes consistency, computed leader, genesis/slot parameters,
epoch-stakes coverage, status cache, capitalization, expected snapshot identity,
accounts hash and frozen Bank hash. Feature and reward initialization rebuild
runtime caches. The restored Bank already has `freeze_started=true`; successful
restoration does not support account stores during initialization.

The public image statistics are a **trusted provider assertion**, not an account
scanner. The BM adapter must bind them to actual verified disk accounts; copying
values from a manifest alone is insufficient. Native provider consumption begins
at `initialize_verified_snapshot`. Earlier malformed-input errors return before
that callback. BM's one-shot wrapper separately poisons those early failures.

Success seals and returns a frozen Bank. It neither publishes a root nor creates
a reusable checkpoint. The prior BankForks storage barrier receipts the existing
snapshot root, and subsequent native child writes use the ordinary single-version
root application path.

## BM verification and review corrections

The [review-fix report](2026-09-14-native-bank-snapshot-review-fixes.md) owns the
complete evidence: strict index key/shard/order and record binding, complete jump
validation, native-selected modification-slot provenance, tombstone/equal-content
rewrite checks, lock-before-classification and bounded index-order scan scratch.
The [prefetch follow-up](2026-09-14-pristine-prefetch-config.md) fixes Linux registry
retention for explicit account-read preparation and defines the pre-marker failure
limit. Earlier reports remain unchanged and their overbroad initialization-write
claims are explicitly superseded.

The finite source proof is captured from a frozen native AccountsDb Bank before
conversion. Disk live-key coverage, values and modification slots must match that
source. Its account map is separately budgeted; native scanning and Bank memory
are not part of adapter scan scratch. This is a useful transfer proof, but not
the final32-GB archive-acquisition design. Source storage-inventory and winner
provenance must eventually come from a validated archive pipeline without needing
a second local AccountsDb producer.

The advisory lock enforces cooperating store lifetimes. Acquisition must also
ensure mapped source files are immutable. If dirty marking itself fails or is
interrupted before completion, no Bank/account mutation has occurred: pristine
reattachment refuses leftovers, but ordinary store open is not universally
guaranteed to refuse an empty delta at that early boundary.

## Validation summary

Native local development passed145 snapshot-focused tests before the final reader
hardening; the final focused native snapshot suite passed10, production file
decoding3 and extra-fields EOF1, plus production runtime check/strict Clippy.
These are scoped suites, not additive counts or a full native-core gate.

BM local experiment passed27 and strict Clippy. Full production BM `make gate`
passed874/5 ignored after the scanner/opener changes. The subsequent pristine
prefetch flag fix passed local pristine4 and store Clippy before Linux testing.

P1 subsequently passed all11 approved validation steps on the exact combined
working source:

| Suite/check | Result |
|---|---:|
| Linux pristine-prefetch regression | 1 passed |
| Complete isolated BM experiment | 27 passed |
| Native snapshot attachment | 10 passed |
| Native complete-file decoding | 3 passed |
| Native external backend | 7 passed |
| Native BankForks | 14 passed |
| Read-only-pin compile-fail doctests | 2 passed |
| Store / experiment / native production strict Clippy | Passed |
| Native production runtime check | Passed |

The64 test/doctest count excludes nested subprocess self-invocations. No selected
test failed or was ignored. Full slot3 and full3/incremental7 fixtures continue
through145, including finite epoch changes. BM controls are live native parent
Banks; native's separate tests restore identical bytes through AccountsDb and
external storage. Neither proves whole-Bank protocol equivalence.

P1 final inspection: no BM/build process, default checkout521cdab unchanged,
`/home/bm/.blockmachine` absent, earlier source/evidence preserved. New validation
is under `/home/bm/prototype/snapshot-validation-20260914`. Failed/dirty temporary
fixture remnants remain closed. No mainnet run or store reuse was attempted.

## Remaining integration

1. Replace the finite native-source conversion proof with archive-derived storage
   inventory and winner/modification-slot provenance; preserve complete-file and
   image checks without a second AccountsDb image.
2. Cover snapshots within active partitioned-reward distribution, beyond the
   current finite epoch continuation.
3. Bind native Bank/status state to BM's single-version checkpoint generation,
   then prove clean stop/reopen and exact continuation. No dirty recovery mode.
4. Complete native-core caller compatibility and production orchestration before
   cutover; the earlier local RocksDB C++ blocker was not reclassified as a pass.
5. Measure actual bootstrap, sustained catch-up and total machine memory with
   serving load. Scanner allocation tests and fixtures do not establish32-GB RSS.
