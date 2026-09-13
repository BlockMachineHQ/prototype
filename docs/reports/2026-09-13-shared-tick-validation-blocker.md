# Shared native tick validation — input-contract stop

Date: 2026-09-13. Local source inspection only.

## Identity and scope

- Native worktree: `/Users/aniket/Projects/BlockMachine/agave-night-verification`,
  branch `bm-4.2.1-night-verification`, clean at
  `4c388de4c51140a0341008b9a7d23ff3ad31f2dc`.
- New BM worktree: `/Users/aniket/Projects/BlockMachine/prototype-night-verification-import`,
  branch `night/replay-verification-import`, created from
  `a5769c786ac289a782082e81ac42f92b3ebc80c8` after checking the parent directory.
- BM's manifest and lock pin Agave
  `930d26acab1139e5bc0a8535298e15946fc772ca`. Native `ledger/src/blockstore_processor.rs`,
  `entry/src/`, and `runtime/src/bank.rs` have no diff between that pin and
  the requested native base. The intervening commit changes benchmark files,
  `entry/Cargo.toml`, and `Cargo.lock`.
- Read BM source policy and current status. No native AGENTS.md or CLAUDE.md
  was found in the native worktree.

## Suitable sharing boundary

`solana-entry` is already a production dependency of BM replay
(`lib/replay/Cargo.toml:34`). `solana-ledger` is only a direct dev-dependency
there (`:106`). A storage-independent entry helper with an error enum and a
ledger adapter would avoid introducing a production ledger edge.

Native `ledger/src/blockstore_processor.rs:1067-1123` defines the order:
too many ticks, too few ticks for a full slot, trailing entry, missing full
marker at maximum height, resolved Alpenglow hash validation, then ordinary
tick-hash validation. Structural errors precede mutation of `tick_hash_count`.
The existing `EntrySlice::verify_tick_hash_count` mutates the caller's counter
even on certain failures (`entry/src/entry.rs:501-523`). Those side effects,
native diagnostics, and exact BlockError mappings must survive extraction.

BM already rejects active Alpenglow at snapshot initialization and epoch
preflight (`lib/replay/src/driver.rs:1938-1940,2921-2933`). That restriction must
remain; the native helper should accept the native caller's resolved migration
input rather than introducing an Alpenglow mode in BM.

## Blocking actual-state discrepancy

Native Bank inherits `parent.tick_height` when constructing a child
(`runtime/src/bank.rs:1465`). It constructs the child's maximum using checked
addition and multiplication (`:1435-1439`). Native verification adds entry tick
count to that actual inherited height (`ledger/src/blockstore_processor.rs:1074`).

BM parses both actual snapshot heights (`lib/snapshot/src/manifest.rs:131-132,
278-279`), but neither `BankHashSeed` nor `ResumeSeed` carries them
(`lib/replay/src/driver.rs:280-368`). Fresh and resume construction pass only
the timing constants (`bin/bm/src/main.rs:1466-1468,1519-1521`). Repository-wide
Rust-source search found no validation of the parsed heights before replay.
The feed instead uses saturating slot arithmetic to reconstruct the parent's
height and the child's maximum (`lib/replay/src/feed.rs:3829-3834`).

This is an unestablished invariant, not evidence of a live mainnet failure.
For example, with a parent at slot 1 whose actual tick height is 64,
ticks-per-slot 64, and a child at slot 2 containing 64 ticks:

- Native starts at 64, reaches 128, and returns TooFewTicks against maximum 192
  when the child is full.
- BM reconstructs the starting height as 128, reaches 192, and passes the
  structural count check.

The existing BM boundary fixture explicitly sets
`tick_height = SNAPSHOT_SLOT * TICKS_PER_SLOT` and
`max_tick_height = (SNAPSHOT_SLOT + 1) * TICKS_PER_SLOT`
(`bin/bm/src/boundary_test.rs:456-462`). This source fixture illustrates why
assuming all current inputs enforce equality would be unjustified; it was not
executed in this inspection. Native `Bank::freeze` itself does not assert tick
completion (`runtime/src/bank.rs:3017-3044`), whereas `is_complete` explicitly
compares the two heights (`:3601-3602`). Frozen alone is not that proof.

## Decision and remaining work

Stopped under the operator's explicit behavioral-ambiguity rule. Moving the
algorithm now while preserving BM's reconstructed inputs would share code but
would not satisfy the requested actual-state contract. Silently rejecting
previously admitted bootstrap inputs or adding tick-state propagation would
resolve a separate acceptance/state question rather than being an unambiguous
extraction. Resume must also have an explicit complete-parent argument; the
old manifest's actual height is not the resume height.

The next decision is to establish BM's bootstrap/resume complete-parent contract
or authorize actual-height propagation, with the associated regression coverage.
Only then should the shared helper, production native caller, BM adapter,
skipped-slot/error-order tests, native publication, and immutable consumer gate
be completed. No checkpoint-format change is presumed necessary by this report.

No implementation tests, native publication, consumer gate, commits, or pushes
were performed. The only BM edits are this report and its STATUS entry; native
source and benchmarks are untouched. No host, live-monitor, storage, pagefault,
dependency-pin, or integration-branch changes were made. No performance claim
or tested immutable implementation pair is available.
