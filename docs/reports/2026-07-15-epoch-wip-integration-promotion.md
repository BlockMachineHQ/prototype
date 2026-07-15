# Epoch candidate → `wip` integration promotion (2026-07-15)

## Decision

Promote the guarded multi-epoch candidate into `wip` by fast-forward under an
explicit **early-integration override**. This is an integration decision, not a
live epoch-validation pass and not authorization to advance `main`.

P0-6 remains open: the historical 1000→1001 attempt computed and mismatched a
boundary hash, while the current candidate has not reached a live boundary and
no boundary hash has ever matched live.

## Source and topology

- Integration baseline before promotion: `wip @ 9b4eec9`, runtime milestone
  `d0717ec`.
- Feature source before the promotion record: `wip-core-epoch @ a22eabf`.
- Latest code/test milestone: `3bc4625`.
- Range: 14 commits, topologically a direct descendant of `wip`; `git
  merge-base --is-ancestor wip wip-core-epoch` passed, so promotion is an
  `--ff-only` update.
- Pre-record feature diff: 36 files, 8,441 insertions, 958 deletions.

The range contains extraction-time v2 stake capture, the replay-maintained
stakes cache, one shared epoch-stake catalog, real bank-E/SVM-E+1 stake
contexts, boundary `StakeHistory`, partitioned reward restart restoration,
content-addressed generated N+2+ artifacts, sigverify schedule extension,
fail-closed boundary preflight, the review/parity fixes, and item 28's integrated
deterministic N→N+1→restart→N+2 test.

## Local verification

All commands ran on the promotion worktree with the locked dependency graph:

| Gate | Result |
|---|---|
| `cargo test --workspace --locked` | PASS: 249 tests (`bm` 24, gossip 0, metrics 2, replay 102, shred 62, snapshot 22, store 37), 0 failed/ignored |
| `cargo check --workspace --all-targets --locked` | PASS |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | PASS |
| changed-file `rustfmt --check --edition 2024` | PASS (`bin/bm/src/main.rs`, `lib/store/src/encode.rs`) |
| `cargo build -p bm --release --locked` | PASS (default jemalloc) |
| `cargo build -p bm --release --locked --no-default-features` | PASS (system-allocator control) |
| `cargo metadata --locked --no-deps --format-version 1` | PASS |
| `git diff --check` | PASS |

Workspace-wide `cargo fmt --all -- --check` remains baseline-red only in
unchanged `lib/snapshot/src/{discover,fetch,metrics}.rs` and
`lib/store/src/appendvec.rs`; no promotion-changed Rust file is in that drift.

## Host evidence qualification

The running `epoch-presoak` process is useful pre-boundary evidence but is not
an exact-current-source gate:

- Host: Nuremberg 12-vCPU / 31 GiB, Jito loopback + UDP repair, 8 GiB read
  cache, 10 replay threads.
- Binary: `8d197ba`, SHA-256
  `4ac1974d1d5a0fc706de436ed95bc30d14a50ecb2f017a44c8a6cf624c046692`.
- Checkout: launch-time tip `8e65c93`; code-identical to that tip, not to the
  later item-28 milestone `3bc4625`.
- First cold process start: 2026-07-15 06:24:14 UTC.
- Point sample: 2026-07-15 12:05:23 UTC, 5 h 41 m process uptime, replay frontier
  `433059811`, lag 0, 2.300 slots/s.
- Replay/accounting slot-ID range: `433011728 → 433059811`.
- Exact sample accounting: `48,063 computed = 48,051 matched + 8 explicitly
  unreconciled + 4 pending`; `mismatched=0` means among oracle-reconciled slots
  on this build/hardware/ingress (P0-1). Unknown-epoch votes, repair insert
  drops, and shred prefetch faults were zero; `bm_fatal` was absent.

Phase A passed and the first cold process reached tip hold. Phase-B warm resume
×2 has not run, so the ordered phase-C ≥6 h hold and attended phase D remain
incomplete. Item 28's production-seam extraction is locally verified and
intended to be behavior-preserving, but exact-`3bc4625` host evidence does not
exist.

## Explicitly open

- Fresh live N→N+1 exact boundary match.
- Subsequent N+1→N+2 match using generated/restored stakes, including restart.
- P0-1/2/3/5/6/7/9/10 and the wip→main promotion matrix.
- Backlog #30: prune the fee-recipient leader map (~17 MB per crossed epoch).
- Backlog #31: normalize startup/restart epoch-stake retention to Agave's rolling
  five-context window. Current growth is bounded and valid replay inputs remain
  correct; this is memory/state-shape parity housekeeping, not a known bank-hash
  blocker.

## Branch disposition

- Fast-forward and push only `wip`.
- Leave `main @ 9b4eec9` and `wip-core @ 9b4eec9` unchanged.
- Retire `wip-core-epoch` after confirming `wip` contains the full range.
- Leave local-only `wip-safe-core-hardening @ 2b0a492` and its uncommitted
  follow-on edits untouched and unmerged.

The same promotion changeset updates `PROGRESS.md`, `CLAUDE.md`, the stable
README/design documents, correction banners on immutable reports, and the
newest-first changelog.
