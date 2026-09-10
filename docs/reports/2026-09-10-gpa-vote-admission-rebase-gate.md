# GPA vote-admission rebase and local gate — 2026-09-10

## Revision and scope

- Previous GPA head: `bb2bfe01d0d77971a1a6793440a35dd6672403af` (rebased onto
  runtime imports `5a22784`; local and D1 gate evidence for `0926d47` in
  [the prior rebase report](2026-09-10-gpa-runtime-imports-rebase-d1-gate.md)).
- New base: `3fe74508e24207bea7877586cc2f8ce28e6d90b9d` (`v0.1-agave-runtime-imports`
  tip), adding the vote-admission evidence-lifetime fix `43311d8` and the
  base verify-fold wedge report.
- All 33 commits replayed. The integration commit became
  `08f0786e1ba1f34ec19144ece75e9e43356c8a9c`, merging the vote-admission
  changes to `lib/replay/src/commitment.rs`, `lib/replay/src/oracle.rs` and
  `lib/shred/src/vote_tally.rs` with the GPA integration. Only the final docs
  commit conflicted; `CHANGELOG.md` and `STATUS.md` were resolved as a union
  with dated evidence kept per revision, and the stale GPA base claim in
  `STATUS.md` was corrected to name `3fe7450`. It became
  `2cf5572cd63d9cbc15913ec2464d6477341bac33`.
- Tested code revision: `3eb9bd6b8f68050eed7b4ac66bb56cdf164b0efd` (includes the
  one-line test adaptation below). Local only: no host was contacted, no live
  replay was started, no runtime store was opened, and no branch was pushed.

## Adaptation

`make check --all-targets` failed after the rebase: the vote-admission
regression `confirmed_tally_stays_charged_until_root_retirement` (added in
`43311d8` on the base line) called the pre-GPA one-argument
`AccountsStore::open(&dir)`. The GPA line's `AccountsStore::open(dir, owners)`
signature was introduced with schema-v11 configured owner indexes. The call was
adapted to `open(&dir, &[])`, matching every sibling test in the same file; no
other one-argument calls remained.

## Local validation

Full `make gate` at `3eb9bd6`:

- `fmt-check`: clean.
- `check --all-targets`: clean after the adaptation above.
- `clippy -D warnings`: clean.
- `test --release --locked`: 842 top-level tests passed, 440 in `bm-replay`.
  Consistent with the parents: 835 top-level/435 replay at `0926d47` plus the
  seven vote-admission additions (five replay) recorded at `43311d8`.
- `build --release --locked`: clean.

Test counts via `cargo test -- --list`; the first full test invocation was
piped through `tail`, so a second invocation (already-built binaries) confirmed
exit 0. No failures, no ignored-changes to record.
