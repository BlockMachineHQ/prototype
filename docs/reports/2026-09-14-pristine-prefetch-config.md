# Pristine prefetch configuration — 2026-09-14

## Narrow correction

`Base::load_pristine` previously hard-coded `keep_registry=false`, while
`AccountsStore::open_locked` subsequently applied `BM_BASE_PREFETCH_BYTES`.
On Linux, enabling account prefetch therefore failed because its registry had
not been retained.

`lib/store/src/store.rs` now passes `account_budget != 0` to
`Base::load_pristine`; `lib/store/src/base.rs` forwards that flag to
`load_inner(db, keep_registry, true)`. Strict pristine sidecar handling is
unchanged. With the default zero budget there is no additional registry retention.

The Linux-only regression
`store::tests::pristine_open_honors_linux_prefetch_budgets` runs isolated child
processes with disabled budgets and with8MiB index/64MiB account budgets. It uses
the public pristine opener, checks enabled flags, verifies actual prefetched
account values/modification slots against ordinary reads, and checks that missing
sidecars still fail without repair. Environment changes are confined to children.

## Validation and pending Linux check

On the local macOS host:

```sh
cargo test --locked -p bm-store pristine_ -- --test-threads=1
cargo clippy --locked -p bm-store --all-targets -- -D warnings
cargo fmt --all -- --check
```

All **4 locally available pristine tests passed** (12.08s); strict store Clippy
and workspace formatting passed. The new Linux-gated test was neither compiled
nor run locally. The prior full BM gate was not repeated for this narrow flag
propagation change; its earlier result remains evidence for its recorded source.

Recommended P1 validation, after normal checkout/idle-host procedure and making
this source available there:

```sh
cargo test --locked -p bm-store pristine_open_honors_linux_prefetch_budgets -- --test-threads=1
cargo clippy --locked -p bm-store --all-targets -- -D warnings
```

The test supplies its own budgets. No P1 access or deployment occurred in this
follow-up, and no native files or dependency pins were changed.

## Cross-API early-failure limit

This clarifies the earlier attachment reports, which remain unchanged. After
classification, pristine opening creates the delta directory and calls
`ensure_dirty`. If dirty-marker creation/persistence fails, or a crash occurs
before marking, a lock and an empty delta may remain without a dirty marker.
Pristine reattachment rejects those artifacts. **Ordinary `AccountsStore::open`
may accept the empty delta**; it is not guaranteed to refuse every such early
failure. No native Bank has been constructed and no account mutation has occurred
at this boundary. The README and source comment now state this limit. No recovery
marker, migration or recovery-mode change was introduced.
