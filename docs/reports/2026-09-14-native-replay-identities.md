# Native replay exact identities — 2026-09-14

## Source and scope

Operator authorized the full native-only driver/feed, bootstrap/restart and
old-driver removal scope, including required production dependency updates,
then requested committing existing work and branching before continuing.
Existing work was committed as `630b4f8` on `bm-agave-boundary`; this continuation
is working source on `bm-native-driver-cutover`. No push occurred.

This change advances native Bank lifetime handling first. Production pins remain
63bca54; paired Agave remains clean at
`d87c81640020fe23dd77db3d1848a20f39621fb9`. The storage adapter is still isolated
in the experiment. The live feed still calls ReplayDriver.

## Implementation

- `FrozenBankIdentity` binds slot, native BankId and frozen hash. BankId is
  process-local and is explicitly not a persisted restart identity.
- `bank_exact`, `replay_child` and `apply_selected_bank` reject stale native
  lifetimes. Parent admission also checks native ledger parent metadata before
  constructing a Bank. Native verification/chaining remains enabled.
- `discard_leaf` rejects rooted Banks and retained descendants, revalidates the
  exact lifetime, joins its scheduler outside the BankForks lock, calls native
  `BankForks::clear_bank`, then clears the unconfirmed ledger slot. Native code
  owns account removal, signature clearing and deployment-cache pruning. A panic
  or unexpected scheduler failure leaves the coordinator terminal.
- This is explicit leaf retirement, not an atomic duplicate-branch purge or a
  replacement-selection policy. The feed must retire descendants first and
  revalidate admitted replacement bytes and completion identity. Slot-only
  convenience APIs remain available during integration.

Read both pinned and paired `BankForks::clear_bank` and the paired production
ReplayStage purge caller. Reused the existing production clear-bank operation;
no shared helper or Agave source adaptation was needed for leaf retirement.

## Tests and validation

Two new paired replay tests cover:

1. Wrong BankId/hash and wrong ledger parent refuse before backend mutation;
   an exact parent executes and its exact selected Bank roots successfully.
2. Both native Rayon and installed-scheduler paths retire a descendant before
   its parent, replay the same slot to an equal hash with a new BankId, reject
   stale root/discard requests, then replace with different contents and root.
   Old external account pins and held descendant account reads stay exact.

Local macOS commands:

| Command | Result |
|---|---|
| `cargo check --locked -p bm-replay` | Passed |
| `cargo clippy --locked -p bm-replay --lib --no-deps -- -D warnings` | Passed |
| paired `cargo test --locked --test replay -- --test-threads=1` | 12 passed |
| paired `cargo clippy --locked --test replay --no-deps -- -D warnings` | Passed |
| `rustfmt --edition 2024 --check lib/replay/src/native.rs experiments/native-bank-store/tests/replay.rs` | Passed |
| `git diff --check` | Passed |

Paired commands run from `experiments/native-bank-store` with:

```sh
CFLAGS=-fno-lto
CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h'
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib'
CARGO_TARGET_DIR=../../../agave-storage-boundary/target
```

An initial `cargo fmt --manifest-path experiments/native-bank-store/Cargo.toml
--all` traversed paired path dependencies and reformatted three unrelated Agave
files. Reviewed and reversed only those formatting diffs; paired status was
verified clean afterward. Final formatting checks target changed files directly.
Existing dependency deprecation, unused patch and future-compatibility notices
remain. No full workspace gate or host run was performed for this continuation.

## Remaining full-cutover work

Promote the storage adapter and dependency graph; connect real archive acquisition
to native snapshot reconstruction; implement native-state clean checkpoint/reopen;
integrate admitted shred bytes, version/parent identities and native ledger
retention; move feed selection, oracle, commitment, bridge and shutdown to native
Banks; remove old driver/runtime helpers and obsolete metrics; run full gates.
32-GB RSS, sustained catch-up and restart acceptance require their own evidence.
