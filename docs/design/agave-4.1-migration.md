# Design: agave 4.0.0-beta.7 → 4.1.1 migration

> **Document class:** historical migration rationale. Current dependency identity
> comes only from `Cargo.toml`, `Cargo.lock`, `flake.nix`, and `flake.lock`.
> Branch/worktree paths, versions, and next steps below are not current state or
> authorization.
>
> **4.1.2 maintenance update (2026-07-19):** integrated into `wip` from
> `wip-deps-upgrade`, advancing the full Agave stack to 4.1.2 from published fork
> branch `bm-4.1.2-shred-exports @ 31086c97` (upstream `v4.1.2 @ 182084b8` plus
> the unchanged 25-line Bank-free `shred::recover` export). The live source
> checkouts are now `prototype` on `wip` and `/Users/aniket/Projects/Solana/agave`
> on that fork branch; the isolated upgrade worktrees were retired after their
> refs were preserved.
> No bm source adaptation was required. Compatible direct pins also moved to
> `tikv-jemallocator 0.6.1`, `anyhow 1.0.103`, `rand 0.9.5`, `memmap2 0.9.11`,
> `bytemuck 1.25.1`, `crossbeam-channel 0.5.16`, `crossbeam-epoch 0.9.20`, and
> `tar 0.4.46`; incompatible `ureq`/`rand`/`wincode`/`bincode` major migrations
> remain out. Local gates pass: 249 locked tests, all-target check, clippy
> `-D warnings`, duplicate-tree audit, and both allocator release builds. The
> standalone Agave-worktree check was host-blocked by the local arm64
> `protobuf-src` native link, but bm's gates compile the patched
> `solana-ledger 4.1.2` and exercise both FEC-recovery tests. No host soak or live
> fidelity evidence exists for this baseline. Repository-wide `cargo fmt --all
> --check` remains red on five unchanged baseline Rust files; the dependency
> update changes no `.rs` files and `git diff --check` passes.

**Branch:** landed on `wip` (the `wip-replay-4.1` line was fast-forwarded in and deleted).
**Status:** **LANDED + HOST-SOAKED PASS** — a ~20.5 h Jito cold-start soak held `lag=0`
at the tip with `mismatched=0` across 178 k slots
(`docs/reports/2026-07-09-agave-4.1-jito-soak.md`); this is now the running baseline.
*(Scope: `mismatched=0` means zero mismatches among **oracle-reconciled** slots on
that build — coverage is not total, and that soaked baseline still carried the
P1 `limit_to_load_programs=true` divergence. The isolated replay-seal candidate
now matches Agave with `false` and was host-exercised with exact oracle matches
in the bounded [A-B-A](../reports/2026-07-14-replay-seal-completed-slot-ab.md).
See `../reports/2026-07-13-full-implementation-audit.md`, P0-1 + §5.)*
*Terminology: historical `lag=0` means zero slot distance to bm's then-5-second-
sampled gossip-vote tip proxy, not to the raw shred-ingest edge. The 100 ms
sampling/listener cadence landed later in `b5ea3ca`; it removes polling delay but
does not retroactively strengthen this evidence or remove the 52% latch's depth. The migration
soak validates replay on one irreversible bm-selected linear chain; it does not
prove canonicality. `b5ea3ca` later added a verified gossip-vote supplement, but
raw descendant-block harvest votes remain execution-unverified (P0-2). Oracle
reconciliation (P0-1) is a separate product trust gate and does not fix P0-2.*
**Touches:** `Cargo.toml` (all agave pins + a new `[patch.crates-io]`), `Cargo.lock`,
`lib/replay/src/driver.rs`, `lib/replay/src/feed.rs`, `lib/shred/src/prefilter.rs`,
`bin/bm/src/leaders.rs`; plus a one-function fork of agave
(`BlockMachineHQ/agave` branch `bm-4.1-shred-exports` @ `d0c32ce4`).
**Related:** `docs/reference/turbine-repair.md` (the shred pipeline this migration
found agave 4.1 sealed behind `Bank`).

---

## 1. Motivation & scope

bm was pinned to the whole agave stack at `=4.0.0-beta.7`. 4.1 is the current
release line (workspace version `4.1.1`, ~966 commits past beta.7). This line moves
bm onto **4.1.1** so replay tracks the protocol agave actually ships.

**In scope:** the entire agave dependency stack (svm, ledger, entry, gossip,
streamer, runtime-transaction, program-runtime, lattice-hash, leader-schedule,
vote, …) → 4.1.1, plus every code adaptation the API deltas force.

**Out of scope for the historical migration change-set (since superseded on
`wip-epoch`):**
- The historical `wip-replay-epoch` line (epoch-boundary rewards/feature-activation;
  since rebased through `wip-replay-epoch-41`, merged, and deleted). This
  migration branched off `wip`, **not** `wip-replay-epoch`, to keep the crate bump
  isolated — the migration's whole risk surface is bank-hash divergence, and mixing
  it with in-flight epoch work would give a divergence two possible causes.
- The **SIMD-0232 `custom_commission_collector`** fee-collector path was
  deliberately deferred here; it is now ported by `wip-epoch` Phase 4 (see §7).

---

## 2. Branch, checkout & fork layout

| Thing | Where |
|---|---|
| current Agave reference | checkout `/Users/aniket/Projects/Solana/agave` on `bm-4.1.2-shred-exports` @ `31086c97`, tracking `bm-fork` |
| historical bm migration branch | `wip-replay-4.1` (off `wip`); its dedicated `prototype-4.1` worktree was retired after promotion |
| historical Agave 4.1 reference | published `bm-4.1-shred-exports` @ `d0c32ce4`; its dedicated local worktree was retired |
| agave fork (the patch) | `github.com/BlockMachineHQ/agave` branch `bm-4.1-shred-exports` @ `d0c32ce4` |

The fork carries a **single additive commit** (+25 lines in `ledger/src/shred.rs`,
no behavior change to existing agave code) that re-exposes the public
`shred::recover` wrapper 4.1 removed (see §5).

---

## 3. Cargo migration

### 3.1 Pin bumps + renames
- Every `=4.0.0-beta.7` agave pin → `=4.1.1`.
- **`agave-syscalls` was renamed to `solana-syscalls`** at 4.1 (`agave-syscalls`
  4.1.1 was never published; program-runtime 4.1.1 depends on `solana-syscalls
  =4.1.1`). bm's `driver.rs` import + workspace dep renamed accordingly.
- **`solana-loader-v4-program` removed** — it is gone from the 4.1.1 tree entirely
  (not in agave's lock); it was pin-only for bm (never imported), so the pin +
  dep were dropped.
- **wincode 0.4 → 0.5** — the whole 4.1 stack moved to wincode 0.5 (agave 4.1.1
  resolves 0.5.x). The beta.7-era `solana-hash =4.2.0` / `solana-signature =3.3.0`
  special-casing (which existed only to hold the wincode-0.4 derive chain together)
  is obsolete and was replaced by the naturally-resolved 4.1 versions.

### 3.2 SDK-crate re-pins (SVM-boundary versions)
The SDK crates (separate repo, published independently — `solana-pubkey`,
`solana-account`, …) don't track the agave workspace version. They were relaxed to
`*`, resolved against the 4.1.1 agave stack, then re-pinned to the exact versions
`solana-svm 4.1.1` uses at the bm↔SVM type boundary (so shared types unify):

| crate | pin | note |
|---|---|---|
| solana-account | `=4.3.1` | SVM boundary (dup with agave-internal 3.4.0 is benign) |
| solana-pubkey | `=4.2.0` | SVM boundary (dup with agave-internal 3.0.0 is benign) |
| solana-system-interface | `=3.2.0` | SVM boundary |
| solana-stake-interface | `=3.1.0` | program-runtime version |
| solana-hash | `=4.4.0`, solana-message `=4.2.4`, solana-transaction `=4.1.5`, solana-rent `=4.3.0`, solana-sysvar `=4.1.0`, solana-feature-gate-interface `=4.0.0`, … | resolved singletons |

The remaining path/registry duplicates cargo reports (account 3.4.0, pubkey 3.0.0,
system-interface 2.0.0, curve25519, zk-sdk, address) are **agave-internal**: they
come from `solana-config-interface`/`solana-account-decoder` deep in agave's own
graph and exist in agave's own lock. bm never crosses those boundaries.

### 3.3 `[patch.crates-io]` — the agave stack from the fork
Because the FEC-recovery fix lives in a forked agave crate (§5), and patching a
single workspace member cascades (its `{ workspace = true }` deps pull siblings
from the same source, duplicating bm's registry copies), the **entire agave
monorepo set that appears in bm's graph — 75 crates — is patched to the fork**,
single-sourced. This is the *same code* bm already compiled from crates.io, so it
adds no compile cost; it only redirects the source. SDK crates (pubkey/hash/…) are
a separate repo and stay on crates.io. The patch is pinned by `rev` for
reproducibility.

> The 75-crate set was computed by iterating `cargo` to a fixpoint (patch every
> agave monorepo member in the lock until no path/registry dup of a monorepo crate
> remains).

---

## 4. The headline finding: agave 4.1 sealed the shred pipeline behind `Bank`

Both stages bm consumed from `solana_ledger::shred` as **public free functions** at
4.0 were, in 4.1, **moved into `Bank`-coupled context structs** with their internals
demoted:

| 4.0 (public) | 4.1 |
|---|---|
| `shred::should_discard_shred(pkt, root, max_slot, ver, …, &mut stats)` | `ShredFilterContext::should_discard_shred(&mut self, …)` — ctx built from `Arc<Bank>` |
| `shred::recover(Vec<Shred>, &cache) -> impl Iterator<Item=Result<Shred>>` | `ShredRecoveryContext::recover(&mut self, …)` — ctx built from `Arc<Bank>` |

Supporting internals were also sealed: `layout::get_shred_variant`/`get_parent_offset`
`pub(super)`, `get_erasure_config` `pub(crate)`, `blockstore::verify_shred_slots`
`pub(crate)`, `merkle::recover` `pub(super)`, `merkle::Shred` `pub(crate)`, and
**every interesting `ShredFetchStats` counter field** `pub(super)`.

bm is a **no-`Bank`** replayer (it uses its own mmap store), so none of these are
reachable. Two different responses:

### 4.1 Discard filter → bm-local reachable subset
`should_discard_shred` is not itself hash-affecting, but its structural checks are
still required for leader-signed malformed input: sigverify rejects corrupt or
unsigned shreds, not a valid leader signature over inconsistent headers. bm
reproduces the reachable subset agave applies via the **public** `layout` getters:
the shred-version match + the `(root, max_slot]` slot window
(`lib/shred/src/prefilter.rs`, `should_discard_shred` local fn). The
deferred structural checks (variant/index-bounds/FEC-set/erasure/parent-offset) need
the sealed getters. **Correction (2026-07-14): they are NOT all covered
downstream.** The replay-seal correction ports Agave's data/code index bounds,
established-`last_index`, and first-LAST-versus-`received` insertion guards into
the window before any RAM/disk/FEC mutation, but conflicting coding erasure
configs remain unchecked. The remaining structural-filter parity gap is tracked in
`../reports/2026-07-13-full-implementation-audit.md`. bm keeps its own
`PREFILTER_*` counters in place of the now-private `ShredFetchStats` fields.

### 4.2 FEC recover → forked public wrapper (essential, so no subset)
FEC recovery **is** essential (it reconstructs missing data shreds; replay starves
without it) and must be bit-exact. It cannot be approximated. See §5–§6 for the
decision and the fix.

---

## 5. Decision log: fork vs. vendor vs. the new public ABI

The question: how does a no-`Bank` crate drive FEC recovery under 4.1?

### Option A — Vendor `merkle::recover` into bm (rejected)
`recover` is 198 lines, but it operates on the internal `merkle::Shred` /
`ShredData` / `ShredCode` representation and calls ~15 non-trivial methods
(`erasure_shard_index`, `erasure_shard_mut`, `merkle_root`, `merkle_node`,
`make_merkle_proof`, `set_merkle_proof`, `reconstruct`, `chained_merkle_root`, …).
Vendoring it faithfully pulls in the merkle-shred structs + their ~6 impl blocks
(~560 lines), the `merkle_tree` proof machinery, and the `reed_solomon_erasure`
glue — **~600–1000 lines of cryptographically-exact, consensus-critical code**,
exactly the kind the fidelity discipline says to port verbatim, not hand-roll.

**Blocker beyond size:** bm's decode path holds agave's *public* `Shred`, whose
inner payload **is** the `pub(crate) merkle::Shred` — sealed. You cannot convert a
public `Shred` you already hold into a *vendored* `merkle::Shred`. Vendoring
`recover` therefore also forces re-parsing shreds from raw bytes (re-implementing
the deshred/layout layer). Large surface, most-divergence-prone code, type-boundary
rewrite.

### Option B — The new public ABI, `ShredRecoveryContext` (rejected)
4.1's only upstream-public recovery entrypoint is
`ShredRecoveryContext::recover(shreds, &mut Vec<Payload>, &mut Vec<Shred>)`. Its I/O
types (`Shred`, `Payload`) are public — but:
1. **Construction hard-requires `Arc<Bank>`.** `ShredRecoveryContext::new(cache,
   retransmit_sender: EvictingSender<Vec<Payload>>, root_bank: Arc<Bank>, ver)`
   builds a `ShredFilterContext::new(root_bank, …)`; there is **no** `Bank`-free
   constructor.
2. **`recover()` is not pure** — after erasure decode it runs the Bank-driven
   `should_discard_shred` **filter** on every recovered shred and pushes to a
   retransmit `EvictingSender`.
3. The pure path is sealed (`merkle::Shred` is `pub(crate)`).

Using it would require **constructing a `Bank`** — which pulls the full
runtime/accounts-db construction path bm deliberately avoids, **and** is
semantically wrong: bm's replay root/feature state wouldn't match a mock Bank's, so
the filter inside `recover()` could **silently drop valid recovered shreds** — a
liveness/fidelity hazard. Net: *more* surface + a wrong-filter risk to bend a
Bank-coupled struct into a no-Bank shape.

### Option C — Fork agave, re-expose the public `recover` wrapper (CHOSEN)
The fork adds back the **exact 4.0 `pub fn shred::recover`** — a 25-line wrapper
that converts public `Shred` → `merkle::Shred`, runs the (unchanged, internal)
`merkle::recover`, and converts back. It reuses agave's own tested recovery + its
own conversions; no filter, no retransmit, no `Bank`. bm's `window.rs` /
`observer.rs` call plain `recover(...)` exactly as at 4.0 — **zero bm-side code
change** for recovery.

**Cost:** one additive function to rebase forward per 4.1.x bump — trivial and
auditable. **Validated:** the `fec_recovery_reconstructs_missing_data_shred` test
passes against the git-sourced fork.

**Exit path:** upstream a `Bank`-free `recover` (or a `Bank`-free
`ShredRecoveryContext` constructor) to anza. Same 25-line idea, no fork to carry.

---

## 6. SVM / replay code changes

All mechanical, driven by the 4.1 SVM refactor. Cross-referenced to agave
`runtime/src/bank.rs` / `check_transactions.rs`.

| Site | 4.1 change |
|---|---|
| `driver.rs` env build | v1/v2 loader envs **merged** into one `create_program_runtime_environment(...)`; processor field `program_runtime_environment` (singular); `ProgramRuntimeEnvironments::new(exec, deploy)` at execute time via `program_runtime_environment_for_epoch` |
| `driver.rs` imports | `ProgramCacheEntry` + `DELAY_VISIBILITY_SLOT_OFFSET` moved `loaded_programs` → `program_cache_entry` |
| `driver.rs` `TransactionProcessingConfig` | new field `strict_nonce_size_check: false` (leader-side; must be off for replay) |
| `driver.rs` `TransactionProcessingEnvironment` | new `alpenglow_migration_succeeded: false` (pre-alpenglow history); the two env fields collapsed into one `program_runtime_environments` |
| `driver.rs` builtins | `ProgramCacheEntry::new_builtin(.., builtin.register_fn)` (`.entrypoint` → `.register_fn`, closure → `BuiltinFunctionRegisterer`) |
| `driver.rs` compute budget | `ComputeBudget::new_with_defaults(simd_0268_active)` — two bools collapsed to `raise_cpi_nesting_limit_to_8` |
| `driver.rs` fee path | `calculate_fee_details` lost its leading bool; fee inputs read straight off `ComputeBudgetLimits` (`get_prioritization_fee()`, `loaded_accounts_bytes`) — no `FeeBudgetLimits` round-trip (mirrors check_transactions.rs `else` branch) |
| `driver.rs` nonce | `SVMMessage::get_durable_nonce()` now takes no arg — the `require_static_nonce_account` gate is permanent; bm's plumbing dropped |
| `feed.rs` `try_create` | dropped `enable_static_instruction_limit` (now a permanent unconditional trace-length check); keeps `enable_instruction_accounts_limit` |
| `leaders.rs` | `LeaderSchedule::new(&map, epoch, len: usize, repeat: NonZeroUsize)`; slice → `get_slot_leader_at_index` + `num_slots`; `NUM_CONSECUTIVE_LEADER_SLOTS` moved `solana-clock` → `solana-leader-schedule` (now `NonZeroUsize`) |

The `TransactionProcessingCallback` trait, the accounts lattice-hash / bank-hash
assembly, and `calculate_delta_lt_hash` are **unchanged** at 4.1 — so bm's
`callback.rs`, `bankhash.rs`, and `driver.rs::mix_slot_delta` needed no edits.

---

## 7. Fidelity status

- **Bank hash stays byte-exact within-epoch.** `hash_internal_state`, the accounts
  lattice `lt_hash`, `calculate_delta_lt_hash`, and the 50% fee-burn split are all
  unchanged between beta.7 and 4.1.1. The oracle cross-check is intact.
- **RESOLVED on `wip-epoch` Phase 4 — SIMD-0232
  `custom_commission_collector`.** 4.1's freeze-time fee
  distribution gates on this feature: when **inactive** it deposits to `leader.id`
  (exactly bm's current `fees.rs`); when **active** the target becomes the leader
  vote account's `block_revenue_collector()` (prev-epoch vote state) with new
  `ReservedCollector` / rent-exemption guards. `wip-epoch` ports that active
  path verbatim, including leader-schedule epoch vote-account lookup, V3
  identity fallback, collector validation, and deposit burn on failure. The
  integrated boundary fixture covers manifest + generated epochs and an invalid
  generated-epoch collector.

---

## 8. Status & remaining work

- [x] Cargo pins → 4.1.1 (rename, drop, wincode 0.5, SDK re-pins, 75-crate fork patch).
- [x] Shred discard subset + forked `recover`.
- [x] SVM/fee/nonce/leader-schedule adaptations.
- [x] `cargo build --workspace` clean, 0 warnings; `bm-replay` 58/58, window/FEC 11/11.
- [x] **Host soak** — PASS: ~20.5 h / 178 k slots, `lag=0`, `mismatched=0`
  (`docs/reports/2026-07-09-agave-4.1-jito-soak.md`).
- [x] **4.1.2 local candidate** — fork `31086c97`; 249 locked tests, all-target
  check, clippy `-D warnings`, duplicate-tree audit, and both allocator release
  builds pass. No host soak or live bank-hash evidence.
- [x] SIMD-0232 collector path — landed on `wip-epoch` Phase 4; deterministic
  manifest/generated-epoch + invalid-collector coverage passes (live boundary
  exact-match evidence remains part of the epoch line's gate).
- [ ] (optional) Upstream a `Bank`-free `recover` to anza → retire the fork.

### Advancing the fork onto a later 4.1.x
1. Fetch the upstream `v4.1.<n>` tag, then create a new worktree and branch named
   `bm-4.1.<n>-shred-exports` from that tag. Do not force-move the branch consumed
   by an existing bm revision.
2. Cherry-pick the single additive `shred.rs` export commit and verify that the
   tag-to-branch diff is exactly its 25 lines.
3. `git push -u bm-fork bm-4.1.<n>-shred-exports`.
4. In bm `Cargo.toml`, bump every `rev = "…"` in `[patch.crates-io]` to the new
   fork HEAD, bump the `=4.1.<n>` pins, align exact SDK/direct pins, run
   `cargo update`, and rebuild.

Agave 4.1.2's root still carries a stale `crossbeam-epoch` git patch whose package
declares version 0.9.5; its 4.1.2 lock update instead selects crates.io 0.9.20.
bm pins crates.io `crossbeam-epoch =0.9.20` and does not copy the unusable patch.
