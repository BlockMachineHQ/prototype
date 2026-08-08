# Epoch-boundary replay: crossing epochs with a bit-faithful bank hash

> **PERSISTENCE UPDATE (2026-08-09):** `wip-fast` preserves the clean-restart
> epoch state described here but captures it only in the one controlled-shutdown
> schema-v10 checkpoint. Dirty or interrupted runs cannot restore generated epoch
> artifacts and instead force a fresh network snapshot. Historical poison/COW
> procedures below remain evidence for their original builds, not current
> operations. The generated/restored live boundary acceptance remains open.
>
> **VALIDATION UPDATE (2026-07-27) — integrated baseline crossed 1006→1007,
> then OOMed before restart.** The former `wip-epoch` code through `a6d0682` is
> integrated in `wip`; that branch/ref and worktree are retired. Exact baseline
> `a6d0682` completed the fresh epoch-1006 bootstrap and oracle-reconciled the
> manifest-seeded 1006→1007 boundary at `435024000` with `mismatched=0`, but
> Linux OOM-killed it before the required attended clean restart and
> generated/restored 1007→1008 at `435456000`. Both OOM runs ended at exactly
> `durable + 512 generation interval + 64 flush queue + 1`; fixes and memory
> telemetry land on `wip-oom` before another acceptance attempt →
> [terminal report](../reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)
> and [current status](../../PROGRESS.md).
>
> **VALIDATION UPDATE (2026-07-23) — fresh control reset.** Adaptive r3
> exact-matched manifest-seeded 1005→1006 but OOM-killed before generated-state
> 1006→1007. After its baseline recovery clean-checkpointed, the operator
> authorized a new empty-root `a6d0682` control whose epoch-1006 manifest moves
> the sequence to manifest-seeded 1006→1007 at `435024000`, clean restart, then
> generated/restored 1007→1008 at `435456000` → [live status](../../PROGRESS.md)
> and [r3 terminal report](../reports/2026-07-23-adaptive-bootstrap-r3-boundary-match-oom.md).
>
> **VALIDATION UPDATE (2026-07-22) — first live exact boundary match.** Phase 1
> and the complete `wip-epoch @ a6d0682` candidate independently repair-crossed
> mainnet 1004→1005 at `434160000` and exact-matched the cluster hash. The
> complete candidate then clean-reopened post-boundary, reconstructed active
> rewards + pending oracle state, and continued exact matches through
> `434160084`. Phases 9a/9b/9d/9e are complete →
> [terminal report](../reports/2026-07-22-wip-epoch-live-boundary-match.md).
> A direct continuation from the generated epoch-1006 state later proved
> repair-rate non-viable and was clean-stopped. At that point the fresh-cold
> fallback targeted manifest-seeded 1005→1006 at `434592000`, then
> generated/restored-state 1006→1007 at `435024000`; the 2026-07-23 update above
> records the later reset.
>
> **PLAN UPDATE (2026-07-22) — the `wip-epoch` full gate-removal line is
> planned; see "`wip-epoch` — full feature-gate support plan" below.** Goal:
> remove every epoch-boundary *feature* exit gate (pending-feature, SIMD-0232
> custom-commission, VAT, `stake_minimum_delegation_for_rewards`, hard-fork
> refusal) by porting the full agave 4.1.2 mechanisms verbatim, so a healthy
> store on the normal lifecycle never clean-halts at a boundary for an
> unsupported transition. **Alpenglow is the sole documented exception** (it is
> a consensus + block-format replacement, ~14k lines, not activation-scheduled
> on mainnet — supporting its activation without alpenglow block replay would
> only move the halt one slot). Structural fail-closed integrity gates (missing
> v2 sidecar / EpochSource / frozen stakes / catalog context) stay — they match
> agave's own missing-snapshot-state posture. First deliverable: the generic
> `activated_at` write (Phase 1) + the preserved-`434159999`-store live
> crossing test (Phase 9a/9b) — the repair-retention clock on the `434160000`
> shred window is running, so those jump the queue. Backlog #32 is absorbed as
> Phase 1 + 9a/9b; the remaining phases are Backlog #33.

> **IMPLEMENTATION UPDATE (2026-07-15) — integrated in `wip` under an explicit
> early-integration override, not live validation.** `wip` now carries the shared epoch catalog, real E+1
> SVM stake callbacks, extraction-time full-stake capture, replay-maintained
> StakesCache, sparse cache-history checkpoints, active reward reconstruction,
> Agave-ordered `StakeHistory`, and content-addressed N+2+ frozen artifacts.
> The feed attempts only a selected produced boundary child. Missing preflight
> state/context and unsupported pending feature/VAT/custom-commission/Alpenglow
> transitions clean-halt before block take; already-active Alpenglow, VAT, or
> custom-commission refuse at construction, while publication/integrity and unsupported reward
> failures are fatal. The 249-test deterministic workspace gate passes, but **no
> boundary bank hash has matched on this candidate yet**. Live publication prunes
> active generated state to Agave's five-epoch window; startup/restored raw-map
> normalization remains non-blocking Backlog #31. The historical findings below remain evidence; claims that
> `StakeHistory` was the only divergence cause remain unproven until fresh live
> N→N+1 plus N+1→N+2/restart runs reconcile exactly.

> **UPDATE (2026-07-13) — first boundary-bank-hash validation found the missing
> `StakeHistory` write.** The 1000→1001 attempt reached slot `432432000`, computed
> the boundary slot's bank hash, and halted fatally with a mismatch. Root cause: BM
> reads `StakeHistory` for reward math (`driver.rs`) but never writes the boundary
> `StakeHistory` sysvar account. Agave writes it at every epoch boundary via
> `Bank::update_stake_history` (`runtime/src/bank.rs:2512-2523`), fed by
> `Stakes::calculate_activated_stake` / `activate_epoch` (`runtime/src/stakes.rs`).
> The halt was correct fail-loud behavior. It also changes prioritization: the next
> line is **not more epoch implementation immediately**. First stabilize
> `wip-core`, the plain confirmed replay substrate; then branch `wip-epoch` from a
> soaked core to port `StakeHistory`, audit every boundary account write, and retry.
>
> **Rebased onto the 4.1.1 baseline and PROMOTED to `wip` (2026-07-09).** The epoch
> line (E0–E2) was rebased off `wip-replay-epoch` onto the agave-4.1.1 `wip` baseline as
> `wip-replay-epoch-41`, fast-forwarded into `wip`, and its lineage branches deleted. The
> two TEMP commits from the old line (the `BM_POOL_OVERRIDE` fixture crutch + the
> `StoredStateV1` resume shim) were **dropped** in the rebase — the running capitalization
> is now exact by construction from a fresh manifest. **E2b LANDED (`a429527`)** after
> the rebase: the prior-epoch
> commission snapshot now feeds the reward split (steps (1)–(3) below are implemented —
> `ManifestEpochSource` sources per-vote-pubkey commission from the manifest's
> `versioned_epoch_stakes`; the E2 guard now halts only if the manifest lacks epoch
> stakes for the rewarded epoch). The later 1000→1001 crossing reached the first
> actual boundary hash and exposed the missing `StakeHistory` write instead of an E2b
> provenance issue.
> The 998→999 detail below is the original 4.0-beta.7 validation, retained as history.
>
> **Status: E1 LANDED + live-validated; E2 rewards LANDED incl. E2b
> (`delay_commission_updates` snapshot, `a429527`) — but the first live boundary-hash
> validation halted on missing `StakeHistory`.** The remaining big 1:1 gap
> (audit gap #4). `bm` was bit-faithful **only within the snapshot epoch** and **halted
> cleanly** at the first slot of a new epoch (`ReplayDriver::epoch_beyond_support` + the
> feed's clean-halt, landed on `wip-replay`). This line makes replay **cross epoch
> boundaries** keeping `mismatched=0`. **E1 (cross-the-boundary ingest + advance) is
> landed and live-validated:** the 2026-07-08 host soak crossed **998→999** —
> `advanced replay across the epoch boundary` succeeded, `mismatched=0`. **E2
> (partitioned epoch rewards) is landed but did NOT complete the crossing:** the reward
> calc at the first 999 slot hit the E2 fail-loud guard because **`delay_commission_updates`
> is active at epoch 999** (the "feature activates at the boundary" risk, realized — see
> E2b below and `docs/reports/2026-07-08-epoch-boundary-live-soak.md`). bm halted loud
> at `431,567,999` with `mismatched=0` (no divergence — the discipline working).
> **E2b has since landed (`a429527`)**; remaining: the 999+ crossing validation, E3
> (feature-activation writes), E4 (multi-epoch stakes recompute, for N+2+). Scope
> decision: **full multi-epoch** (not just a single N→N+1 boundary).
>
> **Fixture learning (2026-07-08):** a static `state.bin` backup is **not** a durable
> pre-boundary fixture — the bounded-delta store unlinks drained segments *during
> replay*, so a restored `state.bin` references deleted segment files (`Segment::open`
> ENOENT, `delta.rs:608`), and an old boundary drifts out of repair range. The durable
> validation path is a **fresh cold-start live soak to the next boundary**.
>
> **Audit corrections (2026-07-13,
> `../reports/2026-07-13-full-implementation-audit.md`, P0-6).** **No
> epoch-boundary bank hash has ever matched** — 998→999 validated E1 ingest only
> (it halted at the E2b guard before computing any epoch-999 hash), and 1000→1001
> mismatched on `StakeHistory`. Treat `StakeHistory` as the *single known* cause,
> not the proven-only cause, until a full boundary write-set audit passes. Beyond
> it, three confirmed defects: **(B)** `advance_epoch` rotates only driver-internal
> state — the **oracle**, **fork choice**, and **gossip-tip estimator** keep the
> startup epoch's stakes (wrong weights + denominator after a boundary — a
> protocol-safety issue), the SVM epoch-stake callbacks return zero-valued trait
> defaults, and the driver's `epoch_total_stake` uses the leader-schedule epoch's
> map where Agave uses `epoch_stakes[E+1]`. **(C)** the advance fires only inside
> the 180 s wedge branch, which requires a non-empty completion buffer — at a
> boundary with an empty buffer, next-epoch shreds fail sigverify and the condition
> never becomes true (circular wait; 1000→1001 avoided it only via stale buffered
> hints). Also: active partitioned rewards do **not** survive resume
> (`RewardStatus` always resets to `Inactive`), and legacy checkpoints without
> `running_state` silently fall back to snapshot capitalization/block-height.

## Historical `wip-epoch` full feature-gate support plan (2026-07-22)

> **STATUS (2026-07-27): Phases 1–8 are integrated in `wip`; the former branch
> and worktree are retired.** Phase 1: the
> generic `activated_at` write is applied by `prepare_slot` at the boundary
> block (activation-first, agave `process_new_epoch` ordering), and
> `advance_epoch`'s blanket pending-feature refusal was replaced by exact
> transition ports (the temporary per-class classifier was retired in Phase
> 7); the rebase guard pins 4.1.2's lack of feature-gated precompiles, and the
> reserved-keys refresh (bank.rs:5605-5610) is covered
> structurally by the boundary `derive_sanitize`. Phase 2: the rent gates
> (SIMD-0194 + 5× SIMD-0437 — `features::rent_after_activations` + the
> boundary `update_rent` sysvar write), the builtin enables (the generic
> BUILTINS `enable_feature_id` loop: `add_builtin_account` synthesis,
> squatter burn, capitalization delta; the processor half is the existing
> boundary `register_builtins` rebuild), and the inflation pair handlers
> (`features::inflation_after_activations`; the running inflation moved into
> the epoch context and travels with every checkpoint as the
> `replay_inflation_v1` section — legacy checkpoints fall back to the
> manifest value, exact because pre-section binaries refused inflation
> boundaries). The integrated deterministic boundary test seeds one pending
> gate per ported class (generic / zk-token builtin enable / rent-696 /
> pico-inflation) and proves stamped writes, the builtin account, the rent
> sysvar rewrite, and the inflation-section restore byte-identical across two
> restarts. Phase 3: the core-BPF migration machinery is ported
> (`lib/replay/src/core_bpf_migration.rs` — the verbatim
> target/source/synthesis checks — plus the driver's
> `migrate_builtin_to_core_bpf` / `upgrade_core_bpf_program` /
> `upgrade_loader_v2_program_with_loader_v3_program` and the REAL loader-v3
> `deploy_program` into the global program cache), applied generically over
> the BUILTINS/STATELESS_BUILTINS migration configs (slashing enshrinement)
> plus p-token and stake-v5, with agave's warn/error-and-continue failure
> semantics reproduced as the documented log-and-continue exception
> (`bm_replay_core_bpf_migration_failed_total`). The boundary fixture now
> also drives a pending stake-v5 upgrade through the real deploy path
> (agave's own `noop_aligned.so` test ELF): ProgramData rewritten with the
> boundary slot + buffer ELF, buffer deleted, byte-identical across
> restarts. Phase 4: `filter_stake_delegations` parity gates the reward stake
> set (calculation.rs:393-411 — the fatal assert is deleted), and the
> SIMD-0232 fee path is ported (`fees::deposit_to_collector` +
> `check_collector_account` verbatim; the driver resolves the leader's
> `block_revenue_collector` from the leader-schedule epoch-stakes vote
> accounts via a lazy per-epoch map, with the pre-v4 leader-identity
> fallback; the leaders maps now carry the full `SlotLeader` identity + vote
> address; the CCC preflight gate + construction assert are removed). The
> boundary fixture seeds a pending `custom_commission_collector` and crosses
> both the manifest and generated epochs through the 0232 deposit path.
> Phase 5: the SIMD-0357 VAT filter is ported verbatim at the activated-cache
> snapshot seam: BLS-present + nonzero stake + post-activation-rent balance,
> top 2000 by stake with all border ties dropped. The same pre-burn selection
> feeds rewards, generated epoch artifacts, leader schedules, epoch total
> stake, and fork-choice weights while the live stake cache remains full. The
> 1.6-SOL transfer to the incinerator retains agave's `alpenglow && vat`
> conditional and only runs when a new leader-schedule epoch is inserted. The
> VAT refusal + construction assert are removed; focused tie/admission tests
> and live-V4/BLS integrated fixture accounts cover activation and both
> generated epochs across restart. Phase 6 preserves the manifest's exact
> `(hard_fork_slot, registration_count)` vector in pristine + resume seeds,
> runs agave's write-on-change `update_last_restart_slot` on every bank, and
> appends the fork-count hash stage exactly when `(parent_slot, slot]` crosses
> registrations. The future-fork manifest refusal is removed. A double-
> registered slot-70 fixture proves the sysvar transition + restart identity;
> focused tests pin count restoration and one-time hash mixing. Phase 7 removes
> the obsolete per-transition classifier: the post-activation `FeatureSet`
> includes pending gates, so one Alpenglow check now covers pending and
> already-active forms; all Tower-era transitions proceed. Structural
> preflight failures remain clean, publication/integrity failures remain fatal,
> and the precompile rebase guard remains. Phase 8 expands the integrated
> production fixture to eight pending gates, a sub-1-SOL delegation (excluded
> by both fresh and restart-reconstructed reward plans), a non-system V4 custom
> collector (fee deposit burns), VAT/live-V4 admission, and the double-
> registered hard fork. It also removed the final active-reward restore gate by
> sharing the exact minimum-delegation filter with fresh calculation. All code
> phases and 9a/9b/9d/9e are complete. The fresh baseline subsequently
> exact-reconciled manifest-seeded 1006→1007 but OOMed before restart; after
> `wip-oom` memory stabilization, the remaining acceptance target is live
> generated/restored 1007→1008 at `435456000` (Backlog #34/#36).

Historical branch `wip-epoch` was created from code milestone `72d5fec` / docs
base `141ae43`, completed at `a6d0682`, merged into `wip`, then retired with its
worktree. Its remaining objective is still to **mark the epoch 1:1 agave match
complete** — every feature-gate exit path removed except the documented
Alpenglow exception, proven by a live exact generated/restored N+1→N+2
boundary-hash match after restart on an exact post-`wip-oom` candidate. All agave citations are against the sole local checkout
`/Users/aniket/Projects/Solana/agave` @ fork `bm-4.1.2-shred-exports`
(`31086c97`, upstream v4.1.2).

### Gate → work mapping

| Exit gate today | Disposition | Phase |
|---|---|---|
| Pending feature activations (`lib/replay/src/driver.rs:1155`) — live-fired 2026-07-20 | Full E3 port (supersedes the #32 allowlist) | 1–3 |
| SIMD-0232 custom commission (`driver.rs:1183` + construction assert `driver.rs:631-654`) | Port collector fee path | 4 |
| `stake_minimum_delegation_for_rewards` fatal assert (`driver.rs:1538-1550`) | Port `filter_stake_delegations` | 4 |
| VAT (`driver.rs:1175` + construction assert) | Port filter + burn (burn stays alpenglow-conditional, exactly agave) | 5 |
| Hard-fork manifest refusal (`lib/snapshot/src/manifest.rs:177-193`) | Port LastRestartSlot sysvar + hash mixing | 6 |
| Alpenglow (`driver.rs:1167` + construction assert) | **KEPT** — sole documented exception | 7 |
| Structural gates (sidecar / EpochSource / frozen stakes / catalog, `driver.rs:1131-1154`) | **KEPT** — fail-closed integrity, agave-equivalent posture | — |

### Phase 1 — E3 core: generic activation write (LANDED 2026-07-22 — see STATUS)

Port the `Bank::compute_and_apply_new_feature_activations` skeleton
(bank.rs:5586-5693) into `advance_epoch`, replacing the pending-feature
clean-halt:

- **Ordering is load-bearing**: activation is the *first* boundary action
  (agave `process_new_epoch` bank.rs:1749-1751), *before* StakeHistory /
  rewards (1761-1786) — a feature activating at this boundary (e.g.
  `stake_minimum_delegation_for_rewards`) gates the reward math computed
  moments later. bm's existing post-advance sanitize/runtime-env/builtins
  rebuild (`driver.rs:1236-1248`) must consume the post-activation set
  (bank.rs:1814-1817 parity).
- **Generic write** (bank.rs:5592-5603): `activated_at = Some(boundary_slot)`
  into each pending gate account, staged into the boundary slot's overlay
  commit so `mix_slot_delta` folds it (lattice parent = the pre-write gate
  account via the existing non-SVM `store.get` fallback; agave seeds initial
  lt-hash state from ancestors, bank.rs:1467-1485 — same result).
- **Reserved-account-keys refresh** (bank.rs:5605-5610): provably empty in
  4.1.2 (`reserved-account-keys/src/lib.rs:141-185` has no feature-pending
  keys) — `assert!`-empty with citation.
- `compute_active_feature_set` pending semantics (bank.rs:5775-5807): a
  pending feature requires an existing, parseable gate account with
  `activated_at == None`; the returned set already includes the just-activated
  features. bm's `active_feature_set_with_pending`
  (`lib/replay/src/features.rs:30-63`) matches — the write side is the gap.

### Phase 2 — non-migration special classes (LANDED 2026-07-22 — see STATUS)

- **Rent gates**: SIMD-0194 `deprecate_rent_exemption_threshold`
  (bank.rs:5612-5616) + the five SIMD-0437 `set_lamports_per_byte_*` gates in
  listed order (bank.rs:5618-5650) — mutate a now-dynamic rent collector +
  write the rent sysvar account (`update_rent` bank.rs:2494-2501,
  hash-bearing, `inherit_specially_retained_account_fields` semantics). The
  driver's frozen `rent` becomes boundary-dynamic.
- **Builtin enables** (bank.rs:5699-5712): `zk_token_sdk_enabled`,
  `zk_elgamal_proof_program_enabled` → register builtin + write a
  native-loader-owned executable account with `data = name` bytes
  (`add_builtin` 5987-5992, `add_builtin_account` 5996-6036, capitalization
  delta, `burn_and_purge_account` squatter handling 2844-2853).
- **Inflation** (bank.rs:5652-5661): `pico_inflation` / `full_inflation` pair
  handlers (`FULL_INFLATION_FEATURE_PAIRS`, feature-set lib.rs:2644-2653)
  wired into the reward inflation selection — already active on mainnet
  (unreachable-as-pending), ported for completeness.
- **`raise_block_limits_to_100m`** (bank.rs:5664-5666 →
  `apply_cost_tracker_limits_for_active_features` 4390-4406): non-hash; bm
  has no cost tracker — recognized-supported with a comment tying it to F2.

### Phase 3 — core-BPF migration machinery (LANDED 2026-07-22 — see STATUS)

Port `runtime/src/bank/core_bpf_migration/mod.rs` shared machinery: target
checks (`target_builtin.rs:25-90`), Program/ProgramData account synthesis
(`slot = boundary_slot`, rent-exempt lamports, buffer ELF, mod.rs:50-121),
**ELF validation + program-cache deploy** (mod.rs:132-226 — the deployed
program must land in bm's SVM program cache or every subsequent slot
diverges), capitalization burn/fund (mod.rs:484-502), buffer cleared to
default = deletion (mixes out of the lattice, mod.rs:298-303/380-384/471-476),
builtin-registry removal (mod.rs:306-310). Three consumers:

- `enshrine_slashing_program` — stateless migration with a verified-build-hash
  check (builtins/src/lib.rs:113-143)
- `replace_spl_token_with_p_token` — loader-v2 upgrade path (bank.rs:5668-5682
  → mod.rs:410-482)
- `upgrade_bpf_stake_program_to_v5` (bank.rs:5684-5692 → mod.rs:332-390)

Precompile additions (bank.rs:5757-5763) are **empty in 4.1.2** (all three
ship `feature: None`, precompiles/src/lib.rs:54-72) — assert-empty.

**Deliberate fidelity exception**: agave *warns-and-continues* on
migration/upgrade failure (bank.rs:5677-5681, 5690-5691, 5726-5730,
5748-5752) — bm must reproduce log-and-continue here, with an explicit
comment + counter, as a documented exception to the hard-error rule
(diverging by halting where agave proceeds would itself be a divergence).

### Phase 4 — reward + fee feature paths (LANDED 2026-07-22 — see STATUS)

- **`filter_stake_delegations`** (calculation.rs:393-411,
  `FilteredStakeDelegations` mod.rs:253-289): effective min is always 1 SOL
  (`get_minimum_delegation(v5).max(LAMPORTS_PER_SOL)`); must gate *both* the
  points denominator and the reward pass. Replaces the fatal assert.
- **SIMD-0232** (`fee_distribution.rs:116-257`): collector = the leader's vote
  account's `block_revenue_collector` (VoteStateV4 view,
  vote_state_view.rs:93-99; `None` for pre-v4 → fallback to leader identity),
  sourced from the **leader-schedule-epoch** stakes snapshot, NOT the current
  cache (comment fee_distribution.rs:121-125); burn split unchanged (static
  50%, computed before selection, :57-111); validation
  (`check_collector_account` :231-257 — system-owned, non-reserved,
  rent-exempt post-deposit, skipped when depositing to the leader's own vote
  account, :190); any deposit error → the deposit is **burned** +
  capitalization decrement. Vote-program-side changes (vote_processor.rs)
  ride free via SVM + the real `FeatureSet`. Removes preflight gate +
  construction assert; extends `lib/replay/src/fees.rs`.

### Phase 5 — VAT (`validator_admission_ticket`, SIMD-0357) (LANDED 2026-07-22 — see STATUS)

- **Filter** (`get_top_epoch_stakes` bank.rs:6082-6104,
  `clone_and_filter_for_vat` vote_account.rs:197-256; gated on VAT **alone**):
  BLS-pubkey-present + nonzero stake + min-balance
  (`rent_exempt_min(VoteStateV4::size_of()) + (alpenglow ? 1.6 SOL : 0)`),
  top-`MAX_ALPENGLOW_VOTE_ACCOUNTS = 2000` (bank.rs:247) by stake with **all
  border ties dropped** — applied to bm's N+2+ stake generation, epoch
  stakes, `epoch_total_stake`, and fork-choice weights.
- **Burn** (`maybe_burn_vat_from_staked_accounts` bank.rs:2441-2487, fired
  from `update_epoch_stakes` once per boundary): `VAT_TO_BURN_PER_EPOCH =
  1.6 SOL` (bank.rs:251) per filtered vote account → incinerator, boundary
  account writes into the lattice. Gated on `alpenglow && vat` (:2444) —
  ported **with the conditional intact**, so VAT-alone activation behaves
  exactly as agave (filter fires, burn does not).

### Phase 6 — hard forks / LastRestartSlot (LANDED 2026-07-22 — see STATUS)

`update_last_restart_slot` on every bank (bank.rs:2314-2347; write-on-change
sysvar, value = greatest hard-fork slot ≤ bank slot else 0); hard-fork count
hash-mix in `hash_internal_state` (bank.rs:4783-4809, solana-hard-forks
lib.rs:47 — mixed exactly at the fork slot's first bank). Persist the
manifest's `HardForks`; replace the `manifest.rs:177-193` refusal.
Steady-state mainnet: constant value, no write.

### Phase 7 — gate consolidation (LANDED 2026-07-22 — see STATUS)

Collapse the preflight to: structural gates (unchanged) + **one** documented
Alpenglow refusal (pending or already-active). Phases 1–5 already deleted the
pending-feature/VAT/custom-commission gates, VAT/CCC construction asserts, and
the `stake_minimum_delegation` assert; consolidate the remaining duplicate
Alpenglow checks and update the `halt_at_epoch_boundary` message plus metrics/doc
language accordingly.

### Phase 8 — deterministic fixtures (LANDED 2026-07-22 — see STATUS)

Extend `bin/bm/src/boundary_test.rs` + unit tests: pending-feature
generic-write fixture (straight-through vs restart byte-identical),
builtin-enable, rent-gate, one migration fixture (fabricated buffer with a
valid minimal ELF through the real deploy path), stake-min-delegation active
at the boundary, custom-commission fee crediting (incl. burned-invalid-
collector), VAT filter (incl. the border-tie drop), hard-fork hash mix.
Workspace gates: `--locked` tests, clippy `-D warnings`, changed-file
rustfmt, default-jemalloc + system-allocator release builds.

### Phase 9 — staged validation

**Completed 2026-07-22 for 9a/9b/9d/9e.** Both Phase 1 and the final candidate
exact-matched `434160000`; the final candidate also clean-reopened and continued
matching. See the
[terminal report](../reports/2026-07-22-wip-epoch-live-boundary-match.md).
The 9c second half is now Backlog #34. A direct continuation toward 1005→1006
was attempted on 2026-07-22 from the generated epoch-1006 state, but replay
advanced about 0.48 slots/s while the tip advanced about 2.37 slots/s. It
clean-stopped after 143 exact matches. Adaptive r3 later exact-matched
manifest-seeded 1005→1006 but OOM-killed before generated-state 1006→1007. The
operator-authorized fresh exact baseline then exact-reconciled manifest-seeded
1006→1007 at `435024000` but repeated the OOM before its clean restart. After
`wip-oom` memory stabilization, an exact candidate must clean-restart and target
generated/restored-state 1007→1008 at `435456000`.

- **9a. Preserve the fixture FIRST (before any attempt).** Copy the
  un-poisoned `<ledger>/extracted/db` at `434159999` on the `ssh snapshot`
  host to a pristine backup. Load-bearing: a reconciled mismatch is fatal +
  **store-poisoning**, so every crossing attempt runs on a disposable copy;
  the store is irreplaceable real pre-boundary state (fresh snapshots are
  past the 1004→1005 boundary), and the 2026-07-08 fixture learning rules
  out `state.bin`-only backups — copy the whole db dir.
- **9b. Boundary-crossing test on the preserved store — immediately after
  Phase 1.** The only pending feature at `434160000` was
  `discard_unexpected_data_complete_shreds` (generic-write-only), so Phase 1
  alone makes this boundary crossable. Full tip catch-up is NOT required:
  repair fetches the boundary block + a few hundred descendants; raw
  descendant-harvest votes (the designed catch-up input, P0-2 caveat)
  release the 52% latch for `434160000`, and descendant votes naming
  `(434160000, hash)` let the oracle reconcile the boundary hash exactly —
  the same mechanism as the historical ~103k-slot repair-only catch-up.
  Epoch-1005 stakes are in the manifest window (N+1). Stop cleanly after
  reconciliation; closing the lag is a non-goal. Optional cheap pre-step: a
  repair-availability probe for the `434160000` window to learn early
  whether 9b or the 9c fallback is the live path. Success = the first live
  boundary-hash match ever (the P0-6 N→N+1 half). Repeatable from fresh
  fixture copies.
- **9c. Fallback + second half.** If repair cannot close the window faster than
  the advancing tip, fall back to a fresh cold soak. A snapshot taken in epoch
  1005 carries epoch-1006 stakes in its manifest, so 1005→1006 at `434592000`
  is a required fidelity checkpoint but cannot itself prove bm-generated N+2
  restoration. Keep the same store through that crossing, clean-restart, and
  use the following boundary for generated/restored-state evidence. If another
  fresh reset lands in epoch 1006, the same sequence moves to manifest-seeded
  1006→1007 at `435024000` and generated/restored 1007→1008 at `435456000`.
- **9d. Regression anchor.** After Phases 2–6 land, re-run the crossing on a
  fixture copy to prove the expanded `advance_epoch` still reproduces the
  identical `434160000` hash — a real-state anchor `boundary_test.rs`
  cannot provide.
- **9e. Reporting** per gate-9 discipline: terminal dated report
  (commit/hardware/ingress/slot-range + exact executed/reconciled/
  unreconciled counters); PROGRESS.md + changelog in the same change-set.
  Honest bar: a live boundary exercises only what mainnet actually has
  pending — the special-case classes are provable only by deterministic
  byte-exact fixtures until mainnet schedules them.

### 9a/9b operator runbook (executed 2026-07-22)

Host `ssh snapshot` (fish shell — wrap bash syntax in `bash -lc`; every
long-lived process in a named tmux session; no bash redirects inside tmux
command strings — see CLAUDE.md). At execution time, the preserved pre-boundary store was
`/home/sol/.blockmachine/wip-509a5b1` (`bank_slot=434159999`, un-poisoned,
[2026-07-20 report](../reports/2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md)).
The fixture chain was retired under operator authorization on 2026-07-22 after
the direct continuation proved repair-rate non-viable; these commands are
historical, not paths that still exist.

1. **9a — backup FIRST (non-destructive).** Check runway, then copy the whole
   ledger dir (the 2026-07-08 fixture learning rules out `state.bin`-only
   backups):

   ```sh
   ssh snapshot "bash -lc 'df -h /home/sol; du -sh /home/sol/.blockmachine/wip-509a5b1'"
   # write /tmp/start-9a-backup.sh locally, scp it over, then:
   #   cp -a /home/sol/.blockmachine/wip-509a5b1 /home/sol/.blockmachine/fixture-434159999
   ssh snapshot 'tmux new-session -d -s backup9a "bash /tmp/start-9a-backup.sh"'
   # verify from a SEPARATE connection when the pane exits:
   ssh snapshot "bash -lc 'du -sh /home/sol/.blockmachine/fixture-434159999'"
   ```

   After 9a, `wip-509a5b1` itself becomes the first disposable working copy;
   every later attempt starts from a fresh `cp -a` of `fixture-434159999`.
2. **Build the exact candidate on-host.** Fetch branch `wip-epoch` at the
   Phase-1 commit, `cargo build -p bm --release --locked`, record the binary
   SHA-256 into `/home/sol/bins/bm-wip-epoch-<commit>` (report discipline).
3. **9b — crossing attempt (ATTENDED; doubles as the repair probe).** Launch
   on a disposable copy via a scp'd script (tmux session `epoch9b`), standard
   quiet-log env (`RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn`,
   `REPLAY_READ_CACHE_BYTES=8589934592`, `GOSSIP_HOST=152.53.86.48:8001` — or
   `:8002` + `--ingress jito --jito-bind 127.0.0.1:8001` if the Jito proxy
   runs), pointing `--ledger` at the copy so bm reopens the store and resumes
   `434159999`. Repair must fetch the `434160000` window + a few hundred
   descendants; raw descendant-harvest votes release the 52% latch and the
   oracle reconciles the boundary hash. Watch: the
   `epoch boundary will activate pending features` line, `advanced replay
   across the epoch boundary`, `bm_bankhash_matched_total` covering
   `434160000`, `bm_repair_*` effectiveness, `bm_fatal` unset. **No repair
   peer serving the window** (repair stalls with zero window progress) = the
   retention clock expired → fall back to 9c (fresh cold soak through
   manifest-seeded 1005→1006, then generated-state 1006→1007). Stop cleanly
   after boundary reconciliation; closing the lag is a non-goal. A reconciled
   mismatch poisons ONLY the copy — delete it, keep the fixture, fix, retry.
4. **9e reporting** in the same change-set as the outcome: terminal dated
   report (commit, binary SHA-256, hardware, ingress, slot range, exact
   executed/reconciled/unreconciled counters), PROGRESS.md + changelog.

### Sequencing + definition of done

Phase 1 → 9a/9b **jumped the queue** ahead of Phases 2–8 (repair-retention
clock), followed by 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9d/9e. Those stages now pass.
Full P0-6 done remains: all feature-gate exits removed except Alpenglow; live
N→N+1 exact match (passed) + generated/restored N+1→N+2/restart exact match at
the fresh cold fallback's `435456000` boundary (Backlog #34);
deterministic fixtures green for every ported class (passed).

## Historical failure mode (why it wedged live)

The 2026-07-06 S1+S2 soak ran the full length of the snapshot epoch (997) and
stalled at the first slot of epoch 998 — the first time a soak crossed a boundary.
Root cause: everything **epoch-scoped** is frozen once at `ReplayDriver::new`, so at
the boundary two independent things break:

1. **Ingest breaks first.** The leader schedule (`SlotPubkeys`) is built only for the
   snapshot epoch (`bin/bm/src/main.rs:910`, `leaders::build_from_epoch_stakes`). The
   next epoch's shreds are signed by the next epoch's leaders, so **shred sigverify
   rejects them all** (`repair sigverify_failed` climbs, nothing inserts). Replay
   can't even *see* the next epoch's blocks.

2. **The bank hash would break even if ingested.** The original line did not
   apply epoch-boundary account writes, chiefly **partitioned epoch rewards** and
   **feature activation**, so the first new-epoch slot's accounts-delta lattice
   would diverge. Rewards depend on **running capitalization** and are distributed
   by **block height** (see below); the current candidate maintains both and
   ports every Tower-era feature transition, with Alpenglow the sole exception.

`mismatched=0` at the wedge — it's a scope limit, not a divergence. The clean-halt
stopgap (`epoch_beyond_support`) is the seam this line extends: "halt at the boundary"
becomes "advance the epoch."

## The frozen state to make dynamic (backbone refactor)

`ReplayDriver` fixes all of this at construction (`lib/replay/src/driver.rs`); the
whole line is about **recomputing each at the epoch boundary**:

| field | line | how it must be recomputed at a boundary |
|---|---|---|
| `feature_set: Arc<FeatureSet>` | driver.rs:251 | `compute_active_feature_set` for the new epoch (pending features whose slot is reached activate) |
| `svm_feature_set` | :253 | derived from the above |
| `sanitize: SanitizeParams` | :256 | reserved keys + instruction-limit flags follow the feature set |
| `supported_epoch` | :266 | advance to the new epoch (the clean-halt gate becomes the advance trigger) |
| `epoch_total_stake` | :270 | total active stake for the new epoch |
| `rent` | :271 | **no-op on current mainnet** — rent collection is removed (`disable_rent_fees_collection` SIMD-0084 + `skip_rent_rewrites` active); `rent` moves only if a rent-changing feature activates (rare). See "Rent" below. |
| `epoch_stakes` (in `BankHashState`) | :195 | new epoch's `(vote → stake)` map (WS1 vote-timestamp weighting) |
| leader schedule / `SlotPubkeys` | `main.rs`, `leaders.rs` | new epoch's schedule (see stakes sourcing below) |
| `ticks_per_slot`/`hashes_per_tick` | :274-275 | constant across epochs (genesis) — no change |

The original line also lacked **two pieces of running state**. The current
candidate seeds both from the manifest (or mandatory schema-v8 `running_state`)
and updates them *every replayed slot*, not just at the boundary:

- **`capitalization`** (manifest `capitalization`) — fees burn ↓, rewards mint ↑.
  It is the multiplicand of the inflation reward
  (`validator_rewards = validator_rate × capitalization × epoch_duration_in_years`,
  agave `bank.rs:2527`), so an inexact running cap → wrong reward total → lattice
  divergence at the boundary.
- **`block_height`** (manifest `TimingSeed.block_height`) — incremented **per
  produced block**, NOT per slot (skipped slots don't advance it). Partitioned
  reward *distribution* is indexed by block height (see E2), so the spread lands on
  the wrong blocks if bm counts slots instead.

Plus the **epoch-boundary account writes** the lattice must fold: partitioned
rewards, feature-activation account writes (incl. builtin/core-BPF migration
program + programdata accounts), `EpochRewards`/`StakeHistory`/`Clock` sysvars. The
1000→1001 mismatch proved that `StakeHistory` is not optional future polish — it is
the first missing write that prevents a boundary bank hash from matching.

## 1000→1001 RCA — missing StakeHistory sysvar write

The first boundary slot whose bank hash BM computed was `432432000` (1000→1001). It
halted with a reconciled bank-hash mismatch. The single known missing write is the
`StakeHistory` sysvar account.

Agave ordering:

1. `Bank::new_from_parent` calls `process_new_epoch` at the first slot of a new epoch.
2. `process_new_epoch` calls `compute_new_epoch_caches_and_rewards`.
3. `compute_new_epoch_caches_and_rewards` calls `Stakes::calculate_activated_stake`,
   which sums effective/activating/deactivating stake across live delegations and
   returns an updated `StakeHistory`.
4. `process_new_epoch` calls `stakes_cache.activate_epoch` with that updated history.
5. `new_from_parent` then calls `update_stake_history(Some(parent.epoch()))` before
   transaction execution, storing the `StakeHistory` sysvar account.

The historical 1000→1001 line performed reward math using the old
`StakeHistory` but had no equivalent boundary write. The current candidate now
computes, stores, and lattice-folds the boundary `StakeHistory` before transaction
execution; that fix has deterministic coverage but no live exact match.

Ruled out in the run:

- Feature activations: mainnet activated zero features at `432432000`; the pending
  feature accounts observed were old inert accounts.
- E2b commission snapshot provenance: the manifest's frozen `versioned_epoch_stakes`
  source matched the intended delayed-commission inputs.
- Stake-reward distribution writes: they do not land in the boundary slot's hash.

Collateral findings for the future epoch line:

- Next-epoch shreds failed sigverify for roughly 180 s until the wedge-timeout path
  fired `advance_epoch`; epoch sigverify extension should be tip-triggered before a
  retry.
- A diverged boundary slot can be sealed and later discovered by the oracle, so fatal
  mismatch handling must not persist it as a clean checkpoint.
- Agave loads current commission accounts before storing commission rewards; BM's
  boundary commission write path must be audited byte-exact before retry.

## Stakes sourcing — the multi-epoch invariant

- **N+1 (the first boundary) is manifest-assisted.** The snapshot manifest's
  `epoch_vote_stakes: HashMap<Epoch, …>` (manifest.rs:43) carries the bank's full
  `epoch_stakes` map — **at most 5 epochs, normally keyed `[N-3 … N+1]`**
  (`MAX_LEADER_SCHEDULE_STAKES = 5`, agave `bank.rs:243`), including N+1 when
  that frozen schedule is present. agave freezes
  epoch N+1's leader-schedule stakes at the *start* of epoch N (`update_epoch_stakes`
  insert-if-absent, `bank.rs:2337`), so N+1's stakes are already present. bm just
  now builds every available current/future schedule and extends sigverify at
  boundaries. The N→N+1 leader schedule needs **no recompute**.
- **N+2 and beyond must be recomputed from accounts.** The manifest bootstraps only
  up to N+1 (one future epoch). For every subsequent boundary, bm must recompute the epoch stake
  distribution from the **stake + vote accounts it maintains in the store** (agave's
  `Stakes`/`StakeHistory` with warmup/cooldown), then build that epoch's leader
  schedule + `epoch_stakes`. This is the piece that makes it *multi*-epoch, and it
  must be byte-exact (a wrong shuffle → every shred fails sigverify).

**Invariant:** the manifest bootstraps only the first boundary; everything beyond is
recomputed from the replay-maintained accounts — so fidelity of the stakes recompute
(warmup/cooldown, effective vs activating stake) is load-bearing.

**`get_top_epoch_stakes` filtering (agave 4.1.2 `bank.rs:6082-6104`):** the
top-N filter is gated on `validator_admission_ticket` **alone**. Alpenglow only
adds the 1.6-SOL ticket amount to the minimum balance and gates the actual burn.
Phase 5 applies `clone_and_filter_for_vat` to the activated snapshot used for
rewards and generated epoch stakes while leaving the live stake cache full.

**Warmup/cooldown rate (E4):** `Delegation::stake(epoch, stake_history,
new_rate_activation_epoch)` (agave `stakes.rs:367-380`) takes a
`new_rate_activation_epoch` sourced from the `reduce_stake_warmup_cooldown` feature.
bm must thread the correct value, or effective stakes → the leader shuffle diverge.

## Rent — a non-issue on current mainnet

The frozen-state table lists `rent`, but rent is **not an epoch-boundary concern**
today. `disable_rent_fees_collection` (SIMD-0084) and `skip_rent_rewrites`
(SIMD-0183) are both active on mainnet, and the eager/partitioned rent collection
code is gone from agave 4.0.0-beta.7 (`collect_rent_eagerly` / `collect_rent_in_partition`
no longer exist). The *only* rent-derived account write is the load-time
`rent_epoch → u64::MAX` normalization for touched rent-exempt accounts
(`svm/src/account_loader.rs:335`), which bm **already gets for free** by driving
`solana-svm` directly. So `rent` is effectively constant; it moves only if a
rent-changing feature activates (handle that under E3, not as its own recompute).

## Phased plan

### E0 — Research + design (do this first)

Finish the agave epoch-crossing map (the research pass to complete in this context),
each with agave `file:line` — `Bank::new_from_parent` and callees in
`runtime/src/bank.rs`:

- **Partitioned epoch rewards** (agave `runtime/src/bank/partitioned_epoch_rewards/`):
  `begin_partitioned_rewards` (`calculation.rs:107`, called from `process_new_epoch`
  `bank.rs:1766`) / `distribute_partitioned_epoch_rewards` (`distribution.rs:45`,
  called **every block** from `new_from_parent` `bank.rs:1438`) — which accounts are
  written, over which **blocks** (not slots — block-height-indexed, see E2), the
  exact order, reward math (inflation → points → stake/vote rewards, commission), the
  `EpochRewards` sysvar lifecycle. Fully live on mainnet; the legacy single-block path
  is gone (no gate).
- **Feature activation**: `compute_active_feature_set` (`bank.rs:5858`) /
  **`compute_and_apply_new_feature_activations`** (`bank.rs:5640` — note: renamed from
  `apply_feature_activations`; the `ApplyFeatureActivationsCaller` enum no longer
  exists) — which activations write the feature account (bank-hash-affecting) +
  builtin (de)registration / core-BPF migrations
  (`apply_new_builtin_program_feature_transitions` `bank.rs:5780`, which writes
  builtin program accounts and, for migrations, removes the builtin + writes the BPF
  program & programdata accounts).
- **Stakes cache + warmup/cooldown**: `update_epoch_stakes`, `Stakes`,
  `StakeHistory`, `EpochStakes`, `leader_schedule_epoch`.
- **Rent**: RESOLVED — rent collection is removed/disabled on mainnet
  (`disable_rent_fees_collection` + `skip_rent_rewrites` active; eager/partitioned
  rent code gone). Only the SVM load-time `rent_epoch → u64::MAX` normalization
  remains, already handled by driving `solana-svm`. Not a boundary concern (see
  "Rent" above).
- **Sysvars at the boundary** (agave `update_*` from `_new_from_parent` `bank.rs:1444`):
  `StakeHistory` (`update_stake_history`, **epoch-boundary only** — early-returns if
  `epoch == parent.epoch()`, `bank.rs:2452`), `Clock` (`update_clock`, every slot;
  `epoch_start_timestamp` advances at the boundary), `EpochRewards` (created/updated/
  deactivated by rewards, E2). `EpochSchedule` is genesis-constant (never rewritten).
  `SlotHashes` is every-slot (already handled by bm).

Deliverable: a severity-ordered list (mandatory-for-bit-faithful, hardest first) vs
no-ops-on-current-mainnet, and the concrete driver frozen→dynamic refactor shape.

### E1 — Ingest across the boundary (reach the divergence) — **LANDED**

Make the wedge go away and get a *precise* signal on the hard part:

- Build the new epoch's leader schedule (N+1 from manifest; N+2+ from the stakes
  recompute stub) and **extend `SlotPubkeys`** as the frontier approaches each
  boundary, so the next epoch's shreds sigverify + ingest.
- At the boundary, recompute `feature_set` / `sanitize` / `epoch_stakes` /
  `epoch_total_stake` and advance `supported_epoch` (replace the clean-halt with an
  epoch-advance). `rent` is a no-op on current mainnet (see "Rent"). Start maintaining
  running `capitalization` + `block_height` **before** the boundary (they must already
  be exact when E2's rewards read them).
- Replay **attempts** the first new-epoch slot → the vote oracle catches the exact
  bank-hash divergence (rewards not yet applied). This isolates E2 with a real target
  instead of blind development. Fidelity discipline preserved: the oracle still halts
  on the divergence until E2 lands.

### E2 — Partitioned epoch rewards (the bank-hash-affecting core) — **LANDED**

Ported in `driver.rs` (`begin_partitioned_rewards` / `distribute_partitioned_epoch_rewards`)
+ `rewards.rs` (pure math). **Resolved a load-bearing off-by-one**: bm increments
`block_height` at *finalize* while agave increments it at `new_from_parent`
construction, so during the pre-execution `begin` hook bm's counter held the parent's
height — bm wrote `distribution_starting_block_height` one too low into the *hashed*
`EpochRewards` sysvar. Fixed by using `block_height() + 1` as the canonical current-bank
height in both `begin` and `distribute` (agave `calculation.rs:118`,
`distribution.rs:55`; `REWARD_CALCULATION_NUM_BLOCKS == 1`, `mod.rs:28`).
`delay_commission_updates` is implemented by E2b below. The later `wip-epoch`
Phase 4 ported `stake_minimum_delegation_for_rewards`; Phase 8 also applies the
same filter while reconstructing an active reward plan after restart.

> **LIVE RESULT (2026-07-08):** the guard **fired** at the first slot of epoch 999
> (`431,568,000`, `driver.rs:932`) — **`delay_commission_updates` is active at 999**, so
> the reward split would use the prior-epoch commission snapshot bm doesn't source.
> `stake_minimum_delegation_for_rewards` was correctly off (`num_partitions=304` ==
> on-chain), but the pre-soak "both inactive" reading was wrong for the boundary. bm
> halted loud, `mismatched=0`. **E2 cannot complete the 998→999 reward crossing until
> E2b (below) is ported.** This is the intended behavior — fail loud, not diverge — but
> it means the reward-math fidelity (points, inflation pool, partition hashing) is
> **not yet validated end-to-end** on a real boundary.

### E2b — `delay_commission_updates`: prior-epoch commission snapshot — **LANDED (`a429527`)**

> Steps (1)–(3) below are implemented: the per-vote-pubkey commission snapshot with the
> `snapshot → rewarded → live` fallback, the `begin_partitioned_rewards` lookup, and the
> guard replacement (the guard now fires only when the manifest lacks epoch stakes for
> the rewarded epoch). The later live boundary-hash attempt got past this guard and
> exposed the missing `StakeHistory` write instead; E2b provenance was not the observed
> divergence cause.
> The plan text is retained below as the port's specification.

`delay_commission_updates` (feature `76dHtohc2s5dR3ahJyBxs7eJJVipFkaPdih9CLgTTb4B`,
`feature-set/src/lib.rs:1369`; active mainnet epoch 999+) changes **only which vote
account's `commission_bps` splits the stake reward** between the voter (commission) and
its delegators. The reward *math* (`redeem_rewards` over `DelegatedVoteState`) still uses
the **live** vote state (`calculation.rs:507`); only the commission source moves.

**Exact agave mechanism** (`runtime/src/bank/partitioned_epoch_rewards/`):
- Read once at `calculation.rs:557` (`feature_snapshot.delay_commission_updates`), threaded
  into `redeem_delegation_rewards` (`calculation.rs:588`), branched at `calculation.rs:487`.
- **Inactive:** `commission_bps` from the **live** `distribution_epoch_vote_accounts`
  (vote account at the boundary) — `calculation.rs:498-501`.
- **Active:** `commission_bps` from a **lagged snapshot** with a 3-step fallback —
  `snapshot_epoch_vote_accounts` → `rewarded_epoch_vote_accounts` → live `vote_state`
  (`calculation.rs:487-492`).
- The snapshots are the cached epoch-stakes `VoteAccounts` maps, built in
  `Bank::get_cached_vote_accounts` (`bank.rs:1659-1681`): `snapshot_epoch_vote_accounts =
  epoch_stakes(rewarded_epoch).stakes().vote_accounts()` (= vote state at the **start of
  epoch `rewarded_epoch−1`**), `rewarded_epoch_vote_accounts = epoch_stakes(rewarded_epoch+1)`
  (= start of `rewarded_epoch`). NOT a sysvar, not recomputed — the standard `EpochStakes`
  cache carried in the snapshot manifest.
- `commission_rate_in_basis_points` selects `inflation_rewards_commission()` vs
  `commission()*100` (`calculation.rs:493-497`) — bm already gates this (`driver.rs:944`).

**Epoch indexing (999→1000):** `rewarded_epoch = 999`, `self.epoch() = 1000`, so the
commission used is `epoch_stakes(999)` = vote state at the start of **epoch 998**.

**bm port (data is already in hand):** the epoch source already retains the full vote
account per epoch — `epoch_vote_stakes: HashMap<u64, Vec<(Pubkey, u64, AccountSharedData)>>`
(`bin/bm/src/main.rs:916`), and agave's `EpochStakes.vote_accounts()` carry the full vote
account (commission included). So E2b is: (1) expose a per-vote-pubkey commission snapshot
for a given epoch from `epoch_vote_stakes` (parse `commission`/`inflation_rewards_commission`
via `VoteStateView`), with the `snapshot(rewarded_epoch) → rewarded(rewarded_epoch+1) → live`
fallback; (2) in `begin_partitioned_rewards`, when `delay_commission_updates` is active,
look up `commission_bps` from that snapshot instead of the live `vsv` (`driver.rs:994`);
(3) **replace the E2 fail-loud guard** (`driver.rs:922`) with the lookup. Keep the guard's
spirit for E4 (see below).

**Data-availability check (do first):** confirm the manifest's `epoch_vote_stakes` contains
`rewarded_epoch` (=999 for the 999→1000 crossing — the start-of-998 snapshot). Snapshots
carry a bounded window of `EpochStakes`; if `epoch_stakes(rewarded_epoch)` is absent the
fallback to `epoch_stakes(rewarded_epoch+1)` applies, and if *both* are absent E2b is
blocked pending an E4-style stakes source. For a **second** boundary crossed after
`advance_epoch` (N+2), the original manifest will NOT carry that epoch's snapshot — that is
the E4 recompute concern, not E2b.

Severity (pre-port): **blocked the 999→1000 (and every later) boundary bit-faithful
crossing**. The `a429527` port resolved the guard/provenance issue; the next live
boundary attempt then exposed the separate missing `StakeHistory` write.

Port agave's reward calculation + partitioned distribution, folding each written
account into the accounts-delta lattice (`driver.rs` `apply_writes`/`mix_slot_delta`).
This is the crux — most of the boundary's bank-hash effect. The precise mechanism
(agave `runtime/src/bank/partitioned_epoch_rewards/`):

- **First block of the new epoch** (`begin_partitioned_rewards`, `calculation.rs:107`):
  vote/commission accounts are paid **immediately** (`store_commission_accounts_partitioned`,
  `calculation.rs:271`); the **`EpochRewards` sysvar is created** with `active=true`
  (`calculation.rs:135`, `sysvar.rs:24`). Stake rewards are NOT paid yet.
- **Subsequent blocks** (`distribute_partitioned_epoch_rewards`, runs every block,
  `distribution.rs:45`): one **partition** of stake accounts per block, indexed by
  **block height** — `partition_index = block_height − distribution_starting_block_height`
  (`distribution.rs:110`), where `distribution_starting_block_height = block_height +
  REWARD_CALCULATION_NUM_BLOCKS` and that const is **1** (`mod.rs:28`). Because skipped
  slots don't advance block height, the spread lands on *produced blocks*, not
  contiguous slots — bm's running `block_height` (see backbone refactor) must be exact.
- **`num_partitions = get_reward_distribution_num_blocks`** = `div_ceil(num_rewards,
  4096)` clamped to `1..=slots_per_epoch/10` (`mod.rs:394-413`,
  `stake_account_stores_per_block = 4096`). Partition assignment is **SipHasher13
  (`EpochRewardsHasher`) seeded on `parent_blockhash`** (`epoch_rewards_hasher.rs`) —
  a bias-free modulo; must match bit-for-bit.
- **`EpochRewards` sysvar lifecycle**: created active (first block) → `distributed_rewards`
  updated each partition (`sysvar.rs:56`) → **deactivated (`active=false`), NOT removed**,
  at the end (`set_epoch_rewards_sysvar_to_inactive`, `sysvar.rs:76`). Each transition
  is a normal sysvar store the lattice must fold.
- **Reward math**: inflation `validator_rewards = validator_rate × capitalization ×
  epoch_duration_in_years` (f64, `bank.rs:2527`, truncation must match) → points
  (`calculate_reward_points_partitioned`, `calculation.rs:650`) → per-stake
  `redeem_rewards` with a **one-epoch-delayed commission in basis points**
  (`calculation.rs:476-491`). Requires the running `capitalization` and `slots_per_year`.

### E3 — Feature-activation writes + builtins — **GUARDED, NOT IMPLEMENTED**

Activating a feature writes its account (`activated_at = slot`, bank-hash-affecting,
`bank.rs:5646-5657`) and (de)registers builtins. Port
**`compute_and_apply_new_feature_activations`** (`bank.rs:5640`) faithfully. Beyond
the feature account itself, `apply_new_builtin_program_feature_transitions`
(`bank.rs:5780`) **writes builtin program accounts** and, for core-BPF migrations
(`migrate_builtin_to_core_bpf`, `bank.rs:5804`), **removes the builtin + writes the
BPF program & programdata accounts** — all bank-hash-affecting — plus precompile adds
(`add_precompile`) and feature-gated `update_rent`/inflation changes. The SVM
processor's builtin registry must be (de)registered to match, or *every subsequent
slot* diverges. Higher-risk than a single account write.

**2026-07-20 addendum — the live 1004→1005 boundary hit exactly this guard,
and the minimal E3 slice is now scoped.** The `wip @ 509a5b1` promotion soak
reached `434160000` with `mismatched=0` and the preflight refused a single
pending feature, `discard_unexpected_data_complete_shreds`
(`disCA4e…`, agave `feature-set/src/lib.rs:1394`) →
clean halt at `434159999`, RC=0, resumable checkpoint
([evidence](../reports/2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md)).
Findings against agave 4.1.2 (`Bank::compute_and_apply_new_feature_activations`,
`runtime/src/bank.rs:5586`):

- The **generic write** (bank.rs:5592-5603) — load the gate account,
  `feature.activated_at = Some(boundary_slot)`, `store_account` — applies to
  *every* activating feature and is hashed into the boundary block. This was
  the 2026-07-20 blocker; `wip-epoch` Phase 1 now applies the write before all
  other boundary actions, so behaviorally irrelevant gates no longer block
  crossing.
- `discard_unexpected_data_complete_shreds` is referenced **only** in the agave
  shred layer (`ledger/src/shred/filter.rs`, `ledger/src/blockstore.rs`) and
  appears in **none** of the special-migration paths (rent gates, inflation,
  builtin transitions, p-token replacement, bpf-stake upgrade, cost-limit
  raise). For it, the generic write is the *complete* transition.

> **2026-07-22:** the minimal allowlist slice below is SUPERSEDED by the
> `wip-epoch` full plan above — Phase 1 ports the generic write for **all**
> pending features (no allowlist needed once Phases 2–3 cover every
> special-case class); the proof path (resume `434159999`, repair-backfill,
> reconcile the live boundary) is carried forward as Phase 9a/9b.

**Minimal E3 slice (backlog #32), fail-closed for everything else:** a vetted
`NON_MIGRATION_PENDING_FEATURES` allowlist (first entry: this feature, with the
citations above) + a faithful port of the generic write, staged into the
boundary slot's overlay commit so `mix_slot_delta` folds it (lattice parent =
the pre-write gate account, via the existing non-SVM `store.get` fallback).
`advance_epoch` refuses as today if any pending feature is off-list, and
asserts that no allowlisted feature appears in a special-migration path. The
full E3 (builtin/core-BPF/precompile/rent/inflation transitions) remains
guarded and unimplemented. Proof path: resume the preserved `434159999` store,
repair-backfill, and reconcile the live boundary block exactly.

### E4 — StakeHistory + multi-epoch stakes recompute — **IMPLEMENTED CANDIDATE; NOT LIVE-MATCHED**

The candidate computes the just-ended epoch's `StakeActivationStatus`, adds it
to `StakeHistory`, stores the sysvar in the boundary slot, activates the
replay-side stake cache, and recomputes N+2+ frozen stakes and leader schedules
from maintained stake/vote accounts with the feature-selected warmup/cooldown
rate. Item 28 covers straight-through versus clean-restart determinism across two
synthetic boundaries. A live generated/restored-state boundary match remains the
acceptance gate.

### E5 — Validation — **LIVE N→N+1 PASS; GENERATED/RESTORED MATCH PENDING**

Host soak to the **998→999** boundary (2026-07-08): `mismatched=0` held across ~132k+
approach slots and through the E1 advance into epoch 999; it survived a mid-soak
Jito-proxy crash on repair-only. **The crossing then halted at the E2 guard** —
`delay_commission_updates` active at 999 (see E2b) — with `mismatched=0` (no
divergence). So E1 is live-validated. A later 1000→1001 run got past the E2b guard and
computed the first boundary hash; that run halted on the missing `StakeHistory` sysvar
write described above. The guarded successor, expanded on the former
`wip-epoch` line and now integrated in `wip`, exact-matched live 1004→1005 and
clean-reopened. Adaptive r3 exact-matched manifest-seeded 1005→1006 before its
later OOM; exact baseline `a6d0682` then exact-reconciled manifest-seeded
1006→1007 before repeating the checkpoint-pressure OOM. After integrated `wip`
passes memory stabilization, the next target is the generated/restored N+1→N+2
live match. Historical report:
`docs/reports/2026-07-08-epoch-boundary-live-soak.md` plus the 2026-07-13 core plan.

**Deterministic coverage (item 28, expanded by `wip-epoch` Phases 1–8):** the integrated
N→N+1→restart→N+2 boundary test (`bin/bm/src/boundary_test.rs`) now covers the
full offline boundary lifecycle — 32-slot epochs over a fabricated real base +
v2 stake-capture sidecar, both legs through the production `init_replay` /
`attach_epoch_source` / feed `replay_slot` seams; byte-identical bank hashes
between a straight-through run and one restarted post-boundary (partitioned
rewards ACTIVE, exercising `restore_partitioned_rewards_if_active`) and again
mid-epoch; the second crossing consumes GENERATED, artifact-restored stakes
(the 1000→1001 `StakeHistory` regression class). The final matrix adds eight
pending transition gates (generic/builtin/rent/inflation/core-BPF/SIMD-0232/
VAT/stake-minimum), V4+BLS admission + border-tie unit coverage, a sub-1-SOL
reward exclusion through the ACTIVE-reward restart, invalid-collector burn,
and a double-registered future hard fork (`LastRestartSlot` + hash stage). This closes the deterministic
gap before a live boundary attempt; it does NOT substitute for one. The
1004→1005 and manifest-seeded 1005→1006 live matches now pass, but adaptive r3
OOMed before generated/restored 1006→1007. The replacement epoch-1006 control
therefore targets generated/restored 1007→1008; unclean-restart fault injection
stays with promotion gate #2.

## Fidelity discipline

Per CLAUDE.md. Every epoch-boundary mechanism is a verbatim agave port with
`file:line` citations; the vote oracle stays the arbiter (a reconciled mismatch is
fatal); no approximate reward math or stakes shuffle. The clean-halt applies
only to missing structural boundary state or the documented Alpenglow exception
before block take; publication/integrity/reward failures and reconciled
mismatches remain fatal.

## Open risks

- **Rewards ordering + math** (E2) is the highest-risk fidelity surface: partitioned
  distribution touches many accounts across many *blocks* in a specific order, with
  f64 inflation math, a one-epoch-delayed bps commission, and SipHasher13 partition
  assignment — all of which must be bit-exact.
- **Running capitalization + block_height** (backbone): the original line did not
  track them. The candidate seeds them from the manifest or mandatory schema-v8
  `running_state` and maintains them per produced block/slot. A drift in either
  remains invisible until the rewards boundary, where it becomes a bank-hash
  mismatch; `block_height` must count produced blocks, not slots. **This bit
  the `EpochRewards` sysvar** — the `distribution_starting_block_height` off-by-one
  (bm's finalize-time increment vs agave's construction-time increment) — resolved in
  E2 (`edadabd`). Schema-v8 resumes require exact persisted running state;
  incompatible older state is refused rather than reseeded from the manifest.
- **Warmup/cooldown stakes recompute** (E4): a subtly-wrong effective-stake → wrong
  leader shuffle → total sigverify failure (loud, at least). Thread the correct
  `new_rate_activation_epoch` (from `reduce_stake_warmup_cooldown`).
- **StakeHistory sysvar write** (E4 P0): its absence caused the first
  boundary-bank-hash mismatch at 1000→1001. The guarded candidate now generates
  it before boundary-slot transaction execution and folds it through the normal
  accounts lattice path; exact live matches at 1004→1005 and manifest-seeded
  1005→1006 now validate that fix.
- **Feature activations mid-run** — **OBSERVED, not hypothetical.** At 998→999,
  `delay_commission_updates` activated and changed the reward-commission path, halting
  the crossing at the E2 guard (2026-07-08). A feature that activates at the boundary can
  change execution semantics for *all* subsequent slots — must match agave's activation
  slot exactly, and the authoritative source is the **on-store feature accounts** bm
  reconstructs (`active_feature_set` at the epoch's first slot), NOT an external
  `solana feature status` CLI read (which missed this one pre-soak). Builtin/core-BPF
  migrations also write program + programdata accounts and must (de)register in the SVM
  processor, or execution diverges thereafter.
