# bm — status

**The single owner of current state.** A fresh session starts here (read NOW
first). Facts live once: *status* here, *stable code-design policy* in the
[`code design rulebook`](docs/development/code-design.md),
*mechanisms/how-to-operate* in [`CLAUDE.md`](CLAUDE.md), *evidence* in
`docs/reports/`, *gaps + rationale* in the
[2026-07-13 audit](docs/reports/2026-07-13-full-implementation-audit.md), *history*
in [`docs/reports/changelog.md`](docs/reports/changelog.md). This file absorbs the
audit §7.3 roles of `docs/status/current.md` + `docs/status/branches.md`.

**Last updated:** 2026-08-02.

**The target transactional `ReplayKernel` contract is locally complete after
the final audit remediation (2026-08-02; no new live claim).** Preflight and
execution keep bank-hash, sysvar, running-state, blockhash, epoch/reward/stake,
executor, checkpoint, and output child state private while every external read
view remains at the parent. All allocation, validation, pruning, vote conversion,
checkpoint construction, statistics, metric values, and generation arithmetic
precede the all-or-nothing `ReplayState::apply_block`; metric handles resolve at
kernel construction, metric values travel in `AppliedBlock`, and ATC emits them
only after `execute_block` has returned the coherently committed child. An armed
`PreparedBlock` drop now synchronously rolls back a genuinely Ready boundary's
pending epoch and executor child before terminalizing.
Acknowledgement consumes the already-committed token after ATC's unchanged
oracle/checkpoint/publisher admission sequence and does not advance lineage.
Real-kernel apply failure, concurrent visibility, Ready-boundary abandonment,
immediate frontier equality, infallible-publication typing, fixed-width golden
output, and multi-boundary restart hashes pass. The final local gate passes all
390 workspace tests, all-target/all-feature check, strict clippy, release build,
dependency inspection, rustfmt, and diff checks. This is local deterministic
evidence only: P0-3, P0-10/live replay/reopen, memory-envelope, and promotion
gates remain open.

**The reviewed ATC lifecycle blockers are locally remediated (2026-08-02; no
new live claim).** Steady gossip shutdown is token-race-safe; discovery observes
aggregate gossip death promptly; repair bind and every fallible steady service
acquisition complete behind a private startup gate before selection/replay or
publisher execution; the warm spool slider remains live through replay open and
retires only at commit; and first required-service error/panic/premature-return
identity and source now survive through `AtcError`. First-tip cancellation is a
clean shutdown, startup metrics/shred roots outrank rollback cascades, and shred
aggregation prefers downstream fatal roots over upstream disconnect fallout.
The process-global recorder's single-use/no-in-process-retry contract is explicit.
Focused ATC/gossip/shred tests, workspace all-target/all-feature check, strict
focused clippy, rustfmt, and diff checks pass. No host/live replay, P0-10,
memory-envelope, or promotion claim advances.

**The final atomic process-composition cut is locally complete (2026-08-02; no
new live claim).** `bm-atc` now owns metrics hosting, validated resource/config
derivation, store bootstrap/reuse, snapshot-fetch/spool overlap, warm handoff,
all channels and required service hosts, typed supervision, startup rollback,
accepted-work disposition, producer-stop notification, aggregate metrics, and
ordered shred/gossip/publisher/metrics shutdown. Its public process surface is
grouped `AtcConfig`, caller-owned `ShutdownToken`, and typed `run` outcome/error;
bootstrap, spool, and steady-state state remain private. `bin/bm` is only the
allocator/CLI/tracing/signal/exit shell and has no direct selected-component
dependency. All eight former `main.rs` lifecycle tests moved to ATC owner tests;
the CLI RAM validation test moved to aggregate ATC config validation. Focused
ATC/binary tests, workspace all-target/all-feature check, strict clippy, release
build, rustfmt, dependency trees, and diff checks pass. This closes the local
Phase 10 structural gate only; no live replay/reopen, P0-10, memory-envelope, or
promotion gate advances -> [plan](docs/design/componentized-replay.md).

**The replay-lane `bm-atc` ownership cut is locally complete (2026-08-02; no new
live claim).** Replay initialization, selected-block processing, generated-epoch
publication, oracle reconciliation, checkpoint admission, acknowledgement, and
publication-service lifecycle now have one final owner in `bm-atc`; the binary
implementation and private boundary-test module are deleted. All 11 high-value
boundary contracts now exercise ATC's public controller/channel seam or live as
owner-private policy tests, and the byte-exact fixture moved to `lib/atc/tests/`.
The boundary soak also fixed short-epoch restart retention: epoch contexts and
artifacts required by the oracle's 8,192-slot window now survive independently
of the normal five execution contexts. The API exposes no compatibility alias,
test-only feature, intermediate execution-data bag, or partially initialized
controller. Locked ATC, epoch, store, binary, workspace-check, rustfmt, and diff
gates pass; the relevant shred suite passed with one known saturation-test flake
passing on focused rerun. The final process-composition cut described above
supersedes its then-open Phase 10 ownership remainder ->
[plan](docs/design/componentized-replay.md).

**Componentized replay Phases 7 and 8 are deterministically complete and their
bounded exact-host lifecycle smoke passes (2026-08-01).** Main now owns
provenance-bound public-kernel preflight, atomic five-context epoch
artifact/catalog/shred publication,
synchronous oracle reconciliation, complete checkpoint composition/admission,
and exact acknowledgement ordering. Post-publication failures are fatal; forward
restore requires every paired section; generated execution state is canonically
bound and bounded. The public production fixture crosses seven generated
boundaries and eight clean restarts with exact hashes. The local gate passes 355
workspace tests, strict check/clippy, release build, rustfmt, dashboard parse, and
diff checks. Exact `4b1a3a3` reached phase 9 twice, restored paired epoch/oracle
state, and clean-checkpointed twice with no fatal, dirty, or poison state; the
stale fixture completed no child, so live execution/reconciliation remains open.
The Phase 9 subtractive cleanup now passes its local deterministic gate; residual
lifecycle hardening follows in Phase 10 ->
[cutover evidence](docs/reports/2026-08-01-componentized-replay-phase7b8b-cutover.md),
[plan](docs/design/componentized-replay.md).

**Componentized replay Phase 9 simplification is locally complete
(2026-08-02; no new live claim).** The unreachable 4,575-line feed/coordinator
body, replay epoch/reward forwarding modules, binary leader shim, speculative
executor alias, replay byte semaphore, permit-bearing DTOs, and obsolete
capacity-one pressure machinery are deleted. The selected path now enforces one
checked pre-decode block envelope, uses the plain remaining envelope for
synchronous harvest while a child is outstanding, and treats a full stop-and-wait
link as a fatal invariant. Exact BlockRef acknowledgement, window source
retention, and kernel identity/generation checks remain; review proved those
provenance checks prevent cross-kernel block identity from being bound to another
kernel's state. The local gate passes 368 workspace tests, all-target/all-feature
check, strict clippy, release build, rustfmt, dashboard parse, and diff checks.
At that milestone Phase 10 remained open; the final local cut above supersedes
that structural remainder. Phase 6/P0-10 live replay/reopen and every promotion
gate remain open -> [plan](docs/design/componentized-replay.md).

**Componentized replay Phase 6 has passed final deterministic remediation, but is
not closed (2026-08-01; exact-candidate live execution/reconciliation pending).**
Snapshot and checkpoint roots now carry a complete Tower `BlockRef`; the
coordinator validates parent slot and
BlockId before kernel entry and persists the committed child identity. Fixed-FEC,
cluster-version-qualified identity storage spills under RAM pressure, bounds one
primary plus 11 alternate BlockIds per slot, evicts rejected versions' unshared FEC
state, reuses bounded spill extents, and retries failed recovery publication.
Known versions repair through Agave's BlockId/FEC-root request; spill exhaustion
without retained exact-version recovery authority is fatal. Selected blocks pass
a checked source/decode/deep-copy envelope before payload clone/read/decode; a
block larger than the configured maximum is a fatal selection error, not
retryable pressure, and the exact source remains retained through acknowledgement
or abandonment.
One-writer selection harvests deterministically, retries descendants after repaired
ancestry relinks, rejects stale/equal vote movement, and bounds/defers every verified
gossip vote because its bank hash is not a Tower BlockId. Review remediation also
re-anchors fresher-snapshot spool state before first selection, bounds directed
repair collection, makes rejected multi-FEC retransmission reclaim its precursors,
atomically installs replay/SVM child lineage, preserves Agave's epoch processor
lineage, bounds cache/restore metadata, validates delta locations, and supervises
selection/coordinator/vote-listener failures with fatal reasons. Process-start
SIGINT/SIGTERM, cancellable bootstrap work, typed shred/repair/tip supervision,
and selected/ack/readiness link outcomes now cover the remaining review blockers.
The exact replay-entry DTO keeps the ports surface free of concrete bm
implementations, direct `solana-svm`/program-runtime dependencies, and bm-owned
async execution; its full transitive tree includes bm-epoch's
`solana-svm-transaction` edge. The duplicate-selection/coordinator/publisher/ack/reopen production seam is
deterministic. Raw lineage harvest remains execution-unverified, so P0-2 is
explicitly open. The renewed local gate passes 328 workspace tests, focused
dependency checks, all-feature/all-target clippy `-D warnings`, rustfmt, and
`git diff --check`.
An exact `7845aac` remote binary opened an isolated schema-10 root, reached phase
5 for a bounded 30-minute Jito/repair run, clean-checkpointed, reopened the base
in 3.35 seconds, reached phase 5 again, and clean-checkpointed with no dirty or
poison marker. Its stale snapshot was about 985k slots behind; repair did not
complete the first child, so this proves startup/reopen/lifecycle behavior only.
Phase 6 and P0-10 remain open pending exact-candidate executed/reconciled live
slots and advanced clean reopen; duplicate behavior is deterministic because a
natural live duplicate cannot be scheduled ->
[final remediation](docs/reports/2026-08-01-componentized-replay-phase6-final-remediation.md),
[candidate evidence](docs/reports/2026-08-01-componentized-replay-phase6-block-identity.md),
[host smoke](docs/reports/2026-08-01-componentized-replay-phase6-host-smoke.md),
[plan](docs/design/componentized-replay.md).

The exact Phase 6 cold attempt then failed loud before store publication when its
fresh extraction exhausted the host's 341-GB runway at 62.9%. Decode propagated a
typed fatal identity-spill `ENOSPC`; no slot replayed. Session-owned partial roots
were removed with operator authorization, existing fixtures remain untouched, and
the final fresh cold gate is disk-blocked ->
[ENOSPC result](docs/reports/2026-08-01-componentized-replay-phase6-cold-enospc.md).

**Componentized replay has one public kernel path and focused ports dependency
isolation (2026-08-02).** Phase 6 converts Agave `Entry` into an exact replay-owned
DTO at the shred boundary; `solana-entry` is kernel-only, and the ports surface
excludes concrete bm implementations, direct `solana-svm`/program-runtime, and
bm-owned async runtime or execution while retaining bm-epoch's transitive
`solana-svm-transaction` edge. Typed contracts preserve exact
modification slots, complete zero-lamport poststates, unique parent-checked block
deltas, deferred signature verification, ordered successful votes, exact
rent/E+1 stakes, and the 151-entry blockhash window. Main alone drives
`ReplayKernel` preflight/execute/acknowledgement; private `execution.rs` owns block
verification and dataflow helpers. The fixed digest passes widths 1, 2, and the
auto-sized production width. The historical compatibility evidence remains linked
below; the current gate is the 368-test Phase 9 result above ->
[evidence](docs/reports/2026-07-31-componentized-replay-ports-kernel-shell.md),
[plan](docs/design/componentized-replay.md).

**Componentized replay Phase 1-A is implemented under an explicit operator
ordering override (2026-07-31; local deterministic evidence only).** After a
200-execution Phase 0 test soak passed, immutable epoch stake records, validated
contexts, the COW catalog, deterministic fingerprints, and the one 52% cutoff
helper moved verbatim from `bm-shred` into new dependency-leaf `bm-epoch`.
Focused `bm-epoch` tests pass 11/11; its normal tree contains no other bm crate,
`solana-ledger`, or direct `solana-svm` (the current full transitive tree includes
`solana-svm-transaction`); the final gate passes 266 workspace tests,
all-target check, and workspace clippy `-D warnings`. This does not satisfy
Backlog #36, authorize the remote dirty store, or advance any promotion gate ->
[evidence](docs/reports/2026-07-31-componentized-replay-phase1-epoch-leaf.md),
[plan](docs/design/componentized-replay.md).

**Componentized replay Phase 0 now has its first deterministic golden seam
(2026-07-31; characterization only).** The literal current `replay_slot` path is
captured at execution widths 1 and 2 with a fixed canonical-semantic digest over
the bank hash, decoded unsealed replay checkpoint state, successful-vote output,
and final account state; a real mixed SVM entry separately pins normalized
success, executed-rollback, and fees-only-rollback effects, writable prestates,
successful indices, loaded-account inputs, and fee/signature totals. The
isolated clean replay check was 141.80 s;
the final local gates pass 265 workspace tests, all-target check, and workspace
clippy `-D warnings`. This changes no production path and does not authorize
structural work ahead of Backlog #36 without an explicit ordering override ->
[evidence](docs/reports/2026-07-31-componentized-replay-phase0-characterization.md),
[plan](docs/design/componentized-replay.md).

**The proposed componentized replay architecture now has an explicit evolution
envelope (2026-07-31; documentation only).** One `ReplayKernel` remains a
single-lineage state machine: `execute_block` stages the complete child in
internal working state and returns `AppliedBlock` only after all-or-nothing
logical application advances both kernel and state frontiers. There is no public
`ExecutedBlock`/apply protocol in v0.1. The existing `ReplayBlock` /
`ReplayApplied` links are committed-lane-only; future fork-aware speculation is
described as bounded ephemeral sessions above the single-version store, not as
v0.1 support or a new backlog item. The Alpenglow clean halt is a typed
cross-component unsupported protocol transition rather than an epoch-only
reason. No runtime behavior, capability, checkbox, branch state, or promotion
gate changes -> [plan](docs/design/componentized-replay.md).

**`wip-core` is retired (2026-07-19).** It was a full ancestor of
`wip-spec-replay` (which carries its 4.1.1 docs head), so deleting it lost no
work. Its open stabilization gates (fresh cold start, catch-up, tip hold,
repair-only recovery, clean resume, the fault-injection matrix, and CI) now live
solely in the **Promotion gates (wip → main)** matrix below.

## Branches

| Branch | Code milestone | Agave | Role / state |
|---|---|---|---|
| `main` | `d0717ec` | 4.1.1 | Ref head `9b4eec9`. **Fast-forwarded to the prior `wip` under an explicit early-promotion override (2026-07-15)** — the full wip→main gate matrix is NOT satisfied (see below). Previous soaked baseline was `18b732d` / 4.0.0-beta.7. |
| `wip` | `a6d0682` | 4.1.2 (fork `bm-4.1.2-shred-exports @ 31086c97`) | **The full former `wip-epoch` Tower-era line is integrated; that branch/ref and worktree are retired.** Exact `a6d0682` matched 1004→1005, clean-reopened, then a fresh baseline exact-reconciled manifest-seeded 1006→1007. The latter run OOMed before its attended clean restart or generated/restored 1007→1008 target; checkpoint pressure and base-absent delta tombstones are now attributed for `wip-oom` implementation → [terminal OOM report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md), Backlog #34/#36. |
| `wip-mod` | `4b1a3a3` Phase 7B/8B cutover | 4.1.2 (fork `bm-4.1.2-shred-exports @ 31086c97`) | **Phases 7/8 complete deterministically; bounded exact-host lifecycle smoke passes.** Main owns epoch/oracle/checkpoint/ack ordering; seven generated boundaries and eight deterministic restarts are exact. The stale host fixture reached phase 9 and clean-reopened but completed no child. Transitional cleanup, Phase 6/P0-10 live replay, and final cold validation remain open → [cutover](docs/reports/2026-08-01-componentized-replay-phase7b8b-cutover.md), Backlog #11/#37. |
| `wip-mod-cleanup` | local Phase 10 process-composition candidate over `d67053c` | 4.1.2 (fork `bm-4.1.2-shred-exports @ 31086c97`) | **Final ATC process ownership passes the local test/check/clippy/release/dependency gate.** No host/live claim: Phase 6/P0-10 live evidence, memory stabilization, and all promotion gates remain open. |
| `wip-deps-upgrade` | `72d5fec` | 4.1.2 (fork `bm-4.1.2-shred-exports @ 31086c97`) | **Merged into `wip` by fast-forward; no longer a separate candidate.** Retained as the dependency-upgrade reference branch. |
| `archive/core-hardening` | `e6cfb84` | 4.1.1 | **Archived unmerged hardening reference.** Preserves the H0 design/status commit, H1a's six malformed-state regression tests, and the explicitly unvalidated H1b follow-on. No dedicated worktree; none of this work is included in `wip`. |
| `archive/spec-replayer-attempt-1` | `f30f71d` | — | **Archived attempt 1.** Preserves the full stacked prototype: confirmed-stream milestone `c2934cd` plus 19 processed-replay/StakesCache experiment commits. Reference only; do not merge wholesale; salvage list in audit §6. |
| `archive/wip-wire` (tag) | `52b23b8` | — | Salvaged lib/stream + seal_slot-tap code from retired `wip-wire`. |

## NOW

**Replay logical application now satisfies the target private-child transaction
contract locally.** `execute_block` returns only after `ReplayState`, companion
state, exact committed `BlockRef`, and generation publish together; external
`ReplayApplied` remains gated by ATC's oracle/checkpoint/publisher admission.
No protocol ordering changed and no Agave source port was required. P0-3,
P0-10/live execution/reopen, memory stabilization, and promotion remain open ->
[plan](docs/design/componentized-replay.md), Backlog #11/#34/#37.

**`wip-mod-cleanup` has completed the local Phase 10 process-composition cut.**
ATC now owns the complete process lifecycle behind typed config/shutdown/outcome/
error contracts, while the binary is the OS shell. Exact BlockRef ordering/source
retention, kernel provenance, authoritative rescans, fidelity, durability, and
the synchronous core remain unchanged. The focused tests plus workspace check,
strict clippy, release, format, dependency, and diff gates pass; no host or live
replay claim is made. Phase 6/P0-10 live evidence and memory stabilization remain ->
[rulebook](docs/development/code-design.md),
[plan](docs/design/componentized-replay.md), Backlog #19/#37.

**The Phase 7B/8B cutover passed its bounded exact-binary startup and clean-reopen
host smoke; no bm process is running (2026-08-01).** Exact `4b1a3a3` binary
`6aea2ee7…75a6` opened isolated schema-10 bank `435527447`, restored the paired
epoch/oracle checkpoint, and reached phase 9 twice under Jito ingress plus repair.
Both SIGINT exits clean-checkpointed rc=0; the second reopen took 3.260 seconds,
and no fatal flag, bounded-link failure, dirty marker, or poison marker was
observed. Executed and durable frontiers stayed at the stale bank, with oracle
state `1 computed = 0 reconciled + 1 pending`, `mismatched=0`; no child completed,
so execution, reconciliation, boundary publication, catch-up, tip-hold, and
advanced-restart gates remain open ->
[cutover + host smoke](docs/reports/2026-08-01-componentized-replay-phase7b8b-cutover.md).

The final Phase 6 cold attempt streamed a fresh snapshot
until the 341-GB disk runway exhausted at 62.9%; typed decode failure propagated
nonzero before store publication, and its session roots were removed. The prior
`wip-mod @ 7845aac` candidate passed an isolated startup and clean-reopen smoke. The
exact binary `93c0249e…609e` opened schema 10 at snapshot bank `435527447`, reached
phase 5 under Jito ingress, accepted repair responses without bounded-link drops
or a fatal metric, and clean-checkpointed after approximately 30 minutes. It then
reopened 510,576 append-vecs in 3.35 seconds, reached phase 5 again, and completed
a second clean SIGINT checkpoint. The isolated root has a 105-byte `state.bin`
and no dirty or poison marker. The live edge was about 985k slots ahead and repair
did not complete the first child, so no slot executed and no duplicate-version,
oracle, bank-hash, catch-up, tip-hold, or advanced-resume gate moved ->
[host smoke](docs/reports/2026-08-01-componentized-replay-phase6-host-smoke.md).

**Backlog #34's exact baseline cold control OOM-terminated on `ssh snapshot`
(2026-07-25); no bm process is running.** Exact binary
`/home/sol/bins/bm-wip-epoch-a6d0682`
(`b6f8df6a…17dfb7`) completed the wiped snapshot bootstrap, replayed from landed
bank slot `434804327`, and oracle-reconciled manifest-seeded 1006→1007 at
`435024000` with `mismatched=0`. It then ran about 15h46m beyond the boundary
before Linux killed it after 42h02m total at 28.00 GiB anonymous RSS plus 0.95
GiB page tables. Last synchronized accounting was exact:
`352401 computed = 352286 matched + 110 explicitly unreconciled + 5 pending`,
`mismatched=0`; fourteen later `slot replayed` lines are excluded.

The failure repeated the adaptive run's exact checkpoint geometry: last replayed
slot `435157162` was `577 = 512-slot generation threshold + 64-request flush
queue + 1` beyond durable `435156585`, and the dashboard showed
`flush_backlog=64`. The 903,063,205-byte durable state carries 20,193,083 delta
index entries, including 12,222,296 tombstones; a uniform sample projects about
9.49M tombstones whose keys are absent from the immutable base. The checkpoint
path likely holds about 3.5 GiB in the flattened index plus two serialization
buffers before it opens `state.bin.tmp`. Zone-H payload was a lag-coupled 2.00
GiB with exact slot accounting; ingest channels were shallow and loss-free.
This attributes checkpoint pressure as the immediate trigger and base-absent
tombstones as confirmed monotone retention, not every byte of process RSS →
[terminal report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).

The root `/home/sol/.blockmachine/epoch34-fresh-a6d0682` remains dirty but not
poisoned at durable `435156585`; no automatic recovery, cleanup, or restart is
authorized. P0-6 remains open because the OOM prevented the required attended
clean restart and generated/restored 1007→1008 at `435456000`. Documentation
lands on `wip`; implementation, instrumentation, tests, and soak validation land
on `wip-oom`.

**Stable engineering policy is now centralized in the normative
[`code design rulebook`](docs/development/code-design.md) (2026-07-27;
documentation only).** It defines caller-owned service lifecycle, explicit link
contracts, fidelity/failure semantics, durability, resource bounds,
observability, dependencies, safety/trust, tests, exceptions, and documentation
ownership. It changes no runtime behavior or capability disposition: existing
lifecycle migration remains Backlog #19/P0-9, and no promotion gate is advanced.

**The former `wip-epoch` Phases 1–8 and attended validation 9a/9b/9d/9e are
COMPLETE and integrated into `wip` (2026-07-22): bm has live exact
epoch-boundary matches.** Phase 1: the
generic `activated_at` feature-gate write (agave
bank.rs:5592-5603) is applied by `prepare_slot` at the boundary block,
activation-first per `process_new_epoch` (bank.rs:1749-1751), staged into the
boundary slot's lattice fold; `advance_epoch`'s blanket pending-feature
refusal was replaced by exact per-class ports (generic-write-only activations
— incl. `discard_unexpected_data_complete_shreds`, the exact gate that halted
2026-07-20 — now cross); a guard test pins 4.1.2's lack of feature-gated
precompiles; the reserved-keys
refresh is covered structurally by the boundary `derive_sanitize`. Phase 2:
rent gates (SIMD-0194 + 5× SIMD-0437, `rent_after_activations` + the boundary
`update_rent` sysvar write with capitalization delta), builtin enables (the
generic BUILTINS `enable_feature_id` loop — `add_builtin_account` synthesis,
squatter burn, capitalization delta; processor half = the existing boundary
`register_builtins` rebuild), and inflation pair handlers
(`inflation_after_activations`; the running inflation is now epoch-context
state persisted per checkpoint as the `replay_inflation_v1` section, with the
legacy-checkpoint manifest fallback exact by construction). Phase 3: the
core-BPF migration machinery (`lib/replay/src/core_bpf_migration.rs` verbatim
target/source/synthesis checks + the driver's migrate/upgrade entry points
with the REAL loader-v3 `deploy_program` merged into the global program
cache), applied generically over the BUILTINS/STATELESS migration configs
(slashing) plus p-token and stake-v5, with agave's warn/error-and-continue
failure semantics as the documented log-and-continue exception
(`bm_replay_core_bpf_migration_failed_total`). Phase 4: `filter_stake_delegations`
parity gates the reward stake set (the fatal assert is deleted) and the
SIMD-0232 fee path is ported (`deposit_to_collector` + collector resolution
from the leader-schedule epoch stakes; leaders maps carry the full
`SlotLeader`; CCC preflight gate + construction assert removed). Phase 5:
SIMD-0357 VAT selection filters the activated reward/epoch-stakes snapshot by
V4 BLS key, nonzero stake, post-activation-rent balance, and top-2000 stake
with all border ties dropped; rewards, artifacts, leader schedule, total stake,
and fork-choice weights share the result while the live cache stays full. The
1.6-SOL incinerator transfer keeps agave's `alpenglow && vat` conditional. The
VAT refusal + construction assert are removed; Alpenglow is the only remaining
feature refusal. Phase 6 preserves manifest hard-fork slots + registration
counts through pristine/resume seeds, writes LastRestartSlot only when its
greatest reached fork changes, and mixes the crossed registration count after
the lattice hash exactly as agave. The future-fork refusal is deleted. Phase 7:
the obsolete transition-class vector + duplicate Alpenglow checks are replaced
by one post-activation Alpenglow refusal covering pending and active forms;
structural clean-fail and publication/integrity fatal semantics remain. Phase
8 closes the fixture matrix and the final latent restore gate: fresh and
active-reward-reconstructed plans share the 1-SOL minimum-delegation filter;
the 0.5-SOL fixture stake remains byte-identical, a generated-epoch non-system
collector burns its fee deposit, and all eight pending gates stamp durably.
The integrated boundary test seeds one pending gate per ported class — including a stake-v5
upgrade through the real deploy path (agave's own `noop_aligned.so` test
ELF) — and proves stamps, the builtin account, the rent-sysvar rewrite, the
ProgramData rewrite + buffer deletion, and the inflation-section restore
byte-identical across two restarts, including a double-registered slot-70 hard
fork and a post-fork restart. Workspace: 262 locked tests, clippy
`-D warnings`, changed-file rustfmt, both release builds. The attended host run
preserved the clean `434159999` master fixture, then both `3686d13` (Phase 1)
and `a6d0682` (complete candidate) repair-crossed 1004→1005 and logged an exact
`bank-hash match slot=434160000`, `mismatched=0`; the complete candidate then
clean-reopened its crossed `434160052` store, restored active rewards + pending
oracle state, and matched through `434160084` before a clean `434160091`
checkpoint → [terminal report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md).
The later fresh baseline exact-reconciled manifest-seeded 1006→1007 at
`435024000` but OOMed before an attended clean restart. **Next:** land and
validate the memory-envelope fixes on `wip-oom`, then clean-restart an exact
candidate before generated/restored-state 1007→1008 at `435456000`. P0-6
remains open until the latter matches.

**The Agave 4.1.2 dependency baseline is integrated into `wip` without changing
bm source.** The live bm checkout is
`/Users/aniket/Projects/BlockMachine/prototype` on `wip`; the sole local Agave
checkout is `/Users/aniket/Projects/Solana/agave` on fork branch
`bm-4.1.2-shred-exports` at `31086c97`, tracking `bm-fork`. That commit is upstream
`v4.1.2` plus only the existing 25-line Bank-free `shred::recover` export. The
isolated dependency-upgrade and version-specific Agave worktrees were removed
after their refs were preserved. Compatible direct updates are
`tikv-jemallocator 0.6.1`, `anyhow 1.0.103`, `rand 0.9.5`, `memmap2 0.9.11`,
`bytemuck 1.25.1`, `crossbeam-channel 0.5.16`, `crossbeam-epoch 0.9.20`, and
`tar 0.4.46`; incompatible serialization/network major bumps remain out. Local
gates pass: 249 locked tests, locked all-target check, clippy `-D warnings`,
`cargo tree -d`, and default-jemalloc plus system-allocator release builds. A
standalone Agave source check was host-blocked before Rust validation by the
local arm64 `protobuf-src` native link, while the bm gates compiled the patched
`solana-ledger 4.1.2` and passed both FEC-recovery tests. This is local build/test
evidence only, not a soak or fidelity claim. Repository-wide `cargo fmt --all
--check` remains red on five unchanged baseline Rust files; the dependency update
changes no `.rs` files and `git diff --check` passes.

**The `wip` epoch-crossing promotion soak completed: clean epoch-1004 tail
replay, then a fail-closed halt at the 1004→1005 boundary — NOT a crossing.**
The timer-free `wip @ 509a5b1` cold run (binary `bm-wip-509a5b1`, SHA-256
`5245d600…0fb387`) ran 2026-07-19 15:07 → 2026-07-20 19:44 UTC (28h37m):
cold start → store build → catch-up → `lag=0` in under 27 minutes, then
tip-following for ~28 h. Replayed span `433919942..=434159999`
(240,058 slot IDs, the tail of epoch 1004): `239,570 computed = 239,523
matched/reconciled + 1 pending + 46 unreconciled`, **`mismatched=0`** among
reconciled slots, `prefetch_faults=0`, all channel-drop counters 0, 0
ERROR/panic lines — the first host-soak evidence on the 4.1.2 baseline. At
`434160000` the P0-6 preflight refused ONE pending feature activation
(`discard_unexpected_data_complete_shreds`, shred-layer-only) and clean-halted
at `434159999` with `BM_RC=0` and an un-poisoned resumable checkpoint →
[terminal report](docs/reports/2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md).
The concrete blocker it surfaced: bm had not ported the generic
`activated_at` feature-gate account write (agave bank.rs:5592-5603) that is
hashed into every boundary block. That write landed on the former `wip-epoch`
line (now integrated into `wip`), and the
2026-07-22 attended reruns exact-matched the same boundary on both Phase 1 and
the complete candidate. The historical `wip` run itself remains a clean-halt
artifact; current evidence is in the
[live-match report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md).

**The guarded epoch candidate is promoted into `wip` by fast-forward under an
explicit early-integration override.** Promotion code milestone `3bc4625`
contains the shared epoch catalog, durable stake capture/artifacts, boundary
rewards and `StakeHistory`, generated N+2+ stakes, restart restoration, all
review/parity fixes, and the integrated deterministic
N→N+1→restart→N+2 test. The promotion gate passes 249 locked workspace tests,
the locked all-target check, `-D warnings` clippy, changed-file rustfmt,
default-jemalloc and system-control release builds, metadata, and
`git diff --check`. This integration
does **not** claim a live boundary match, close P0-6, satisfy the wip→main matrix,
or transfer the separate hardening work now preserved at
`archive/core-hardening`. The fully merged
`wip-core-epoch` branch is retired after the fast-forward →
[promotion record](docs/reports/2026-07-15-epoch-wip-integration-promotion.md).

**A full 1:1 agave-4.1.1 replay parity audit completed on the epoch line;
its nine findings are fixed at `36cfeed`
([report](docs/reports/2026-07-15-replay-agave-parity-compat.md) — the
compatibility matrix, exit-path table, and pre-soak blocker list live there).**
Every mainnet-reachable boundary and per-slot mechanism audited is MATCH or
explicitly GUARDED; no mainnet-reachable divergence was found in the source
audit (the report contains no live run). Fixed: (C1) a raw harvested
vote naming a slot whose epoch is not in the stake catalog panicked the feed
thread outside its catch_unwind regions — `add_vote` now credits zero stake
and counts (`bm_forkchoice_unknown_epoch_votes_total`), agave
`heaviest_subtree_fork_choice.rs:1052,1073-1077` parity; (C2) that silent feed
death ended as a FALSE-CLEAN rc=0 exit when the daily watchdog fired — main
now supervises the feed thread and declares `bm_fatal{reason="feed_dead"}` +
nonzero; (H1) a zero-total-points boundary now produces agave's empty reward
set instead of credits-only writes + a diverging hashed `num_partitions`;
(H2) the E2b "rewarded" commission tier is keyed by the current boundary
epoch (agave bank.rs:1672-1674); (M1) four agave reward invariant asserts
ported; (M2) a corrupt frozen E2b vote account fails loud; (M3)
already-active Alpenglow/VAT/custom-commission in the snapshot epoch refuse
at driver construction instead of poisoning the store via a later mismatch;
(M4) a manifest hard fork above the snapshot slot is refused; (M5)
`lamports_per_signature != 5000` is refused. Two regression tests; workspace:
248 `--locked` tests, `-D warnings` clippy, changed-file rustfmt, release
build pass. Open non-blockers are filed below (Phase 9 items 30–31). Item 28 has
since LANDED at `3bc4625` (see below; workspace now 249 tests).

**Pre-live review fixes for the epoch candidate are integrated in `wip` (on
top of `8aa7459`).** At that milestone the candidate was live-unvalidated; the
later exact evidence is recorded in NOW. A code review
against Agave 4.1.1 found and fixed, before any live boundary attempt: (C1)
partitioned reward distribution now serializes the new stake state IN PLACE
(agave `set_state` parity, distribution.rs:219-225) instead of shrinking
canonical 200-byte stake accounts to the 197-byte payload — a guaranteed
lattice-hash divergence on the first nonempty reward partition; (C2) zero-stake
vote accounts in mainnet `versioned_epoch_stakes` no longer panic the
driver-seed/catalog equality assert (the seed now carries the same
positive-stake subset as the catalog — hash-neutral); (C3) v1 oracle
checkpoints verify against the full zero-inclusive legacy stake map threaded
from the manifest, so pre-catalog schema-v8 stores warm-resume instead of
fataling; hard `publish_epoch`/catalog failures at a SUPPORTED boundary are now
fatal (`bm_fatal{reason="epoch_advance"}`) instead of a clean rc=0 "unsupported
boundary" halt, and `advance_epoch` runs under the feed's `catch_unwind`
(`epoch_advance_panic`) so a boundary panic can no longer leave a silently dead
feed thread; the stake-capture sidecar is now **v2** with a record count +
blake3 payload checksum patched into the header and a durable rename (db-dir
fsync ordered before `bank_slot`) — v1 sidecars are refused loud (delete the
sidecar or re-extract to recover); epoch-artifact publication fsyncs the parent
directory entry, re-establishes durability of pre-existing files before they
can be checkpoint-referenced, and uses unique per-attempt temporaries cleaned
on failure. Regression tests cover each fix (data-length preservation,
zero-stake v1 restore, parseable sidecar corruption). Workspace: 241 `--locked`
tests, `-D warnings` clippy, changed-file rustfmt, and the release build pass.

**The M1–M5 review follow-ups + the stake-capture capability marker are now
fixed on top (Backlog Phase 9, items 23–28b — details there):** agave-parity
warn+drop for invalid manifest vote accounts (positive-stake frozen drops still
refuse loud — serialized-total divergence), exception candidates on every
member removal (remove-then-owner-transition restart divergence closed), a
forward checkpoint on a sidecar store without `replay_stakes_v1` is refused,
live publication prunes the active catalog, newly generated vote maps, and
checkpoint artifact refs to agave's `MAX_LEADER_SCHEDULE_STAKES = 5` window
with a skip-and-delete resume loader (startup/restored raw-map normalization is
the non-blocking Backlog #31 follow-up), the SVM stake context is keyed by
agave's unconditional `epoch + 1` read, and `stake-capture.capable`
disambiguates a lost sidecar (hard error) from a genuine pre-capture legacy
store (clean downgrade). Five new regression tests; workspace: 246 tests,
`-D warnings` clippy, changed-file rustfmt, and the release build pass.
**Item 28 LANDED at `3bc4625`**: the integrated deterministic
N→N+1→restart→N+2 boundary test passes — byte-identical per-slot bank hashes
between a straight-through run and a twice-restarted run (post-boundary with
partitioned rewards ACTIVE, and mid-epoch), driven through the production
`init_replay` + `attach_epoch_source` + feed `replay_slot` seams against a
fabricated real base + v2 sidecar, with generated epoch-3/4 artifacts published,
epoch 3 restored across both restart legs, and epoch 4 left durable for a future
restart (Backlog #28). Retention arithmetic and catalog
pruning have separate unit coverage; this two-boundary test does not exercise
more than five generated epochs. The
deterministic gap gating an attended live boundary attempt (phase D) is
closed; the attempt itself remains attended-only.

**The pre-boundary soak on the `ssh snapshot` host runs binary `8d197ba`
(`4ac1974d…c046692`), code-identical to launch-time source `8e65c93`, not to
current code milestone `3bc4625`.** The item-28 production-seam extraction is
locally verified and intended to be behavior-preserving, but it has no exact-code
host run. Phase A passed and the first cold process reached tip hold; phase-B
warm resume ×2 and therefore the ordered phase-C/D acceptance sequence remain
incomplete. The soak has four phases. (A) **Fresh cold start**: wipe
`<ledger>/extracted/db` (the existing store's pre-v2 sidecar is now refused by
design — optionally confirm that loud refusal first), fresh
download/extract, then verify `db/stake-capture.bin` (v2) + a
`db/stake-capture.capable` marker exist, the stake cache restores
(`manifest replay stake cache restored` with nonzero counts), and catch-up
reaches `lag=0` with `mismatched=0`. (B) **Warm resume ×2**: clean Ctrl+C
(rc=0, no dirty marker), restart, verify the resume takes the
`replay_stakes_v1` + epoch-artifact sections (the new sidecar-without-section
refusal must NOT fire) and replay continues. (C) **Tip hold ≥ 6 h**:
`bm_bankhash_mismatched_total=0`, `bm_fatal` unset (incl. the
`epoch_advance`/`epoch_advance_panic`/`feed_dead` reasons), `*_dropped_total`
flat, `shred_prefetch_faults=0`, stable RSS (8 GiB read-cache override);
`bm_forkchoice_unknown_epoch_votes_total` is expected to stay near zero — a
sustained climb means garbage vote slots are entering the harvest. A tip-hold
sample from the first cold process (2026-07-15; before phase-B warm resumes)
measured bm replaying each slot
median **+0.203 s** after local receipt of the WSS optimistic-confirmation event
with 100 % bare-slot coverage and a 74 %-idle executor — confirmation-gate-bound,
not ingest- or execution-bound
([evidence](docs/reports/2026-07-15-wss-confirmed-lag-smoke.md)). The active
2026-07-17 host artifact has no automatic runtime watchdog; any future bounded
run requires explicit operator authorization. Every operator-requested restart
still lacks a status cache (P0-3) — see the parity report's pre-soak blocker
list. (D)
**Boundary window — ATTENDED only**: compute the next epoch boundary slot
(`(epoch+1) * 432000`) from `bm_tip_slot` and schedule presence; the feed may
clean-halt before block take on an unsupported preflight, cross on a supported
path, or halt fatally nonzero on publication/integrity/reward failure or panic;
a reconciled mismatch is fatal and store-poisoning. Item 28 (the integrated deterministic boundary
test) landed at `3bc4625`, so phase D is no longer gated on it. A terminal
dated report remains required with commit/hardware/ingress/slot ranges plus
executed/reconciled/unreconciled counters (promotion-gate 9 discipline).

**The complete Tower-era multi-epoch candidate through `a6d0682` is integrated
in `wip` and has exact-matched live manifest-seeded boundaries.** The candidate restores Agave's
live stakes cache from the manifest plus extraction-time `stake-capture.bin`,
tracks only sparse owner-transition exceptions in each checkpoint, writes the
boundary `StakeHistory`, uses distinct bank-E and SVM-E+1 frozen contexts, and
generates N+2+ stake/leader artifacts from the activated cache. Generated
artifacts are content-addressed, fsynced before publication, and referenced by
the same slot checkpoint; active partitioned rewards rebuild from the durable
`EpochRewards` sysvar after restart. Tip, verified votes, fork choice, oracle,
SVM callbacks, and shred sigverify all consume the shared epoch catalog.

**The integrated `wip` baseline is fail-closed with the former `wip-epoch`
feature support now included.** The feed attempts a
boundary only for its selected produced child. Missing preflight state/context
or post-activation Alpenglow clean-halts before block take; already-active
Alpenglow refuses at construction. Publication/integrity failures, a missing
E+1 context after publication, and unsupported reward inputs are fatal. The
latest recorded deterministic workspace gate is 262 locked tests plus clippy
`-D warnings` and both release builds. Fresh live N→N+1 exact-hash runs pass
through manifest-seeded 1006→1007;
the subsequent N+1→N+2 generated/restored-stakes run remains the acceptance
gate. Do not describe P0-6 as fixed before that second boundary evidence.

**`main` was fast-forwarded to `wip`/`wip-core` (code `d0717ec`, 4.1.1) on
2026-07-15 under an explicit operator override — NOT by satisfying the
wip→main gate matrix.** At that override, gates #3 and #4 had partial evidence,
#6 and #7 passed, and #9's reporting format was exercised; #1, #2, #5, #8, and
#10 remained open. `main` is consequently no longer a fully-gated
baseline; treat the open gates as the outstanding work before it can be called
one again. The evidence backing the override is the cold-soak report below.

**Safe-core cleanup is promoted through `wip-core` into `wip` by fast-forward.**
Promotion source `b862741` carries implementation/host artifact `d0717ec`, based
on `f877924`. All 192 workspace tests pass, as do the locked workspace all-target
check, workspace clippy with `-D warnings`, default-jemalloc release build,
system-control release build, dashboard JSON parse, and `git diff --check`.
This integration promotion does not authorize `main`.

**The bounded default-jemalloc host gate passed.** Exact artifact `d0717ec`
(`e4ffaf36…374b15`) warm-resumed the schema-v8 store at `432779977`, replayed
2,520 slots with zero reconciled mismatches, drops, prefetch faults, or fatal
flags, crossed four 512-slot periodic generations, and process-only Ctrl+C
clean-checkpointed at `432782497` with `rc=0` and no dirty marker. A second run
strictly reopened that newly written checkpoint in 6.046 seconds, restored three
pending oracle records, replayed through `432782673`, and again clean-exited
`rc=0`. Pre-stop accounting was exact (`73,693 computed = 73,663 matched + 27
explicitly unreconciled + 3 pending`), removed metrics were absent, and captured
`MemAvailable` stayed at or above about 22.5 GiB with no swap. This was bounded
warm-resume evidence → [report](docs/reports/2026-07-14-safe-core-cleanup-soak.md).

**The same artifact now has cold-bootstrap + multi-hour tip-hold evidence.** On a
**wiped disk** it cold-started with zero RPC, streamed a ~117 GB mainnet snapshot
from a gossip-discovered peer (peer-speed retry churn 08:02→15:26, good peer then
extract+256-shard base index by 16:19, `bank_slot=432886663`, epoch 1002,
bank-hash self-check PASSED), handed off `5,378` spool-seed slots, caught up from a
397-slot backlog to the live tip, and **held the tip for ~7 h** at lag 1 /
~2.47 slots/s (== cluster) with `frontier_stall≈0`. Across the entire 27 MB log:
`mismatched=0`, `prefetch_faults=0`, `buffered_slots_dropped=0`, zero fatal/ERROR.
A `timeout --signal=INT 8h` cap cleanly SIGINT-stopped it at `432949369` (`rc=124`
= scheduled clean stop, checkpoint persisted, no dirty marker). Exact accounting:
`62,697 computed = 62,680 matched/reconciled + 16 unreconciled + 1 pending`,
`cluster_only=0`. Epoch 1002 throughout (no boundary crossing); the snapshot is
trusted not verified (P0-5). This advances the `main` matrix on cold start,
multi-hour hold, and reporting only — not the fault, repair-only, epoch, or CI
gates → [report](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md).

**The runtime surface is reduced to selected production paths.** Replay now uses
only the entry-granularity continuous-dataflow scheduler. Cross-slot prep, the
BSP executor, tx-DAG measurement, their environment selectors, schedule-level
metric, and prep metrics are deleted. `prepare_slot` and its timing remain part
of normal per-slot replay; the entry-DAG critical path, DAG-calc timing, and
harvest timing remain observable. Bounded harvest and DAG-stat workers remain
default behavior and automatically fall back inline on spawn failure, queue
saturation, or disconnect. `bm-wire` and its protobuf/codegen dependency surface
are removed; Backlog #22 remains open for its other metrics-bind, CLI-validation,
and dead-knob work.

**Completion liveness and required-state invariants are tighter, without closing
P0-9 or the promotion gates.** Decode is now the sole owner of the completion
sender, so an unexpected decode/completion-channel exit while replay is running
sets `bm_fatal{reason="completion_channel_disconnected"}` and shuts down
nonzero; orderly shutdown remains nonfatal. Spool hand-off thread panics now
propagate instead of silently dropping the seed. Persisted manifests and complete
schema-v8 checkpoints are mandatory; resume requires the exact
block-height-derived blockhash window and verifies its first 150 hashes against
the persisted RecentBlockhashes sysvar. Malformed positive-stake vote accounts
and stake overflow are errors, invalid blockhash-queue/tip-stake inputs fail loud,
empty replay blocks cannot seal, and repair request redundancy/nonces preserve
their nonzero/unique invariants. Other stage panics and early exits are not yet
fully supervised, so P0-9, P0-7, and the full fault/promotion matrices remain
open.

**Obsolete source lines are retired.** `wip-core-norpc`, `wip-norpc`,
`wip-replay-seal`, `wip-replay-seal-core-rebase`, `wip-safe-core-cleanup`, and
the local pre-rebase backup were deleted without archive tags after their
selected work reached `wip`; their dedicated worktrees were removed. Historical
commit IDs and local convenience refs may remain in the evidence trail. The
separate hardening line is preserved locally and on `origin` as
`archive/core-hardening @ e6cfb84`: H1a is regression-tested, the H1b follow-on
is explicitly unvalidated, and its dedicated worktree is removed. It is not
part of the epoch promotion.
The stacked Yellowstone/processed-replayer prototype is preserved as the single
`archive/spec-replayer-attempt-1` branch; its two former active refs are retired.
It remains reference/salvage material, not an integration candidate.

**The replay-seal candidate is promoted through `wip-core` into `wip` by
fast-forward.** Promotion base `5b526e4` carries tested implementation `36bcc0d`:
T0/T1, bounded harvest+DAG workers default-on, T4 config parity, prune-safe vote
re-harvest, completed-slot immutability, and default jemalloc. The host gates and
exact qualifications remain in the linked reports. This is a core integration
promotion, not satisfaction of the `wip` to `main` matrix.

**Agave-parity jemalloc remains bm's selected default process allocator.** The
binary uses `tikv-jemallocator 0.6.0` with Agave's
`unprefixed_malloc_on_supported_platforms` feature so linked native allocations
use the same heap, and logs the effective allocator at startup. A reproducible
system-allocator control remains available through `--no-default-features`.
Both configurations pass `cargo check -p bm --all-targets`, all 14 `bm` tests,
release builds, and startup/link smoke. Exact commit `36bcc0d`, binary SHA-256
`d044779e…57517`, ran two Nuremberg/Jito catch-up checks with zero mismatches,
fatal flags, drops, faults, cache evictions, swap, or observed memory pressure.
At report capture no bm process was running. The run did not compare against the
system allocator, so it is safety evidence only, not an allocator-benefit claim.
The default is retained by decision; allocator A/B is no longer required or
pending for this cleanup.

**Final cross-slot prep check was NO-GO; the path is now removed locally.** On
the same jemalloc
artifact, prep-16 sustained 4.637 slots/s versus prep-0 at 3.834, but its slots
carried 18% less summed SVM work and its SVM-work/wall-second rate was 1% lower.
It consumed 195 ms/slot of prep-worker elapsed time at a 71.2% hit rate while
discarding 244 prepared slots in the aligned window. Anonymous RSS and memory
headroom were equivalent. Prep-16 executed 3,491 slots with exact computed/
matched deltas, restored the prior run's valid dirty generation, and then
clean-checkpointed at `432779977` with `rc=0` and no dirty marker. Combined with
the earlier depth-16 A-B-A no-uplift result, this closes the experiment in favor
of deleting prep → [report](docs/reports/2026-07-14-jemalloc-prep16-final.md).

**Backlog Phase 2 implementation + host fault smoke are complete** (items 6–8;
Phase-3 item 10 folded in because it shares the oracle path). The smoke proved a
512-slot-distance periodic generation, observed rollback from executed
`432671619` to durable `432671279`, pending-oracle restore, clean 3.17s reopen,
rc=0 shutdown, and literal `kill -9` recovery at durable `432671914` in 3.71s
([report](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md)).

The continuing Phase-2 Jito run later confirmation-stalled at `432690360`: the
child was on disk but remained at zero subtree stake for over 26 minutes while
4.8k completed slots buffered and lag widened past 11.4k. It still reported
19,577 reconciled matches, zero mismatches, three explicit unreconciled age-outs,
1,725 promotions, and zero prefetch faults. Preserve that as liveness evidence,
not a catch-up or promotion pass; a recurrence blocks the integration merge.

**Zero-RPC bootstrap merged into `wip-core`** — the spool leader schedule comes
from the manifest captured mid-stream, the live tip from the gossip vote-tip
proxy (adopted by phase 5 at hand-off); `lib/rpc` + `shred-probe` + `fork-probe`
are deleted. The combined build `ee9b2b2` PASSED the basic integration soak on
the host (`142d1ff0…74bc39`): zero-RPC cold network fetch, manifest map installed
mid-stream (`epochs=[1001, 1002]`), catch-up to `lag=0` pacing the cluster with
`frontier_stall≈0`, `mismatched=0`, clean Ctrl+C (`rc=0`, checkpoint persisted,
no dirty marker) at slot `432714812`, and a warm resume that reused the store,
restored the pending oracle state, and continued without divergence
([report](docs/reports/2026-07-14-core-norpc-integration-soak.md)). The full
wip→main promotion matrix (multi-hour hold, repair-only recovery, the
persistence-step/Nth-write fault matrix, CI suite) still remains.

**Historical 2026-07-14 behavior: verified gossip votes supplemented the
fork-choice gate; launch smoke and a
~2.5 h tip hold completed.**
Phase 5 drains CRDS votes at agave's 100 ms cadence, sanitizes the simple-vote
shape, fully verifies transaction signatures, requires the supported replay
epoch's authorized voter to be a signer, and feeds only votes in
`(root, root+128]` into fork choice. Unsupported-epoch/far-ahead votes are
dropped + counted so they cannot be weighted with stale epoch stakes or poison
`latest_vote` during catch-up;
the existing descendant-block harvest remains the catch-up source. The tip proxy
also samples at 100 ms (was 5 s), and the idle feed rechecks the gate every 100 ms
so asynchronous confirmation does not wait for another `SlotComplete`. Unit +
workspace tests pass. Host `b5ea3ca` warm-resumed at reconciled frontier
`432735704`, caught lag `271→0`, then entered tip hold; the launch evidence is in
the immutable [smoke report](docs/reports/2026-07-14-verified-gossip-vote-smoke.md).

**Final aligned `vote-soak` sample: 2026-07-14 01:33:43 UTC, ~2.5 h running,
Nuremberg 12-vCPU AMD EPYC 9645, Jito loopback.** Replay was at `432757884`, lag
1, at 2.486 slots/s. Listener accounting was exact: `15,317,227 drained =
14,363,585 applied + 812,873 out-of-window + 130,607 unauthorized + 10,162
unsupported-epoch + 0 sigverify-failed + 0 parse-failed`. Hash accounting was
exact: `49,267 computed = 49,242 reconciled/matched + 22 explicitly
aged-unreconciled + 3 pending`, `cluster_only=0`; the persisted mismatch counter
remained zero throughout the observed `b5ea3ca` range beginning at `432735705`
(among oracle-reconciled slots on that build, hardware, and ingress; P0-1).
Repair insert drops, shred overflow, and prefetch faults were zero, with no fatal
flag. The tmux-wide stop also killed the launcher and left a dirty marker, so the
stop is classified unclean; replay-seal A1 restored durable `432757721` plus the
three pending oracle records, then clean-checkpointed. This narrows but does not
close P0-2. Evidence and the handoff are recorded in the
[A-B-A report](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md).

**Grafana dashboard v17 is a readable graph-first catch-up/replay console.**
The headline and time-aligned frontier/rate graphs remain, and the operational hero
is now nine large time-series panels with at most six related lines each, two panels
per row, table legends showing last + mean, and separate right axes for mixed units.
It covers catch-up/gate state, workload shape, replay costs and bottleneck ratios,
shred spill, repair effectiveness, back-pressure, exact-hash Fidelity, and durable
storage pressure without the unreadable dense multi-stat grids from v14. The stage
timeline retains scrape, prefilter, sigverify, decode, optional repair,
verified-vote, and replay-feed heartbeat lanes.

**`wip-core` was fast-forwarded into `wip` as an explicit early-integration
override.** The verified-vote run ended healthy after ~2.5 h, but the unchecked
validation gates below remain unchecked. This is not a complete core-soak pass
and does not authorize promotion to `main`.

**T-line T0/T1 host A/B completed on pre-rebase build `e884be4`.** The
`core-norpc` soak was clean-stopped (rc=0, slot `432717879`) and the seal build
clean-resumed the same store (oracle state carried over, ~295-slot gap caught up
in ~280 s, `mismatched=0`). T1 confirmed (finalize ~3.3× down), T2 measured
NO-GO (tx-DAG ceiling only ~5–6% above entry-DAG), T3 promoted — numbers in
`docs/design/replay-seal-throughput.md` "Host A/B (2026-07-14)". The host later
returned to the `wip-core` `vote-soak`; only one bm consumes the Jito loopback at
a time.

**T3 + the first T4 rider are rebased onto current `wip`; both discovered
candidate blockers are fixed and the bounded host gate PASSED.** T3 keeps exact
ALT/lock work after the real child `prepare_slot` and moves only state-independent
deshred/static sanitize/block verify ahead; descendant vote parsing and DAG
measurement moved to bounded workers with inline A/B/fallback paths. The audit
found that `set_root` could prune a disconnected slot's vote weight while the
harvester retained its dedup marker, preventing re-application after repair
relinked the slot. Candidate `57a62d0` now retains dedup only for slots that
survive in the rooted fork-choice tree; the regression covers prune → relink →
vote re-application while proving connected descendants stay deduplicated.
The follow-up review found that T3 could `peek_entries`, then execute a stale
snapshot after the completed slot accepted semantic data mutations. Candidate
`656b90a` ports Agave's established-`last_index` and first-LAST
versus received-height guards plus data/code index bounds before any RAM/disk/FEC
mutation, compares exact `consumed == last_index + 1` completion in `u64`, and
ignores coding/recovery output after completion. Resident, recovery-of-LAST,
malformed-overshoot/index, and spilled-slot regressions prove a peeked complete
slot remains immutable until consumption for admitted shreds. This does not add
Agave's duplicate proof/dead-slot machinery. The 2026-08-01 Phase 6 candidate now
adds block identity and alternate-version handling, with P0-10 closure still
pending review as recorded above.
Changed-file rustfmt, `cargo check --workspace --all-targets --locked`, 14 `bm`
tests, 82 `bm-replay` tests, 42 `bm-shred` tests, and the release build pass.
Workspace-wide fmt remains baseline-red on pre-existing core/source drift.
Host A-B-A on exact code `656b90a`: default T3 sustained 4.117 slots/s versus
inline controls at 4.175/4.156, while its summed account-load callback elapsed
time was 36% above the control mean. T3 removed 13.57 ms/slot of take+harvest
feed work and cleared 1.5x observed cluster rate, but did not prove net
throughput uplift or sustained 5 slots/s.
Every run had exact computed/matched deltas, zero mismatches/fatal/drops/faults,
repair-gap recovery, and clean `rc=0` exits. A2 took 113 s to honor shutdown,
reproducing the known deep-burst exit-latency blocker. Merge into `wip` was not
performed by that run and occurred later →
[report](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md).

**Historical T3 worker split selected harvest+DAG workers and disabled prep.** A follow-up A-HD-A on exact
host code `656b90a` disabled prep throughout, pinned ten replay threads and an
8-GiB read-cache override, and changed only harvest+DAG inline versus their
bounded workers. Over aligned 317-second windows after at least 750 warm-up
slots, HD8 sustained 4.230 slots/s versus 3.868/3.760 controls; changing slot
shape prevents attributing the full +10.9%, but entries/s (+6.2%) and
transactions/s (+8.1%) remained directionally positive as alternative
throughput units, not execution-cost normalization. The result supported keeping
both workers; the later final prep check rejected the opt-in, and local safe-core
cleanup removes prep entirely.
Cache evictions were zero and full-capture Linux `MemAvailable` stayed at or
above 20.44 GiB; the 8-GiB tuning override caused no observed memory pressure on
Nuremberg but was not compared against 4 GiB, so the portable default remains 4
GiB. All runs had exact vote accounting,
zero mismatches/fatal/drops/faults, clean `rc=0` checkpoints, and no dirty marker.
The selected-default worktree passes changed-file rustfmt, workspace all-target
check, `bm-replay` 82/82, `bm` 14/14, and the release build. Host `bm` is
intentionally stopped; Jito and `core-monitor` remain. Sustained 5 slots/s
remains unproven →
[split report](docs/reports/2026-07-14-replay-seal-hd8-ab.md).

## Backlog (living)

Seeded from [audit §9](docs/reports/2026-07-13-full-implementation-audit.md)
(the frozen rationale) on 2026-07-13; **owned here since**. Ordered so nothing
later invalidates earlier soak evidence. Checked items roll into the
[changelog](docs/reports/changelog.md) with the completing commit/report.

**Phase 1 — contain immediate hazards**
- [x] 1. `--shreds-dir` guard: marker file + dedicated child dir + protected-path refusal (P0-8)
- [x] 2. Proactive explicit epoch halt before any boundary attempt (P0-6; plan gate 7)
- [x] 3. Reject forward checkpoints lacking `running_state`; bump checkpoint schema (P0-6)
- [x] 4. Correct the §7.1 docs + code comments before any new soak claim (`97fa368`/`df5a155`/`b141d26`)
- [x] 5. Emit mismatch counter at reconciliation time + `bm_fatal{reason}`; flush terminal counters on feed exit

**Phase 2 — trustworthy frontiers**
- [x] 6. Executed / oracle-reconciled / durable frontiers; pending hashes/tallies survive root advance + restart; explicit 8192-slot retention counter; mismatch blocks persistence and poison-refuses an already-durable bad generation (P0-1 containment)
- [x] 7. Crash contract: preallocated durable dirty/poison marker + periodic COW generations; generation-referenced Locs cannot reuse/unlink; valid unclean reopen resumes the last generation, invalid dirty state rebuilds from base, clean corruption fails closed (P0-4)
- [x] 8. Transactional `commit_slot` (reserve/write-all then publish-all); flush/persist errors → nonzero exit; lifecycle + open-store flocks; checksummed identity-bound schema-v8 envelope; bounded flush queue

**Phase 3 — vote + canonical-chain inputs**
- [ ] 9. Only verified/executed votes into fork choice (P0-2; verified gossip votes are now bounded/deferred and non-authoritative because they lack a Tower BlockId mapping, but raw execution-unverified descendant-block harvest remains the catch-up input)
- [x] 10. Filter oracle votes by execution success (Agave `find_and_send_votes` parity; retained dataflow path)
- [ ] 11. Block identity (slot + Tower last-data-shred Merkle root) through snapshot/checkpoint seed, identity-qualified FEC/window completion, exact-version fork choice, version-directed repair, checked replay envelope, exact acknowledgement, and prune (P0-10; final deterministic production seam and focused dependency gates pass, not closed pending exact-candidate executed/reconciled live slots and advanced clean reopen)
- [ ] 12. Rename the gate's output (duplicate-confirmed-style latch, not `confirmed`)

**Phase 4 — transaction admission (P0-3)**
- [ ] 13. Preserve/restore/maintain/checkpoint the snapshot status cache
- [ ] 14. `AlreadyProcessed`, same-batch dup-hash, lock limits, v1 gate
- [ ] 15. `limit_to_load_programs=false` (**landed + host-exercised on `wip`**) and real epoch-stake callbacks (**landed deterministically with the epoch candidate**); port block cost limits (F2, unblocked) and real account-modification slots
- [x] 16. Fail-loud guards for every known-unported active-feature path — all Tower-era paths are ported; Alpenglow is refused at construction and boundary preflight

**Phase 5 — snapshot trust (P0-5)**
- [ ] 17. Verify hashes/inventory/lattice/capitalization before publishing `bank_slot`; quorum pair selection; sanitization; atomic generation-dir promotion

**Phase 6 — liveness (P0-7, P0-9, §3.4)**
- [x] 18. Authoritative complete-block readiness from identity-qualified window rescans; capacity-one notifications are coalescing wakeups only, so notification loss cannot strand a block
- [x] 19. Stage supervision: required-service panic/error/premature-return is process-fatal; SIGINT/SIGTERM registers at process start against the caller-owned token; ATC owns process resources, service hosting, startup rollback, accepted-work shutdown, producer-stop notification, and ordered shred/gossip/publisher/metrics drain. The automatic runtime watchdog remains removed; any future bounded run requires explicit operator authorization (P0-9; local deterministic closure, no host/live claim)
- [ ] 20. Repair discovery cursor; account all ring/FEC/channel memory; retryable spill/promote/take; handoff root reconciliation. Prune-safe vote re-harvest (`57a62d0`) + completed-slot immutability are landed on `wip`

**Phase 7 — gates + hygiene (§3.7)**
- [ ] 21. CI: pinned toolchain, fmt/clippy/-D warnings, `--locked` tests, release builds, dep-duplication allowlist, container build
- [ ] 22. Drop or realign `bm-wire`; loopback-default metrics bind; CLI validation; delete dead knobs. `bm-wire`, replay experiment selectors, and several unused knobs are removed on `wip`; the metrics-bind/CLI/remaining-knob work keeps this item open

**Phase 8** — write the remaining audit §7.3 documents (fidelity matrix,
persistence architecture, snapshot-trust design, validation runbook, 1000→1001
run report) and run the §10 gates.

**Phase 9 — epoch integration follow-ups (items 23–29, 28b, and the former
`wip-epoch` items 32–33 landed and are integrated in `wip`; items 30–31 remain
non-blocking integration follow-ups; items 34–37 are active)**
- [x] 23. M1: invalid manifest vote accounts now warn+drop at the single
  manifest-parse boundary (agave `deserialize_accounts_hash_map` parity,
  vote_account.rs:504-549) for both live and frozen maps; a FROZEN drop that
  carries stake still refuses loud (agave keeps that weight in its serialized
  epoch total, which bm recomputes — dropping it would silently shift the 52%
  denominators) (`lib/snapshot/src/manifest.rs`)
- [x] 24. M2: every removal of a current cache member (zero-lamport AND
  malformed same-owner replacement) records an exception candidate, so
  remove-then-owner-transition histories are carried as checkpoint overrides
  and restart membership matches live (`lib/replay/src/stakes.rs`)
- [x] 25. M3: a forward checkpoint on a sidecar-carrying store that lacks the
  `replay_stakes_v1` section is refused as stripped/corrupt (a capture-capable
  build always writes it; a pre-capture build cannot open a v2 sidecar store)
- [x] 26. M4: live publication prunes the active catalog, newly generated
  vote-stake map, and checkpoint artifact refs to agave's
  `MAX_LEADER_SCHEDULE_STAKES = 5` window (bank.rs:243, 2399-2407); the resume
  loader skips-and-deletes refs below the bound so pruning cannot wedge an
  unclean restart (`lib/atc/src/epoch.rs`, `lib/epoch/src/lib.rs`).
  Startup/restored raw-map normalization is tracked separately in item 31
- [x] 27. M5: the SVM stake context is now keyed by agave's unconditional
  `epoch + 1` read (bank.rs:5277-5284) at construction and at every boundary;
  generation stays keyed by `get_leader_schedule_epoch` exactly as agave
  populates the map, and a schedule where the two diverge fails loud
  (`lib/replay/src/driver.rs`)
- [x] 28. Integrated deterministic N→N+1→restart→N+2 boundary test
  (`3bc4625`, since migrated to the public-kernel production orchestration):
  synthetic 32-slot epochs, real fabricated base + v2 sidecar + constructed
  `ManifestSeed`; both legs run production initialization and selected-block
  orchestration; asserts byte-identical bank hashes straight-through vs
  restarted (rewards-Active restart + mid-epoch restart), StakeHistory
  growth, nonzero boundary rewards + full distribution, and generated
  epoch-artifact publish/restore (`bin/bm/src/boundary_test.rs`)
- [x] 28b. Capability marker: extraction durably writes
  `stake-capture.capable` beside the sidecar; a marker without its sidecar is
  a lost-sidecar hard error, marker+sidecar absent is the explicit legacy
  intra-epoch downgrade (`lib/snapshot/src/stake_capture.rs`)
- [x] 29. 2026-07-15 parity-audit fixes C1–C2/H1–H2/M1–M5 (`36cfeed`):
  unknown-epoch harvest vote zero-stake gate + counter, feed-thread
  supervision (`feed_dead`), zero-points empty reward set, E2b current-epoch
  tier keying, four ported reward asserts, loud corrupt-snapshot-account
  panic, construction-time active-feature refusal, future-hard-fork +
  non-5000-fee manifest refusals
  ([report](docs/reports/2026-07-15-replay-agave-parity-compat.md))
- [ ] 30. Prune `bh.leaders` (fee-recipient slot→leader map) below the
  fork-choice root at each boundary rotation — unbounded today, ~17 MB
  resident per crossed epoch (memory-only; parity report L-1)
- [ ] 31. Normalize epoch-stake retention to Agave's rolling five-context
  window across startup, publication, checkpoint, and restart; use one
  prunable authoritative source map, make catalog publish+prune atomic, and
  add >5-epoch restart coverage. Today valid replay inputs remain correct and
  growth is bounded, but a mature restart can retain roughly 9–14 raw epoch
  maps and expose more than five catalog contexts until the next boundary
  publication (memory/state-shape parity housekeeping, not a known bank-hash
  blocker)
- [x] 32. **`wip-epoch` Phase 1 + 9a/9b (time-critical; supersedes the
  original allowlist slice).** The **Phase-1 code half is LANDED 2026-07-22
  on `wip-epoch`**: the generic boundary feature-activation write for ALL
  pending features (agave `Bank::compute_and_apply_new_feature_activations`,
  bank.rs:5592-5603, applied by `prepare_slot` activation-first per
  process_new_epoch bank.rs:1749-1751, staged into the boundary slot's
  lattice fold; reserved-keys refresh covered by the boundary
  `derive_sanitize`), the temporary per-class preflight (superseded by Phase
  7's single Alpenglow check after every Tower-era class landed), and the
  builtin/precompile rebase guard, plus the
  `boundary_test.rs` pending-feature fixture (crossed + stamped +
  restart-deterministic; 252 locked workspace tests). **9a/9b PASSED
  2026-07-22:** the schema-aware master fixture preserves independent mutable
  state, repair recovered the old window, and Phase 1 exact-matched
  `434160000` before a clean checkpoint →
  [report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [x] 33. **`wip-epoch` Phases 2–8 — remove the remaining feature exit
  gates** (plan + agave `file:line` citations in
  `docs/design/epoch-boundary-replay.md` "`wip-epoch`" section). **Phase 2
  LANDED 2026-07-22**: rent gates (SIMD-0194 + 5× SIMD-0437 sysvar writes),
  builtin enables (generic BUILTINS loop, zk-token / zk-elgamal), and
  inflation-pair handlers (+ the `replay_inflation_v1` checkpoint section),
  each fixture-covered in the integrated boundary test. **Phase 3 LANDED
  2026-07-22**: core-BPF migration machinery (slashing / p-token / stake-v5,
  verbatim checks + real loader-v3 deploy into the program cache, agave's
  log-and-continue failure semantics as the documented fidelity exception +
  `bm_replay_core_bpf_migration_failed_total`), stake-v5 fixture-covered
  through the real deploy path. **Phase 4 LANDED 2026-07-22**: `filter_stake_delegations` parity (fatal
  assert deleted) + the SIMD-0232 custom-commission fee path
  (`deposit_to_collector`/`check_collector_account` verbatim, per-epoch lazy
  collector resolution, SlotLeader plumbing, CCC gates removed,
  fixture-covered incl. a generated epoch). **Phase 5 LANDED 2026-07-22**:
  SIMD-0357 VAT filtering feeds rewards + frozen epoch stakes (BLS/balance/
  nonzero/top-2000 with border ties dropped) while the live cache stays full;
  the dual-gated burn is ported, VAT gates removed, and focused + integrated
  restart coverage passes. **Phase 6 LANDED 2026-07-22**: manifest HardForks
  persist into pristine/resume replay; LastRestartSlot updates on change;
  registration counts mix once into the fork bank hash; the future-fork
  refusal is removed and fixture-covered across restart. **Phase 7 LANDED
  2026-07-22**: preflight is structural gates + one post-activation Alpenglow
  check; obsolete classifier/duplicate checks removed; clean/fatal semantics
  and precompile rebase guard retained. **Phase 8 LANDED 2026-07-22**: the
  eight-gate fixture covers every planned transition class, active-reward
  restart applies the minimum-delegation filter, invalid SIMD-0232 deposits
  burn, VAT/tie behavior and hard-fork mixing are pinned. **9d/9e PASSED
  2026-07-22:** complete candidate `a6d0682` independently exact-matched the
  same live boundary, clean-reopened across it, restored active rewards +
  pending oracle state, and continued exact matching →
  [report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [ ] 34. **Close P0-6's generated/restored live half after memory
  stabilization.** The exact baseline fresh control oracle-reconciled
  manifest-seeded 1006→1007 at `435024000` with `mismatched=0` but OOMed before
  its attended clean restart. No bm process is running; its root remains dirty
  but not poisoned at durable `435156585`, and this status authorizes no
  restart. After `wip-oom` passes the memory gates, clean-restart an exact
  candidate and ride through generated/restored-state 1007→1008 at `435456000`.
  Require that boundary + descendants to exact-match using bm-generated N+2
  stake, leader, reward, and artifact state. Report exact counters under gate-9
  discipline; deterministic N→N+1→restart→N+2 coverage and manifest-seeded
  boundary matches do not replace this live evidence →
  [terminal control report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
- [ ] 35. **Decide the stashed adaptive snapshot-bootstrap candidate.** Its
  implementation, tests, design, and associated status edits are preserved in
  `stash@{0}` (`wip: adaptive snapshot bootstrap`) and are not active in the
  baseline control. The corrected artifact completed a wiped full+incremental
  bootstrap and exact-matched its manifest-seeded boundary, but it later failed
  the terminal soak by OOM and two prefetch faults. Exact baseline `a6d0682`
  subsequently reproduced the OOM at the same `durable + 577` checkpoint
  position, so adaptive bootstrap is not established as the cause. Do not land
  it without a current code review and clean validation evidence →
  [adaptive report](docs/reports/2026-07-23-adaptive-bootstrap-r3-boundary-match-oom.md),
  [baseline report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
- [ ] 36. **Establish a stable 32-GiB memory envelope on `wip-oom`.** Two runs
  were kernel OOM-killed near the same total charge: adaptive r3 at 27.90 GiB
  anonymous RSS + 1.12 GiB PTEs, then exact baseline `a6d0682` at 28.00 GiB +
  0.95 GiB. Both ended exactly `577 = 512 checkpoint interval + 64 flush queue
  + 1` slot IDs beyond their last durable generation; the baseline dashboard
  independently showed `flush_backlog=64`. Its 903-MB state carries 20.19M
  delta-index entries, including 12.22M tombstones; sampled evidence projects
  about 9.49M base-absent tombstones. Implement on `wip-oom`: checkpoint-stage
  and all-memory telemetry, exact snapshot preallocation, direct-to-temp
  envelope serialization, crash-safe base-absent tombstone removal, and
  conservative cache/queue sizing. Then prove repeated >=903-MB-equivalent
  generations, >=2,400-slot lag recovery, an epoch crossing, clean restart,
  and >=48 h with a stable final-12-h memory slope. No watchdog or automatic
  restart without explicit operator authorization →
  [attribution + acceptance](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md).
- [x] 37. **Componentize replay behind replay-owned ports.** Make `bm-replay` a
  generic selected-block kernel with ports-only and kernel compile surfaces;
  implement its logical account-state contract in `bm-store`, extract the
  synchronous transaction engine into `bm-svm`, move shared epoch stake/cache/
  leader/artifact ownership into dependency-leaf `bm-epoch`, and extract the
  bank-hash validation frontier into `bm-oracle`. Replace concrete shred imports
  with a one-block, checked-envelope `ReplayBlock` + `ReplayApplied` channel pair; keep
  only logical state and transaction execution behind static replay-owned traits;
  keep epoch/oracle/kernel orchestration as concrete synchronous calls and epoch
  data as immutable snapshots. Independently scheduled selection/acknowledgement
  and coalescing byte-bounded generation publication use hosted channels. The
  final top-of-DAG `bm-atc` control plane owns cross-component ordering,
  persistence policy, pools, threads, service supervision, and ordered shutdown;
  `bin/bm` becomes the OS/CLI/signal shell. Durable epoch publication is the
  first clean ATC cut; no temporary adapters, parts bags, or dual path were
  introduced.
  Focused store/shred/SVM/epoch/oracle builds must exclude unrelated bm
  implementations. Migrate through golden comparisons and delete all temporary
  adapters before cutover. **Phase 0 characterization foundation added
  2026-07-31:** fixed canonical-semantic selected-block digest at execution
  widths 1 and 2 plus direct mixed SVM normalized-effect coverage; broader
  terminal, adverse completion-order, nonempty-vote, oracle, and seal fixtures
  remain. **Phase 1-A implemented 2026-07-31 under an explicit operator ordering
  override:** new dependency-leaf `bm-epoch` owns immutable stake records,
  contexts/catalog/fingerprints, and the shared duplicate cutoff; 11 focused and
  266 workspace tests pass, and its focused tree excludes every bm crate,
  `solana-ledger`, and `solana-svm`. **Ports/Phase 2 compatibility added the same
  day:** ports-only replay excluded all concrete implementations and the live
  feed plus harness shared one private kernel operation. **Phase 6 review candidate
  2026-08-01:** exact block/ack DTOs, identity-qualified completion/selection,
  bounded verified-vote and capacity-one stop-and-wait links, immutable repair
  views, and authoritative rescans replace replay's shred coupling; focused
  adverse-path tests initially passed; follow-up review found correctness and
  resource gaps that are now remediated with renewed local gates passing. The exact
  replay-entry DTO now keeps `solana-entry` and its runtime support out of the
  focused ports tree. Phases 7/8 then moved epoch/oracle/persistence ordering into
  main and passed the deterministic cutover plus an exact-binary phase-9 startup
  and clean-reopen smoke. The isolated stale fixture executed no child because its
  snapshot was about one million slots behind. Phase 6 remains open pending
  executed/reconciled live slots and duplicate-version evidence. Phase 9 has
  deleted transitional adapters and passed its local gate. **Phase 10 locally
  complete 2026-08-02:** final process composition, resources, service hosts,
  rollback, supervision, accepted-work disposition, and ordered shutdown moved
  atomically into `bm-atc`; the binary is the OS shell. No compatibility alias,
  parts bag, dual path, or public partial runtime state was introduced. This is a
  local structural closure only; Phase 6/P0-10 live evidence remains open, and
  Backlog #36 remains open ->
  [plan](docs/design/componentized-replay.md),
  [Phase 0 evidence](docs/reports/2026-07-31-componentized-replay-phase0-characterization.md),
  [Phase 1-A evidence](docs/reports/2026-07-31-componentized-replay-phase1-epoch-leaf.md),
  [ports/kernel evidence](docs/reports/2026-07-31-componentized-replay-ports-kernel-shell.md),
  [Phase 6 candidate evidence](docs/reports/2026-08-01-componentized-replay-phase6-block-identity.md),
  [Phase 6 host smoke](docs/reports/2026-08-01-componentized-replay-phase6-host-smoke.md),
  [Phase 7B/8B cutover](docs/reports/2026-08-01-componentized-replay-phase7b8b-cutover.md).

## Promotion gates (wip → main)

From [audit §10](docs/reports/2026-07-13-full-implementation-audit.md) — the
core line entered `wip` under the explicit early-integration override recorded
above, not by satisfying this matrix. Since the `wip-core` branch was retired
(2026-07-19), this matrix is the sole owner of the open core-stabilization gates
(fresh cold start, catch-up, tip hold, repair-only recovery, clean resume, the
fault-injection matrix, and CI).

**`wip` was fast-forwarded into `main` on 2026-07-15 under an explicit
operator override, with this matrix NOT satisfied.** Gates #3 and #4 have
partial evidence; #6, #7, and #9 pass; and the former `wip-epoch` exact-boundary
code is now integrated in `wip`. Gates #1–#5, #8, and #10 remain open. `main` is
therefore no longer a fully-gated baseline until those close. The matrix below
is retained as the true bar:

- [ ] 1. Deterministic suite green (every audit §8 highest-value test, in CI)
- [ ] 2. Fault-injection matrix green (SIGKILL at every persistence step; Nth-write failures; stage panics → nonzero exit)
- [ ] 3. Fresh cold start (wiped disk) → verified snapshot build → catch-up → `lag=0` — cold start + catch-up (to lag 1) demonstrated 2026-07-15, but the snapshot is **trusted, not verified** (P0-5), so this stays unchecked → [cold-soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)
- [ ] 4. Multi-hour tip hold through traffic spikes — ~7 h stall-free tip hold observed 2026-07-15 (single run, no injected spikes) → [cold-soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)
- [ ] 5. Repair-only recovery after ingress loss on the exact candidate (the historical ~103k-slot repair-only result predates it)
- [x] 6. Clean Ctrl+C resume + literal SIGKILL recovery passed: 3.17–3.71s store reopen, bounded suffix replay, pending oracle state intact ([smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [x] 7. Spill/promotion path exercised in `phase2-soak`: 1,725 promotions, 72 MB overflow, `prefetch_faults=0` at the 2026-07-13 18:26 UTC sample ([smoke report addendum](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))
- [ ] 8. Epoch-boundary hygiene: supported boundaries reconcile exactly; missing structural state or Alpenglow halts before block take with an explicit reason and no poisoned checkpoint — the clean-halt half was live-demonstrated 2026-07-20; integrated `wip` code exact-matched 1004→1005 with a clean post-boundary resume on 2026-07-22, then manifest-seeded 1006→1007 on 2026-07-25 ([live-match report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md), [fresh-control report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)); the box stays unchecked pending a clean restart and generated/restored-state 1007→1008 match
- [x] 9. Reporting: exact commit/binary/hardware/ingress/slot range + executed / oracle-reconciled / unreconciled-dropped counters (not just `mismatched=0`) is exercised on integrated `wip` code by the baseline cold-control report (`352401 = 352286 + 110 + 5`, with 14 post-sample replay lines explicitly excluded) → [terminal report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)
- [ ] 10. Docs updated in the same change-set (this file + fidelity matrix)

## Known-broken (P0 register)

One line each; full detail in [audit §2](docs/reports/2026-07-13-full-implementation-audit.md).

| # | Defect |
|---|---|
| P0-1 | **CONTAINED, coverage still bounded:** execution/seal can precede exact reconciliation, but computed hashes are no longer replay-root-pruned; pending state survives restart, 8192-slot age-outs are explicit/counted, and retroactive mismatch blocks/poisons persistence. `mismatched=0` remains reconciled-slots-only. |
| P0-2 | **OPEN:** the 100 ms gossip stream full-sigverifies votes and checks the epoch-authorized signer, but selection now only bounds/defers them because their bank hash does not identify a Tower BlockId. They do not weight a version. Descendant-block harvest still counts raw, execution-unverified txs through containing-block lineage as the catch-up path. The oracle counts only successfully executed votes. |
| P0-3 | No status cache (discarded at unpack); `AlreadyProcessed`/lock/v1/cost checks missing |
| P0-4 | **IMPLEMENTED + host-smoked:** transactional slot commit + schema-v8 checksummed COW generations + dirty/poison contract + lifecycle/open-store locks; clean + literal-SIGKILL smoke passed, but the exhaustive persistence-step/Nth-write fault matrix remains |
| P0-5 | Snapshot download + manifest trusted, not verified |
| P0-6 | **FULL TOWER-ERA CODE INTEGRATED IN `wip`; MANIFEST-SEEDED N→N+1 LIVE-VALIDATED; GENERATED/RESTORED BOUNDARY OPEN:** code milestone `a6d0682` writes `StakeHistory`, rotates one shared epoch catalog, supplies E+1 SVM callbacks, generates/persists N+2+, restores active rewards/cache state, ports every Tower-era transition class through VAT/SIMD-0232/core-BPF, and handles LastRestartSlot + hard-fork mixing. It exact-matched 1004→1005 and clean-reopened; the fresh baseline later exact-reconciled manifest-seeded 1006→1007 at `435024000` but OOMed before its attended clean restart ([first report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md), [latest report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)). After `wip-oom` memory stabilization, an exact candidate must clean-restart and exact-match generated/restored 1007→1008 at `435456000`. Missing structural state or Alpenglow still clean-halts before block take; integrity/publication/reward failures remain fatal. |
| P0-7 | **FIXED 2026-08-01:** completion delivery is a capacity-one coalescing wakeup only; selection authoritatively rescans identity-qualified complete blocks every 100 ms and at startup |
| P0-8 | **FIXED 2026-07-13** (Backlog #1): `open` deletes only its marked `window/` child; root/`$HOME`/unmarked dirs refused |
| P0-9 | **FIXED LOCALLY 2026-08-02:** process-start signals and caller cancellation cover bootstrap through shutdown; ATC hosts and supervises required metrics, gossip, shred, repair, tip, selection, replay, vote-listener, and publisher services with transactional startup rollback, accepted-work disposition, producer-stop notification, and ordered drain. The promotion fault-injection matrix remains independently open. |
| P0-10 | **FINAL DETERMINISTIC REMEDIATION PASSES; NOT CLOSED:** Tower last-data-shred Merkle roots and chained parent IDs flow through snapshot/checkpoint seed, fixed-FEC completion, exact-version fork choice, BlockId/FEC-root directed repair, bounded/reclaimed identity spill, fatal no-authority spill exhaustion and checked oversized-block refusal, acknowledgement, prune, and clean reopen. The production duplicate seam and current 368-test local gate pass; closure awaits exact-candidate executed/reconciled live slots and advanced clean reopen. |

P1s: `limit_to_load_programs=false` is landed + host-exercised on `wip`;
F2 block cost limits remain unported (unblocked, non-hash), and real epoch-stake
SVM callbacks are integrated and N→N+1 live-validated on `wip`;
the generated-state N+1→N+2 boundary remains. All tracked in the Backlog above.

## Landed capabilities

Narratives + validation detail: [changelog](docs/reports/changelog.md) and the
linked reports. Every `mismatched=0` claim = among oracle-reconciled slots (P0-1).

| Capability | Validated by | Design doc |
|---|---|---|
| Streaming snapshot bootstrap (pure-pipe extract + freshest incremental; ~40 min cold-start) | [2026-06-29](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md) | `fast-catchup-bootstrap.md`, `continuous-spool-to-tip.md` |
| mmap account store: immutable base + jump-table `narrow` fix | [2026-07-03 RCA](docs/reports/2026-07-03-base-index-jump-table-account-loss.md) | `bm-accounts-store.md` |
| Bounded slab/free-list delta (capacity plateau, 98.8% reuse) | [2026-07-03](docs/reports/2026-07-03-jito-cold-start-bounded-delta.md), [2026-07-04](docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md) | `bounded-slab-delta.md` |
| TVU substrate + leader schedule from frozen stakes | soaks | CLAUDE.md layout, audit §3.4 caveats |
| Frontier-anchored resident shred ring | [2026-07-05](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) | `frontier-anchored-shred-ring.md` |
| Steady-state repair (decoupled; repair-only carried ~103k slots) | [2026-07-05](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) | — |
| Identity-qualified block completion + one-writer selection (review candidate only; not P0-10 closure) | [2026-08-01](docs/reports/2026-08-01-componentized-replay-phase6-block-identity.md) | `componentized-replay.md` |
| Vote-driven fork choice (52% subtree latch; P0-2 caveat) | soaks | `vote-driven-fork-choice.md` |
| Lattice bank hash + free vote oracle (P0-1 caveat) | [2026-06-20](docs/reports/2026-06-20-parallel-spool-soak.md) + all soaks | — |
| SVM replay throughput: W1/W2/W4 (~3.45 slots/s) | [agave-parity-throughput](docs/design/agave-parity-throughput.md) | `agave-parity-throughput.md`, `multicore-replay.md` |
| Execute path S1+S2+S3+S5+F3 (PoH/tick verify, handler-thread commit) | [2026-07-05 soak](docs/reports/2026-07-05-wip-replay-s1-s2-soak.md) | `wip-replay-execute-path.md` |
| Replay-seal T0/T1 + bounded harvest/DAG workers + T4 config parity | [corrected A-B-A](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md), [worker split](docs/reports/2026-07-14-replay-seal-hd8-ab.md) | `replay-seal-throughput.md` |
| D1 parent capture at load (`6e3a901`; unit-tested, NOT separately host-soaked) | — | `wip-replay-execute-path.md` |
| Resumable replay (~9 s clean baseline) + schema-v8 periodic COW/oracle crash recovery (3.17–4.22s store reopen smoke) | [2026-06-29 baseline](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md), [2026-07-13 fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) | `resumable-replay-checkpoint.md` |
| Guarded multi-epoch replay integrated in `wip`: `StakeHistory`, shared stake consumers, N+2+ generation, restart restoration; consecutive manifest-seeded live N→N+1 exact matches, generated/restored match still open | [2026-07-22 live match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md), [2026-07-23 r3](docs/reports/2026-07-23-adaptive-bootstrap-r3-boundary-match-oom.md), [2026-07-25 baseline](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md), item 28 (`3bc4625`) | `epoch-boundary-replay.md` |
| agave 4.1.1 migration (~20.5 h / 178 k-slot soak) | [2026-07-09](docs/reports/2026-07-09-agave-4.1-jito-soak.md) | `agave-4.1-migration.md` |
| Jito ingress + metrics endpoint (the snapshot-free `fork-probe` was later retired with `lib/rpc`) | [2026-06-27](docs/reports/2026-06-27-jito-ingress-catchup.md) | — |

## Deferred / follow-up

Detailed plans and validation targets live in the linked docs.

- **S4 cross-slot prep — RETIRED** — two depth-16 checks found no causal net
  uplift after workload normalization; the final run spent 195 ms/slot in the
  worker at a 71.2% hit rate while SVM-work/wall-second was 1% below prep-off.
  The local safe-core cleanup deletes the prep path, selector, and metrics.
  Bounded harvest+DAG workers, prune-safe vote re-harvest, and completed-slot
  immutability remain independently of prep →
  [final report](docs/reports/2026-07-14-jemalloc-prep16-final.md).
- **Tower-era epoch support integrated and live N→N+1 validated in `wip`:**
  guarded Tower-era crossing, `StakeHistory`, shared stake consumers,
  restartable stake/reward state, and N+2+ generation have deterministic
  coverage; 1004→1005 exact-matched live and clean-reopened, and the fresh
  baseline exact-reconciled manifest-seeded 1006→1007 before its OOM. After
  `wip-oom` memory stabilization, an exact candidate must clean-restart and
  exact-match generated/restored-state 1007→1008; Alpenglow remains explicitly
  unsupported →
  `docs/design/epoch-boundary-replay.md` +
  [core-before-epoch plan](docs/reports/2026-07-13-core-before-epoch-plan.md).
- **Future Yellowstone serving line** (cut fresh after core/replayer gates):
  Yellowstone-surface egress over the `seal_slot` tap (seal precedes exact
  reconciliation, so verified output must gate each slot on an exact match or
  maintain a separate contiguous verified frontier; the highest-match gauge is
  not a release watermark). Attempt 1 is preserved at
  `archive/spec-replayer-attempt-1` → `docs/design/bm-stream-egress.md` (surface
  superseded; mechanisms inherited).
- **Upstream a `Bank`-free FEC `recover` to anza** → retire the agave fork.
- **Shred-derived tip metric** (today: gossip-vote stake-weighted proxy).

## History

[`docs/reports/changelog.md`](docs/reports/changelog.md) — newest-first trail;
deep evidence in the per-event reports.

## Out of scope

No voting, no turbine retransmit, no shred blockstore, no snapshot production,
and no gRPC server or current wire/protobuf crate.
