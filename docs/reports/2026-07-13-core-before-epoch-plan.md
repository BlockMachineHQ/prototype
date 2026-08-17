# Core before epoch: stabilize plain replay first (2026-07-13)

> **ARCHIVED DECISION EVIDENCE.** The branch instructions, ordering, gates, and
> next actions below describe the 2026-07-13 state. They are not current work or
> authorization. Current state and operator-authorized scope live only in
> [`PROGRESS.md`](../../PROGRESS.md); current behavior comes from code.
>
> **Status update (2026-07-14; plan text preserved below).** Backlog Phase 2 now
> prevents a retroactive mismatch from being published as a resumable clean
> generation and poison-refuses a bad generation that already became durable.
> Clean restart and literal-SIGKILL recovery passed the first host smoke; the full
> acceptance/fault matrix remains in [`PROGRESS.md`](../../PROGRESS.md). The
> `StakeHistory` boundary defect and proactive core halt scope are unchanged.

## Decision

Cut **`wip-core` from `wip`** and stabilize the plain confirmed-replay substrate before
starting new epoch or Yellowstone work. Do not cherry-pick from `wip-yellowstone` or
`wip-yellowstone-processed`. Those branches are learning/reference material only.

`wip-core` must prove the current replay/storage/repair substrate is solid:

- fresh cold start from wiped disk;
- catch-up to the confirmed tip;
- sustained tip hold under normal traffic spikes;
- repair-only recovery after ingress loss;
- clean Ctrl+C resume from a checkpoint;
- all landed optimizations exercised with `bm_bankhash_mismatched_total = 0`;
- the known epoch-boundary edge handled explicitly and safely.

After `wip-core` passes, choose one branch from it:

- `wip-epoch` for `StakeHistory`, E3 feature activation, E4 epoch-stake/leader
  recompute, and multi-epoch replay;
- `wip-yellowstone` for the serving/product line.

## Why this reset happened

The latest epoch run reached the 1000->1001 boundary and computed a boundary slot
bank hash for the first time. It halted fatally at slot `432432000` with a bank-hash
mismatch. The fail-loud halt was correct: BM did not drift silently.

The root cause is one missing account write: the **`StakeHistory` sysvar**.

Agave writes `StakeHistory` at every epoch boundary:

- `Bank::new_from_parent` calls `process_new_epoch`, then updates sysvars before tx
  execution (`runtime/src/bank.rs:1451-1458`).
- `process_new_epoch` computes the new epoch bundle
  (`runtime/src/bank.rs:1731-1818`).
- `compute_new_epoch_caches_and_rewards` calls `Stakes::calculate_activated_stake`
  (`runtime/src/bank.rs:1683-1728`).
- `Stakes::calculate_activated_stake` sums effective/activating/deactivating stake
  across stake delegations and adds the entry to `StakeHistory`
  (`runtime/src/stakes.rs:346-383`).
- `Bank::update_stake_history` stores the `StakeHistory` sysvar account
  (`runtime/src/bank.rs:2512-2523`).

BM only reads `StakeHistory` for reward math and never writes the boundary sysvar.
Because the bank hash is the accounts lattice over slot writes, omitting that sysvar
write is a deterministic mismatch.

## Ruled out in the 1000->1001 run

- Feature activations: mainnet activated zero features at `432432000`; observed pending
  feature accounts were old inert accounts.
- E2b commission snapshot provenance: the manifest's frozen `versioned_epoch_stakes`
  supplied the intended delayed-commission source.
- Stake-reward distribution writes: those land in later partition blocks, not in the
  boundary slot's hash.

## Collateral findings

1. **Avoidable pre-boundary stall.** Epoch-1001 shreds failed sigverify until
   `advance_epoch` fired from the 180 s wedge-timeout branch. Future epoch work should
   extend next-epoch sigverify proactively when the observed tip crosses or approaches
   the boundary.
2. **Poisoned checkpoint risk.** A slot can be sealed before the oracle later
   reconciles its bank hash from descendant votes. A fatal mismatch must not persist
   that slot as a clean checkpoint.
3. **Commission write audit needed.** Agave loads current commission accounts at
   distribution time before storing commission rewards. BM's boundary commission write
   path must be audited byte-exact before retry.

## What went right

- The bank-hash oracle caught the divergence at the first possible reconciled slot.
- The mismatch was a hard halt, not a skip or tolerance path.
- The zero-pause lessons are valuable: boundary reward calculation can be sub-second
  rather than a feed-thread full-store scan, but that work must be rebuilt fresh from
  `wip` if it is brought into `wip-epoch`.

## `wip-core` scope

Included:

- snapshot fetch/extract/reuse;
- mmap base + bounded slab/free-list delta;
- Jito and turbine ingest;
- repair;
- resident shred ring;
- vote-driven confirmed fork choice;
- SVM replay;
- bank-hash oracle;
- W1/W2/W4/S1/S2/S3/S5/D1;
- 2026-07-09 cleanup/optimization batches;
- metrics/dashboard sanity for the above.

Excluded:

- new `StakeHistory` implementation;
- E3 feature activation writes;
- E4 epoch-stake and leader-schedule recompute;
- Yellowstone stream transport;
- processed speculation;
- transaction-meta streaming.

## `wip-core` acceptance gates

1. **Build/tests:** `cargo build --workspace` and focused replay/store/shred tests pass.
2. **Fresh cold start:** wiped disk -> streamed extract -> replay -> `lag=0`,
   `mismatched=0`.
3. **Tip hold:** multi-hour soak holds or quickly recovers to `lag=0` through normal
   traffic spikes.
4. **Repair-only recovery:** kill or stop Jito ingress and prove repair carries the
   frontier forward with `mismatched=0`.
5. **Clean resume:** Ctrl+C persists a clean checkpoint; restart resumes without
   re-extracting and without replay divergence.
6. **Optimization health:** read-cache hit rate, overlay hot set, delta reuse,
   pending-free bytes, shred resident metrics, `prefetch_faults=0`, repair insert drops,
   and feed-dispatch fraction remain bounded.
7. **Epoch boundary hygiene:** core must not claim boundary success. It should halt
   before or at the known unsupported boundary without treating a mismatched boundary
   slot as a clean checkpoint.

## Future `wip-epoch` P0s

When epoch work resumes from a soaked core:

1. Port Agave `StakeHistory` boundary update and sysvar store.
2. Audit the full boundary write set: `StakeHistory`, `EpochRewards`, vote commission
   accounts, feature activation writes, builtins/core-BPF migrations, rent/inflation
   changes, `Clock`, `SlotHashes`, and Alpenglow-only writes.
3. Verify commission account writes use Agave's current-account load semantics.
4. Extend next-epoch sigverify proactively instead of waiting for a 180 s wedge.
5. Prevent fatal oracle mismatches from persisting clean checkpoints.
6. Retry a fresh live boundary only after the above are in place.

## Fresh replay audit backlog

These are not epoch features, but should remain visible during core stabilization:

- fork-choice vote harvest should count only verified descendant votes;
- tx prefilters need parity with `Bank::verify_transaction_with_serialized_message`:
  tx-v1 gate, serialized-size limit, duplicate/status-cache behavior, and account-lock
  validation;
- replay config should be checked against Agave's `limit_to_load_programs=false`;
- `TransactionProcessingCallback` epoch-stake syscalls should return real values, not
  trait defaults.

## Next action

Update context/docs on `wip-core` first. Only after that starts a fresh implementation
context for core soak hygiene and validation. No code from Yellowstone branches is
imported into `wip-core`.
