# bm v0.1 status

This file is the single owner of current product/runtime state, D1 validation
gates, known risks, and exact operator authorization. Agent policy and source
routing live in `CLAUDE.md`; runtime mechanisms live in Rust code. Immutable
runtime evidence lives in `docs/reports/`, indexed by
`docs/reports/changelog.md`.

**Last updated:** 2026-08-17.

## Branches

| Branch | Role | State |
|---|---|---|
| `v0.1` | Maintained integration line | Reconstructed from the complete Tower-era epoch implementation, schema-v9 store fixes, and schema-v10 clean-shutdown persistence. Local Cargo gates pass; D1 runtime acceptance remains open. |
| `main`, `wip`, `wip-fast`, `wip-frontier`, `wip-next`, `ops/*` | Historical/reference lines | Untouched. No branch was reset, deleted, renamed, or rewritten during the v0.1 reconstruction. |

New work branches from `v0.1` and merges back only after its own acceptance.
The next planned feature lines are deterministic snapshot-peer selection and
the bm Agave 4.2 migration.

## Authorized Now

This section records operator permission, not technical state. The priority
queue, acceptance gates, reports, design plans, and unchecked boxes below are
candidate work and desired outcomes; they are **not authorization** to implement,
modify D1, transfer data, start or signal a process, change a firewall, or run a
test or soak. The standing read-only authorization below is independent of those
items.

**Standing D1 authorization:** read-only access is allowed by default. This
includes SSH to `bm-eu-d1` and bounded, non-mutating inspection of files, logs,
configuration, process status, and machine state. It does not authorize reading
secrets, transferring snapshots or other material data, consuming material
disk/network/CPU time, starting a test or soak, changing a process or firewall,
or opening/reusing runtime state.

Any command or action that intentionally modifies D1, writes D1 state, or changes
a process, network, firewall, package, service, or runtime data path requires
explicit operator approval in the current session before execution. A backlog
item, unchecked gate, report, historical command, or prior-session approval does
not supply that approval.

**Completed 2026-08-17:** local repository split moving infrastructure authority
out of this repository.

- **Allowed scope:** removal of the moved Nix, host, A1 dashboard, Alloy, SOPS,
  encrypted-secret, and infrastructure-report files; product/D1 documentation
  and cross-repository link updates.
- **Allowed validation:** local read-only searches, link checks, and Git
  diff/status.
- **D1 and remote actions:** none.
- **Dependencies and prerequisites:** the separately owned `bm-infra` repository;
  no product dependency changed.
- **Excluded and not performed:** Rust behavior changes, D1 access or commands,
  backlog implementation, acceptance completion, branch promotion, commits, and
  pushes.

Approval for D1 writes or other state-changing work must name the outcome, exact
branch/revision, allowed files/subsystems, commands or scripts, input and snapshot
sources, duration/resource bounds, validation evidence, exclusions, and stop
conditions. Authorization for one action does not imply another.

## Now

The v0.1 code line has three explicit runtime milestones:

- `a6d0682`: complete Tower-era epoch implementation through Phase 8.
- `5070c13`: schema v9 preserves modification slots, removes base-absent
  tombstones, and streams checksummed generations.
- `33d5a6c`: schema v10 removes periodic generations and persists one reusable
  checkpoint only after an authorized clean shutdown.

The v0.1 runtime product tree is byte-identical to historical schema-v10
implementation `fda733e` across `Cargo.toml`, `Cargo.lock`, `bin/`, `lib/`, and
the bm Grafana dashboard. Frontier-cache, snapshot-cache, later snapshot
inventory, and repair/FEC experiments are not included.

Schema v10 deliberately has a smaller durability contract: a clean shutdown
can resume from `state.bin`; any crash, fatal exit, mismatch, interrupted final
publication, dirty store, or old schema requires a fresh network snapshot.

D1's temporary unattended `v0.1 @ d47a663` network-bootstrap probe terminated
fatal at 2026-08-16 18:26:54 UTC after 2h56m, status 1 with no signal. It replayed
through `439693171`, then selected finalized child `439693172` and failed because
a transaction's address lookup table was absent or inactive. Terminal accounting
closed as `23354 computed = 21746 matched + 1 explicitly aged out + 1607 pending`,
with zero mismatches among reconciled slots. bm correctly refused checkpoint
authorization and retained `delta/dirty`; **that D1 store must not be reopened or
reused**. This recurs after unresolved missing-ALT incidents on the historical
main line; the older broad frozen-sysvar cause is already fixed. See the
[terminal report](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md) and the
earlier [live throughput analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md).

## D1 Machine and Dependencies

- D1 is the operator-managed Debian host `bm-eu-d1`; `snapshot` is a historical
  SSH alias only and is not current authority.
- Current report evidence describes 12 vCPU, 31 GiB RAM, and no swap. The machine
  summary owns provenance and caveats: [`docs/machines/bm-eu-d1.md`](docs/machines/bm-eu-d1.md).
- The repository-owned host surface is the firewall source
  [`ops/d1/nftables.conf`](ops/d1/nftables.conf). Applying it is a D1 action and
  requires exact authorization here.
- Snapshot and shred/telemetry inputs are external dependencies. A1 and F1 are
  documented only as external interface contracts under `docs/machines/external/`;
  bm-infra owns their implementation and readiness.
- Jito announced ShredStream shutdown for 2026-09-05. Any authorization for a
  later run must name an available ingress source; historical availability is not
  sufficient.

## Priority Fix Queue

This is the candidate implementation order, not standing authorization. Failures
observed in host runs rank ahead of audit-only risks. If an observed-failure RCA
identifies an audit item as causal, report the scope expansion and request
operator authorization before moving it forward.

### Priority 0 - before another unattended run

1. [ ] **Classify and fix the recurrent missing/inactive-ALT fatal.** Permanently
   record slot/entry/transaction/signature/table context, physical absence versus
   inactivity, tier presence, ALT metadata, and ALT-program transaction outcomes;
   add create/extend/deactivate/close + hot-to-delta regression coverage; then
   reproduce from a fresh snapshot and exact-rerun the identified failure chain.
   Evidence: [D1 terminal report](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md).
2. [ ] **Diagnose the observed zero-subtree-stake confirmation stall.** Explain
   why child `438454330` retained zero stake for 12,040 seconds, preserve the
   accepted/rejected vote-weight trail, and close any causal P0-2 canonical-vote
   gap without claiming raw-vote causality before it is proved. Evidence:
   [schema-v10 terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md).
3. [ ] **Make the 32-GiB stall envelope safe.** Bound protected Zone-H memory
   during an indefinite confirmation stall and prove spill/promotion recovery
   without OOM, prefetch faults, or block starvation. The observed failure filled
   all 8,192 resident slots; removing periodic checkpoints did not fix this
   mechanism. Evidence:
   [schema-v10 terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md).
4. [ ] **Classify the observed invalid-entry fatal and close P0-10 block/FEC
   identity.** Preserve enough shred/recovery identity to determine whether
   conflicting variants produced the D1 completed slot; independently carry
   canonical block/Merkle/FEC identity through receive, recovery, completion,
   repair, fork choice, and take, deterministically reject conflicts, and replay
   the recovery class without an undecodable completed slot. Evidence:
   [schema-v10 terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md).

### Priority 1 - observed correctness and durability

5. [ ] **Close P0-1 verification coverage.** Replace the non-contiguous
   highest-match gauge with a contiguous verified release frontier or equivalent
   fail-closed policy, and eliminate permanent computed-hash age-outs. D1 directly
   ended with one age-out and 1,607 pending hashes.
6. [ ] **Complete P0-9 worker supervision.** Every mandatory receiver,
   prefilter, sigverify, decode, feed, tip, vote-listener, repair, and flush worker
   must report typed termination and make unexpected death process-fatal; retain
   heartbeat metrics as observation, not supervision.
7. [ ] **Finish P0-6 boundary acceptance.** Exact-prove a live generated/restored
   `1007 -> 1008` transition and clean reopen; retain the documented fail-closed
   Alpenglow halt.
8. [ ] **Finish P0-4 durability acceptance.** Complete the ENOSPC/I/O/publication
   fault matrix and D1-prove authorized clean shutdown, reopen, and continued
   exact matching. Crash/fatal/OOM recovery remains fresh-snapshot-only.

P0-3 admission/status-cache parity, P0-5 snapshot verification, and P0-7
completion stranding remain primary blockers but have not yet been causally
demonstrated by a preserved run. P0-8 is fixed. The authoritative definitions
remain in the [implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md).

## Acceptance Gates

### v0.1 baseline integrity

- [x] Runtime product tree matches historical `fda733e`.
- [x] Schema-v10 targeted tests pass: 40 store, 24 snapshot, 115 replay, and 25
  bm tests, including deterministic N -> N+1 -> restart -> N+2.

### D1 runtime acceptance

- [ ] Close Priority 0 items 1-4 before any unattended acceptance run.
- [ ] Obtain explicit approval in the current session naming the revision, D1
  commands/scripts, snapshot and ingress sources, fresh archive/ledger paths,
  duration/resource bounds, evidence, exclusions, and stop policy. Standing
  read-only access and closed prerequisites do not authorize a D1 run.
- [ ] Start from a fresh snapshot and fresh D1 paths; do not reopen or reuse the
  dirty store from the 2026-08-16 fatal.
- [ ] Reach replay and obtain initial exact oracle matches with zero reconciled
  mismatches, fatal flags, channel drops, and prefetch faults; preserve exact
  computed/matched/unreconciled/pending accounting.
- [ ] Run for the duration named by the authorization. If bm exits, OOMs, or
  halts fatally, leave it stopped, preserve evidence, and classify the run as
  failed; do not reopen its store.
- [ ] If healthy at the authorized stop, send the authorized clean-stop signal,
  require final checkpoint publication, clean reopen, and continued exact
  matching.

### Follow-on work

- [ ] Add minimal `--snapshot-peer` and `--snapshot-peer-only` support on a
  feature branch after unchanged local-archive validation.
- [ ] Merge snapshot-peer support only after direct-peer and ordinary gossip
  bootstrap tests pass.
- [ ] Branch the bm Agave 4.2 migration from the accepted v0.1 line.

## Known-Broken P0 Register

| ID | Current disposition | Priority |
|---|---|---|
| P0-1 | Partial: reconciliation is persisted and age-outs are explicit, but coverage remains bounded and non-contiguous. | Queue 5 |
| P0-2 | Partial: verified gossip votes supplement fork choice, but raw execution-unverified descendant votes still carry stake. | Queue 2 if causal; otherwise next canonical-integrity work |
| P0-3 | Open: status cache and complete Agave admission controls are absent. | Primary audit blocker; promote if ALT RCA is causal |
| P0-4 | Guarded: only authorized clean shutdown is reusable; every crash/fatal/OOM requires a fresh snapshot. | Queue 8 |
| P0-5 | Open: downloaded snapshot identity and account state are trusted, not verified. | Primary audit blocker; promote if ALT RCA is causal |
| P0-6 | Partial: supported Tower-era transitions are implemented or guarded; generated/restored `1007 -> 1008` remains unproven. | Queue 7 |
| P0-7 | Open: completion trimming can strand a complete block permanently. | Primary audit blocker, not yet observed |
| P0-8 | Fixed: destructive cleanup is confined to an owned, protected window child. | Closed |
| P0-9 | Partial: major fatal/feed/flush paths are supervised, but not every mandatory stage. | Queue 6 |
| P0-10 | Open: slot-only identity cannot represent conflicting block/FEC versions. | Queue 4 |

Additional observed blockers are the recurrent missing/inactive-ALT fatal (Queue
1) and the 32-GiB confirmation-stall memory failure (Queue 3). Details remain in
their linked evidence reports rather than being duplicated here.

## Evidence

- [Live Tower-era epoch-boundary match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [Schema-v8 checkpoint-pressure OOM](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)
- [Schema-v9 memory-guard run](docs/reports/2026-08-06-store-v9-cold-memory-guard.md)
- [Schema-v10 mixed-machine terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md)
- [Temporary v0.1 D1 replay analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md)
- [v0.1 D1 recurrent missing-ALT fatal](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md)
- [Authoritative implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md)
