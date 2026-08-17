# bm v0.1 status

This file is the single owner of current branch state, acceptance gates, and
known risks. Mechanisms and operating rules live in `CLAUDE.md`; immutable
evidence lives in `docs/reports/`; history is indexed by
`docs/reports/changelog.md`.

**Last updated:** 2026-08-17.

## Branches

| Branch | Role | State |
|---|---|---|
| `v0.1` | Maintained integration line | Reconstructed from the complete Tower-era epoch implementation, schema-v9 store fixes, schema-v10 clean-shutdown persistence, and the final P1/F1/D1/A1 infrastructure. Local Cargo and Nix evaluation gates pass; A1 and the 48-hour P1 acceptance remain open. |
| `main`, `wip`, `wip-fast`, `wip-frontier`, `wip-next`, `ops/*` | Historical/reference lines | Untouched. No branch was reset, deleted, renamed, or rewritten during the v0.1 reconstruction. |

New work branches from `v0.1` and merges back only after its own acceptance.
The next planned feature lines are deterministic snapshot-peer selection and
the bm Agave 4.2 migration.

## Now

The v0.1 code line has three explicit runtime milestones:

- `a6d0682`: complete Tower-era epoch implementation through Phase 8.
- `5070c13`: schema v9 preserves modification slots, removes base-absent
  tombstones, and streams checksummed generations.
- `33d5a6c`: schema v10 removes periodic generations and persists one reusable
  checkpoint only after an authorized clean shutdown.

The v0.1 runtime product tree is byte-identical to historical schema-v10
implementation `fda733e` across `Cargo.toml`, `Cargo.lock`, `bin/`, `lib/`, and
the bm Grafana dashboard. Frontier-cache, F1 snapshot-cache, later snapshot
inventory, and repair/FEC experiments are not included.

Schema v10 deliberately has a smaller durability contract: a clean shutdown
can resume from `state.bin`; any crash, fatal exit, mismatch, interrupted final
publication, dirty store, or old schema requires a fresh network snapshot.

Infrastructure is declared by the pinned root flake:

- P1 (`159.195.75.212`) runs bm with `Restart=no`, no memory watchdog, and F1
  ingress on UDP 8001.
- F1 (`159.195.49.63`) is the sole Jito fanout and Alloy collector for P1, D1,
  and A1.
- D1 (`152.53.86.48`) remains a manual Debian development host with its own
  identity and repository-managed nftables policy.
- A1 (`152.53.162.73`) runs pinned stock Agave 4.2.1 as a non-voting snapshot
  provider. Its TVU and metrics are restricted to F1; snapshot RPC 8897 is
  restricted to P1 and D1.

A1 is caught up and serving snapshots. Exact corrective closure
`/nix/store/mn8sqy8xi81hc9gjc4d1i3njfszhid4x-nixos-system-bm-eu-a1-26.05.20260806.445d861`
made recursive archive discovery agree with Agave's nested bootstrap layout;
all 11 extended metric families reached Grafana, local and advertised archives
agreed, retention was one full plus two incrementals, and the incremental base
matched full slot `439649407`. Both observability activations preserved Agave
PID `3481`, its 2026-08-16 12:34:20 UTC active timestamp, and zero restarts. The
dedicated 24-panel acceptance dashboard is published from the repository
[artifact](ops/grafana/a1-snapshot-provider-dashboard.json) and available
[live](https://keenrocket2582.grafana.net/d/bm-a1-snapshot-provider).

Network-only transfer acceptance passed from both clean consumers against the
same immutable 109.8-GB full. Serialized 25-second samples averaged 156,212,317
B/s from P1 and 192,368,996 B/s from D1, projecting 703 and 571 seconds against
bm's 1,800-second qualification ceiling; the then-current 724-MB incremental
completed in 5.20 and 3.60 seconds. This did not run bm's internal conservative
window sampler or measure extraction, indexing, or store-open time. Sustained
production, an A1-produced full snapshot, restart reuse, and the long-run
memory/disk envelope remain open. See the
[transfer report](docs/reports/2026-08-16-a1-p1-d1-transfer-acceptance.md).

D1's temporary unattended `v0.1 @ d47a663` network-bootstrap probe terminated
fatal at 2026-08-16 18:26:54 UTC after 2h56m, status 1 with no signal. It replayed
through `439693171`, then selected finalized child `439693172` and failed because
a transaction's address lookup table was absent or inactive. Terminal accounting
closed as `23354 computed = 21746 matched + 1 explicitly aged out + 1607 pending`,
with zero mismatches among reconciled slots. bm correctly refused checkpoint
authorization and retained `delta/dirty`; the store must not be reopened. This
recurs after unresolved missing-ALT incidents on the historical main line, while
the old broad frozen-sysvar cause is already fixed. See the
[terminal report](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md) and the
earlier [live throughput analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md).

## Acceptance Gates

### A1 provider readiness

- [x] Second bootstrap archive completes.
- [x] RPC 8897 listens and answers from P1 and D1.
- [x] Full and incremental aliases resolve to canonical `.tar.zst` names.
- [x] Incremental base slot matches the full slot.
- [x] A bounded D1 transfer proves useful throughput.
- [ ] A1 later produces and retains its own snapshot pair; downloaded bootstrap
  archives alone do not prove snapshot production.

### v0.1 baseline integrity

- [x] Runtime product tree matches historical `fda733e`.
- [x] Schema-v10 targeted tests pass: 40 store, 24 snapshot, 115 replay, and 25
  bm tests, including deterministic N -> N+1 -> restart -> N+2.
- [x] P1/F1/A1 configurations and all x86_64-linux checks evaluate from the
  committed flake inputs.
- [ ] Download one A1 full/incremental pair manually to D1 and run unchanged
  v0.1 through the existing local-archive path.
- [ ] Reach replay, obtain initial exact oracle matches, clean-stop, reopen, and
  continue exact matching.

### P1 48-hour soak

- [ ] Start an exact v0.1 closure from a fresh A1-backed snapshot.
- [ ] Run unattended for at least 48 hours with no watchdog and `Restart=no`.
- [ ] Require zero reconciled mismatches, fatal flags, channel drops, and
  prefetch faults; preserve exact computed/matched/unreconciled/pending
  accounting.
- [ ] If bm exits or OOMs, leave it stopped and classify the soak as failed.
- [ ] If still healthy at 48 hours, send SIGINT, require final checkpoint
  publication, clean reopen, and continued exact matching.

### Follow-on work

- [ ] Before another network run, permanently distinguish physically missing
  from inactive ALTs and record slot/entry/transaction/signature/table context,
  tier presence, ALT metadata, and ALT-program transaction outcomes; add
  create/extend/deactivate/close + hot-to-delta regression coverage.
- [ ] Add minimal `--snapshot-peer` and `--snapshot-peer-only` support on a
  feature branch after the unchanged local-archive test.
- [ ] Merge snapshot-peer support only after direct-A1 and ordinary gossip
  bootstrap tests pass.
- [ ] Branch the bm Agave 4.2 migration from the accepted v0.1 line.

## Known Risks

- Oracle coverage is bounded; `mismatched=0` means only among reconciled slots.
- Fork choice still admits raw execution-unverified descendant votes (P0-2).
- The transaction status cache and complete Agave admission controls are absent
  (P0-3).
- Snapshot contents are trusted rather than cryptographically verified (P0-5).
- Full stage supervision and the persistence fault matrix remain open (P0-9).
- Block/FEC identity and duplicate-version handling remain open (P0-10).
- Missing/inactive ALT resolution has now recurred after unresolved historical
  main-line incidents; the current fatal text loses the table and transaction
  context needed to distinguish prior execution divergence, inactivity, and
  store visibility.
- The live generated/restored N+1 -> N+2 epoch boundary is not yet exact-proven.
- Historical schema v10 P1 failed the 32-GiB envelope during a confirmation
  stall that retained the full protected shred window. Removing periodic
  checkpoints did not solve every memory failure.
- No historical schema-v10 host run proved controlled shutdown followed by
  clean resume; that is part of the v0.1 acceptance gate.

## Evidence

- [Live Tower-era epoch-boundary match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [Schema-v8 checkpoint-pressure OOM](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md)
- [Schema-v9 memory-guard run](docs/reports/2026-08-06-store-v9-cold-memory-guard.md)
- [Schema-v10 P1/D1 terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md)
- [A1 commissioning](docs/reports/2026-08-16-bm-eu-a1-commissioning.md)
- [A1 initial start](docs/reports/2026-08-16-bm-eu-a1-initial-start.md)
- [A1 P1/D1 transfer acceptance](docs/reports/2026-08-16-a1-p1-d1-transfer-acceptance.md)
- [Temporary v0.1 D1 replay analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md)
- [v0.1 D1 recurrent missing-ALT fatal](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md)
- [Authoritative implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md)
