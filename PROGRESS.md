# bm v0.1 status

This file is the single owner of current product/runtime state, D1 validation
gates, known risks, and exact operator authorization. Agent policy and source
routing live in `CLAUDE.md`; runtime mechanisms live in Rust code. Immutable
runtime evidence lives in `docs/reports/`, indexed by
`docs/reports/changelog.md`.

**Last updated:** 2026-08-21.

## Branches

| Branch | Role | State |
|---|---|---|
| `agave-4.2.1` | Current migration and acceptance line | Branched from accepted base `v0.1-cleanup @ c2b3a38`; migration committed (`9069f8c`), pinned snapshot-peer support merged at `b37dce5`, historical slot parameters committed at `a98b8cf`, and ALT fatal evidence committed at `5d8af88`; local gate green (300 tests). D1 acceptance soak remains open. |
| `v0.1-cleanup` | Accepted migration base | Infrastructure ownership split from the product repository at `c2b3a38`; accepted by the operator as the base for `agave-4.2.1`. |
| `v0.1` | Maintained integration line | Reconstructed from the complete Tower-era epoch implementation, schema-v9 store fixes, and schema-v10 clean-shutdown persistence. Local Cargo gates pass; D1 runtime acceptance remains open. |
| `main`, `wip`, `wip-fast`, `wip-frontier`, `wip-next`, `ops/*` | Historical/reference lines | Untouched. No branch was reset, deleted, renamed, or rewritten during the v0.1 reconstruction. |

The operator explicitly selected `v0.1-cleanup @ c2b3a38`, rather than `v0.1`,
as the Agave 4.2.1 migration base. Promotion remains a separate decision after
the migration line passes its acceptance gate.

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

**Active 2026-08-18: Agave 4.2.1 migration and acceptance.** The operator
accepted the current `v0.1-cleanup @ c2b3a38` base, authorized creation of
`agave-4.2.1`, and moved the Agave migration ahead of the tracked bug queue.

- **Intended outcome:** bm completes its current mainnet bootstrap, consumes
  shreds forwarded by F1's Jito ShredStream, replays with exact oracle matching
  for 48 uninterrupted hours, publishes a clean checkpoint, reopens it, and
  continues exact matching.
- **Local repository scope:** `Cargo.toml`, `Cargo.lock`, Rust code and tests under
  `bin/` and `lib/`, current documentation, and product metrics/dashboard changes
  required to establish or observe the gate.
- **Agave scope:** create and push a `BlockMachineHQ/agave` branch from upstream
  `v4.2.1 @ c4b48df969a9e4f121e14a389bd7bec34c752507` containing only the Bank-free
  shred-recovery export bm requires; pin bm to the resulting immutable revision.
  Broader FEC identity/recovery work is excluded from that fork change.
- **Allowed local validation:** dependency resolution, formatting, checks,
  clippy, unit/integration tests, differential fixtures, and release builds using
  existing local prerequisites. Adding a new product dependency requires a
  migration-specific rationale; incidental dependency upgrades are excluded.
- **D1 authorization:** read, prerequisite inspection, build preparation, build,
  bounded diagnostics, fresh-state tests, and the acceptance soak are approved
  for this migration. Before each state-changing D1 phase, record below the exact
  candidate revision, commands, paths, input sources, resource/duration bounds,
  process and firewall effects, evidence, and stop conditions. This required
  concretization does not require reapproval of the migration outcome.
- **Data-state boundary:** never reopen, move, delete, repair, or reuse the dirty
  2026-08-16 store. Every failed, fatal, mismatched, interrupted, or dirty attempt
  remains stopped and requires a new path and fresh snapshot.
- **Known-bug ordering:** the current missing/inactive-ALT, confirmation-stall,
  32-GiB memory, and block/FEC identity bugs remain open. They are investigated
  and fixed after establishing the 4.2.1 base and before the acceptance run when
  they remain capable of failing the gate; migration alone does not close them.
- **Acceptance clock:** starts at the first exact oracle match. A process exit,
  restart, OOM, fatal, reconciled mismatch, prohibited channel drop, prefetch
  fault, or store/flush failure fails the run. External ingress or host loss is
  preserved and classified rather than silently retried.
- **Terminal proof:** after 48 hours, send only the recorded clean-stop signal,
  require successful checkpoint publication and clean exit, reopen the same
  clean store, and obtain at least 128 newly reconciled exact matches within two
  hours before a second clean stop.
- **Excluded follow-ons:** Alpenglow execution, serving/product APIs, automatic
  restart, dirty-state recovery, branch promotion, merging, and acceptance-box
  closure without evidence and a separate operator decision.

**Concretized 2026-08-19: bounded A1-peer diagnostic run (D1 phase record).**
Concretizes the active 2026-08-18 authorization (prerequisite inspection, build
preparation, build, bounded diagnostics, fresh-state tests) for the first
state-changing D1 phase; the operator approved this phase in the 2026-08-19
session. This is a bounded diagnostic dev run — **not** the 48-hour acceptance
run — and does not start its clock.

- **Outcome:** fresh D1 bootstrap with snapshot discovery pinned to A1, replay
  of F1-forwarded mainnet shreds on the Agave 4.2.1 base for up to four hours,
  first exact oracle matches with full computed/matched/unreconciled/pending
  accounting, and P0-1 ALT fatal context if the missing/inactive-ALT fatal
  recurs.
- **Candidate revision:** `snapshot-peer` branch head at launch (`ae4bcd0` or
  later documentation-only commits; code state is `201923a` =
  `agave-4.2.1 @ 9069f8c` + pinned-peer flags), pushed to origin; record the
  built binary SHA-256 in the report.
- **Source on D1:** `git archive 201923a` uploaded to `/home/bm/src/bm-201923a/`
  (source only — no secrets, no `target/`, no `.git`); Rust 1.96.1 installed
  via rustup under `/home/bm/.rustup`; `cargo build -p bm --release --locked`.
- **Snapshot input:** pinned peer
  `8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv@152.53.162.73:8897` with
  `--snapshot-peer-only` (fail closed; no gossip-discovery fallback). A1's RPC
  8897 already admits D1 `152.53.86.48` (bm-infra `rpcSourceIpv4s`).
- **Shred input:** F1 Jito fanout to D1 UDP `152.53.86.48:8001`
  (`--ingress jito`); gossip UDP 8002; repair UDP 9001. Verify F1 forwarding is
  live before launch; historical availability is not readiness.
- **Fresh paths:** `/home/bm/runs/a1-dev-20260819/{ledger,shreds,snapshots}`,
  log `/home/bm/logs/a1-dev-201923a.log`, tmux session `a1-dev-201923a`. The
  dirty 2026-08-16 store is not reopened, moved, or deleted.
- **Run envelope** (2026-08-16 observed-safe profile): `--fresh-snapshot
  --shred-ram-slots 4096 --shred-ram-bytes 4294967296 --read-cache-bytes
  8589934592 --repair-port 9001 --gossip-host 0.0.0.0:8002 --metrics-bind
  0.0.0.0:9100`; no watchdog, no restart.
- **Bounds:** ≤ 4 h wall clock from process start; expected peak RSS ≤ 24 GB
  (31 GiB, no swap); before build, verify free disk covers a fresh extract
  (hundreds of GB) plus 10% headroom — abort if not.
- **Evidence:** tmux pane + log file, terminal metric flush (computed/matched/
  pending/mismatched, any ALT fatal context), binary SHA-256, F1-Alloy Grafana
  series.
- **Stop conditions:** process exit (any status), OOM, fatal, reconciled
  mismatch, prefetch fault, store/flush error, disk-projection breach, the 4 h
  bound, or operator stop. On any stop: leave stopped, preserve the store
  (no reopen), classify, and write a dated report.
- **Exclusions:** starting the acceptance clock, reopening any store, touching
  the dirty 2026-08-16 store, firewall changes, merging `snapshot-peer`, and
  initiating further P0 work from D1.

**Completed 2026-08-19: A1-peer diagnostic stopped on disk projection.** The
run launched per the record above, validated pinned A1 discovery (single
candidate, deterministic pair, ~150 MB/s) and live F1 ingress, then was
stopped by the recorded disk-projection stop condition at 10:49:34 UTC during
the full-snapshot streaming extract. A fresh mainnet extract needs
~550–600 GiB (~5× compressed size); the retained dirty 2026-08-16 store
(526 GiB at `/home/bm/.blockmachine`) plus the preserved 318 GiB partial leave
only 92 GiB free. Every future fresh-snapshot bootstrap on D1 is blocked until
the operator decides on disposal of the partial and/or the dirty store;
retention versus disposal of the dirty store is an operator decision. The
partial at `/home/bm/runs/a1-dev-20260819` must not be reopened. See the
[terminal report](docs/reports/2026-08-19-d1-a1-peer-diagnostic-stopped.md).

**Authorized + concretized 2026-08-19 (second session decision): disk cleanup
and diagnostic relaunch.** The operator answered the three decisions in the
terminal report: dispose of both stores and relaunch on D1.

- **Outcome:** free the disk, then rerun the bounded A1-peer diagnostic under
  the same envelope, bounds, evidence plan, and stop conditions as the
  concretized record above.
- **Deletion scope (exact):** `rm -rf /home/bm/runs/a1-dev-20260819` (this
  run's 318-GiB partial) and `rm -rf /home/bm/.blockmachine` (the 526-GiB
  dirty 2026-08-16 store, never reopenable; its evidentiary value is captured
  in the 2026-08-16 reports and the 2026-08-19 terminal report). No other path
  is touched; logs under `/home/bm/logs` and the dead tmux pane
  `v01-temp-d47a663` are retained.
- **Candidate/binary:** unchanged (`snapshot-peer` code `201923a`, binary
  `98dd013b…`, already built on D1).
- **Relaunch:** same fresh paths, same pinned A1 peer, same flags, tmux
  `a1-dev-201923a`; ≤ 4 h wall clock from process start.
- **Expected disk:** after cleanup ~850 GiB free; peak extract use
  ~550–600 GiB leaves ≥ 250 GiB headroom.
- **Stop conditions:** unchanged from the record above (process exit, OOM,
  fatal, reconciled mismatch, prefetch fault, store/flush error,
  disk-projection breach, 4 h bound, operator stop) — leave stopped, preserve
  the store, classify, dated report.
- **Exclusions:** acceptance-clock start, store reopen, firewall changes,
  merging `snapshot-peer`, further P0 work from D1.

**Completed 2026-08-19: A1-peer diagnostic reached bootstrap, then halted by
the slot-time guard.** After cleanup, the relaunch streamed and indexed A1's
current full and incremental snapshots, opened a complete store at slot
`440252343`, restored the manifest stake cache with zero fallbacks, and
confirmed live F1 ingress. Replay-driver construction then stopped at
`driver.rs:731` because `reduce_slot_time_to_350ms` was active at slot
`440208000`, the epoch-1019 boundary. The process exited without restart and
without replay or store mutation. The complete extracted store remains stopped
and retained at `/home/bm/runs/a1-dev-20260819` until the post-port relaunch.
See the [guard-halt report](docs/reports/2026-08-19-d1-slot-time-guard-halt.md).

**Read-only inspection 2026-08-21: retained diagnostic state is absent.** The
canonical `bm-eu-d1` host still resolves to `152.53.86.48`, but
`/home/bm/runs/a1-dev-20260819`, `/home/bm/src`, and the prior logs are absent;
the host reported 7 GiB used / 959 GiB available, no `bm` process, and no tmux
session. No D1 state-changing action was performed in this inspection. The
planned cheapest post-port rerun therefore cannot reuse the previously retained
slot-`440252343` extraction. A replacement run requires a newly concretized
fresh-snapshot phase and its approximately 550--600 GiB extraction, or another
operator-provided input; neither is inferred from the missing path.

**Authorized + concretized 2026-08-21: fresh post-port D1 diagnostic.** The
operator approved this exact phase in the current session and confirmed that F1
forwarding is live. It replaces the impossible retained-store rerun above; only
the listed state-changing commands and effects are authorized.

**Amended before execution:** the operator reported A1 down and authorized bm's
ordinary gossip snapshot selection instead. No D1 write had occurred. The launch
therefore uses the default mainnet gossip entrypoints with no `--snapshot-peer`
or `--snapshot-peer-only`; the selected RPC endpoint and full/incremental
identities must be recorded from the run.

- **Outcome:** build the locally green slot-time + ALT diagnostic candidate,
  obtain a fresh gossip-selected mainnet snapshot, replay F1-forwarded shreds for at
  most four hours, seek exact oracle matches and the live 350 ms effective
  boundary, and preserve any ALT/stall/memory terminal evidence. This is not the
  48-hour acceptance run and does not start its clock.
- **Candidate:** branch `agave-4.2.1`, source revision
  `7c23792625e970ab8869ad1bf501c315bcd8c1ad` (`a98b8cf` slot parameters +
  `5d8af88` ALT evidence + documentation only). The two behavior commits each
  passed tests, all-target check, clippy `-D warnings`, and release build; the
  final behavior tree passes 300 tests.
- **Fresh D1 paths:** run `/home/bm/bm/slot-port-7c23792`, source
  `/home/bm/bm/slot-port-7c23792/src`, ledger/store under
  `/home/bm/bm/slot-port-7c23792/store`, logs under
  `/home/bm/bm/slot-port-7c23792/logs`, tmux `bm-slot-port-7c23792`. The command
  must first require that the run path does not exist. No other store/path is
  opened, moved, deleted, or reused.
- **Allowed source/build commands:** source-only `git archive` transfer (no
  secrets, `.git`, `target`, snapshot, or runtime data), then an offline locked
  D1 release build using the existing Rust/Cargo cache:

  ```text
  git archive --format=tar 7c23792625e970ab8869ad1bf501c315bcd8c1ad |
    ssh bm-eu-d1 'set -e; test ! -e /home/bm/bm/slot-port-7c23792; mkdir -p /home/bm/bm/slot-port-7c23792/src; tar -xf - -C /home/bm/bm/slot-port-7c23792/src; printf "%s clean\n" 7c23792625e970ab8869ad1bf501c315bcd8c1ad > /home/bm/bm/slot-port-7c23792/src/REVISION'
  ssh bm-eu-d1 'set -e; export PATH=$HOME/.cargo/bin:$PATH; cd /home/bm/bm/slot-port-7c23792/src; CARGO_NET_OFFLINE=true timeout 60m cargo build -p bm --release --locked; sha256sum target/release/bm | tee target/release/bm.sha256'
  ```

- **Allowed launch/stop commands:** launch once with repository `make
  d1-start`, exact fresh-state flags below, and no restart. Read-only
  `d1-status`, `d1-logs`, `d1-attach`, SSH process/host inspection, and metrics
  reads are allowed during the run. `d1-stop` is allowed once at the four-hour
  bound, an operator stop, or a resource stop condition; if Ctrl-C does not stop
  bm within 120 seconds, one `SIGTERM` to that exact bm PID is allowed. No other
  signal is allowed.

  ```text
  make d1-start RUN=slot-port-7c23792 BM_SESSION=bm-slot-port-7c23792 BM_FLAGS='--fresh-snapshot --ingress jito --ledger-dir /home/bm/bm/slot-port-7c23792/store/ledger --snapshot-archives-dir /home/bm/bm/slot-port-7c23792/store/snapshots --gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001 --metrics-bind 0.0.0.0:9100 --shred-ram-slots 4096 --shred-ram-bytes 4294967296 --read-cache-bytes 8589934592'
  make d1-stop RUN=slot-port-7c23792 BM_SESSION=bm-slot-port-7c23792
  ```

- **Inputs/network:** snapshot discovery uses bm's default mainnet entrypoints
  (`34.83.231.102:8001`, `67.213.115.9:8001`, and `64.130.33.184:8001`) and the
  existing consensus-pair selection; record the selected RPC endpoint and exact
  full/incremental identities before relying on the transfer. A1 is not used.
  F1 is expected source `159.195.49.63` forwarding Jito UDP to D1
  `152.53.86.48:8001`; current forwarding confirmation is a launch prerequisite,
  and absence of observed ingress for ten minutes after bind is a stop. Ordinary
  mainnet gossip and bounded UDP repair use existing ports. No firewall or
  external-machine change is authorized. Snapshot ingress is expected around
  110 GiB compressed plus the incremental; source upload is source-only and the
  Cargo build is offline.
- **Bounds:** D1 read-only preflight observed 12 vCPU, 31 GiB RAM, no swap,
  959 GiB free, no bm process, and no tmux session. Build is bounded to 60
  minutes and 30 GiB additional disk. Runtime is bounded to four hours from bm
  process start, expected RSS at or below 24 GiB, snapshot/extract plus transient
  shreds at or below 650 GiB, and must stop before free disk falls below 250 GiB.
- **Evidence:** exact revision and command, binary SHA-256, selected snapshot archive
  identities and transfer rates, F1 ingress evidence, tmux/log path, process exit,
  peak RSS/free disk, bootstrap phase/stage metrics, replay frontier and
  350-ms-boundary reach, exact computed/matched/unreconciled/pending accounting,
  confirmation/vote trail, and any fatal sidecar/store state. Write a dated
  report for every terminal outcome.
- **Stop policy:** stop on process exit, snapshot discovery/transfer failure, ten
  minutes with no F1 ingress after bind, OOM or RSS above 24 GiB, free disk below 250 GiB or
  extraction projection breach, fatal, ALT error, reconciled mismatch, prefetch
  fault, store/flush error, mandatory worker/channel failure, diagnosed
  confirmation stall, four-hour bound, or operator stop. Leave the attempt
  stopped and preserve all source, logs, and runtime state; do not reopen,
  restart, delete, move, repair, or reuse it without a new authorization.
- **Exclusions:** retained-state reuse, acceptance-clock start, branch push or
  promotion, firewall/service/package/toolchain changes, dependency downloads,
  D1 cleanup, external A1/F1 changes, P0 implementation from D1, checkpoint
  reopen, and any automatic retry or restart.

**Terminal result 2026-08-21: stopped on the authorized RSS ceiling.** See
[`docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md`](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md).
The offline build completed in 5m12s with binary SHA-256
`d889d0349f94f583cdb88dbf45c9f1345d445b906e7e0b2d76c724eaea7df4d3`.
Gossip selected full `440650309/5zetzCV2FGHFrEQyFYmbX3yyV6DyVH58k172jAuPvRQm`
from `ExCHWgfeJyKRzpfryiQn4W6aYaWhbSAEnsoUnBGNqjWD@177.54.154.225:18899`,
then re-resolved and loaded incremental
`440692360/4J5Dyba2p6wn7iSV9hwLMc7PU89H2XQA7pywdPYePxjd` from
`CARBN9PY1Qej1aCg4885pfoYH8EHfjWuMy59pVa48ky@162.43.190.155:8899`.
Bootstrap, the bank-hash self-check, replay, ALT lifecycle execution, repair,
and F1 ingress all became live. The last bounded metrics read before stop had
2,884 replayed slots, 2,884 bank-hash matches, zero mismatches, more than 25
million ingress packets, and zero receiver drops. Observed RSS then reached
25,572,496 KiB (24.39 GiB), above the 24 GiB stop ceiling; `d1-stop` was sent.
The process exited at 13:27:59 UTC with status 101. No restart or cleanup was
attempted. The 528 GiB store is terminal/dirty and must not be reopened or
reused. The run did not reach the requested 45-minute replay evidence window.
Any memory diagnosis or replacement run requires a new operator decision and
authorization.

**Operator correction 2026-08-21:** there is no RSS ceiling. The 24 GiB stop was
an erroneous operator action and must not be copied into a replacement run.
Read-only inspection also classified a concrete operator-stop bug: replay had
correctly created `extracted/db/delta/dirty` before its first mutation, but
`make d1-stop` sent Ctrl-C to the tmux foreground pipeline (`bm | tee`) rather
than bm alone. Both processes were interrupted, the wrapper reported status 101,
no post-signal shutdown evidence reached the log, `state.bin` was not published,
and the dirty marker remained. A healthy replay must be able to stop through the
supported operator command and produce a reusable checkpoint. Fix the launch/
stop wrapper to signal bm alone, retain logging through shutdown, wait for the
bounded checkpoint path, and verify `state.bin` plus the resume marker exist and
`delta/dirty` is absent. The current store must still fail closed: clearing its
marker or reopening it would guess that interrupted publication was consistent
and is not the fix.

**Operator queue decision 2026-08-19:** promote historical slot-time parameter
parity to the head of the fix queue. This is a planning decision, not an
implementation authorization in this docs-only batch. The ALT reproduction,
other P0 reruns, and the acceptance soak remain blocked until current-mainnet
replay is supported.

Approval for D1 writes or other state-changing work must name the outcome, exact
branch/revision, allowed files/subsystems, commands or scripts, input and snapshot
sources, duration/resource bounds, validation evidence, exclusions, and stop
conditions. Authorization for one action does not imply another.

## Now

The current line is `agave-4.2.1`, branched at `c2b3a38` and committed at
`9069f8c` (pushed). Research and the
implementation sequence are recorded in
[`docs/design/agave-4.2.1-migration.md`](docs/design/agave-4.2.1-migration.md).
The tree resolves Agave 4.2.1 from the minimal recovery fork
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`. The fork is upstream
`v4.2.1 @ c4b48df` plus only the 25-line Bank-free `shred::recover` export.

The migrated local suite passes 277 tests: 25 bm, 2 metrics, 124 replay, 62
shred, 24 snapshot, and 40 store (the 2026-08-18 note undercounted replay by
one); the full
release gate (tests, all-target check, clippy `-D warnings`, release build)
passed on 2026-08-19. The merged `agave-4.2.1` line includes
`--snapshot-peer`/`--snapshot-peer-only` pinned discovery and passes 284 tests
(30 bm, 26 snapshot); its live A1 bootstrap evidence is recorded below.
Implemented 4.2.1 deltas include transaction-v1 metadata/configuration and
size gating, touched-account writeback, priority-only fee distribution, relaxed
legacy fee deposits, removed reward minimum filtering, feature-gated fixed-point
stake math, the 6960 rent safeguard, stake-v5.1 migration, and explicit wincode
SlotHashes/SlotHistory handling.

Commit `a98b8cf` ports Agave's historical 350/300/250/200 ms slot-parameter
archive. `reduce_slot_time_to_350ms` activated at slot
`440208000`, but its bank-state effect begins at Agave's epoch-rounded effective
slot `440640000`; the port applies that distinction to timestamps, inflation,
rewards, and PoH parameters, archives Agave's reduced execution-limit values,
and replaces the broad startup guard with history consistency validation. Cost
admission remains the existing P0-3 gap, and shred intake still uses the legacy
superset receive caps; neither is silently claimed as enforced parity. The
candidate passes the local workspace gate. Commit `5d8af88` separately lands
the ALT fatal-evidence sidecar and lifecycle diagnostics. This is local
validation only: the retained D1 store has not been reopened, no D1 rerun has
been performed, and the acceptance gate remains open. The other checked 4.2.1
feature gates remained inactive at snapshot slot `440252343`.

At mainnet finalized slot `440041338` on 2026-08-18, the public RPC returned no
accounts for the queried 4.2.1 SIMD-0392, rekeyed custom-commission, stake-v5.1,
6960-rent-reset, or four slot-time-reduction feature IDs. This is transient
readiness evidence, not an activation guarantee; recheck the candidate snapshot
before D1 launch. bm still fails closed if SIMD-0392 is active because its reward
adjustment is not yet ported. The 4.2.1 inflation-commission extension of
`custom_commission_collector` remains open and must be ported or contained before
that rekeyed feature can be accepted as active.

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

The active order is: port historical slot-time parameter behavior so current
mainnet can replay, then clear the observed blockers that can fail the
acceptance gate, then run the D1 gate. The items below are planning decisions,
not authorization to implement or run D1 work.

### Priority 0 - before another unattended run

0. [ ] **Port historical slot-time parameter behavior.** Derive the effective
   slot-time history from feature activation state and reproduce the 350 ms
   activation at slot `440208000` with its epoch-rounded effective transition at
   slot `440640000`, including timestamp/Clock behavior,
   inflation, rewards, PoH-related state, and execution-limit parameters. Add pre/post-
   boundary vectors and epoch-boundary restart coverage, then replace the broad
   startup halt with a precise fail-closed condition for unavailable history.
   The committed local timing/reward/PoH implementation and restart tests are
   complete. Cost admission remains under P0-3 and shred intake retains legacy
   superset receive caps; D1 validation and an operator gate decision also
   remain, so this item is not checked.
   Evidence: [D1 guard-halt report](docs/reports/2026-08-19-d1-slot-time-guard-halt.md).
1. [ ] **Classify and fix the recurrent missing/inactive-ALT fatal.** Permanently
   record slot/entry/transaction/signature/table context, physical absence versus
   inactivity, tier presence, ALT metadata, and ALT-program transaction outcomes;
   add create/extend/deactivate/close + hot-to-delta regression coverage; then
   reproduce from a fresh snapshot and exact-rerun the identified failure chain.
   The committed local candidate records slot/entry/signature/raw transaction/
   table context, logical storage tier, account metadata, decoded ALT activation
   metadata, and ALT-program transaction outcomes. It adds lifecycle coverage
   and atomically streams a bounded fatal sidecar containing the first failing
   transaction, exact referenced-table state, and hot-tier/durable-delta indexes.
   Fatal exit durably invalidates even a previously clean checkpoint before the
   stopped store is preserved and never reopened.
   Fresh-snapshot reproduction, root-cause classification, and any causal fix
   remain; this diagnostic work does not close the item.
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
   exact matching. The 2026-08-21 operator stop exposed a direct blocker:
   `d1-stop` interrupted the `bm | tee` pipeline, bm exited 101, no `state.bin`
   was published, and `delta/dirty` remained after an otherwise healthy replay.
   Signal bm alone, keep the logger alive until bm exits, preserve the real exit
   status, and add local stop/checkpoint assertions before the D1 clean-stop and
   reopen proof. Crash/fatal/OOM recovery remains fresh-snapshot-only.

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

- [ ] Establish and locally validate the pinned Agave 4.2.1 base.
- [ ] Clear or deterministically contain Priority 0 items 1-4 on the migrated
  base before the unattended acceptance run.
- [ ] Record the exact candidate revision, D1 commands, snapshot and F1 ingress
  sources, fresh archive/ledger/shred/log paths, resource bounds, evidence,
  exclusions, and stop policy under the active authorization.
- [ ] Start from a fresh snapshot and fresh D1 paths; do not reopen or reuse the
  dirty store from the 2026-08-16 fatal.
- [ ] Reach replay and obtain initial exact oracle matches with zero reconciled
  mismatches, fatal flags, channel drops, and prefetch faults; preserve exact
  computed/matched/unreconciled/pending accounting.
- [ ] Starting at the first exact oracle match, run for 48 uninterrupted hours.
  If bm exits, restarts, OOMs, or
  halts fatally, leave it stopped, preserve evidence, and classify the run as
  failed; do not reopen its store.
- [ ] If healthy at 48 hours, send the recorded clean-stop signal, require final
  checkpoint publication and clean exit, reopen the clean store, obtain at least
  128 newly reconciled exact matches within two hours, and cleanly stop again.

### Follow-on work

- [ ] Add minimal `--snapshot-peer` and `--snapshot-peer-only` support on a
  feature branch after unchanged local-archive validation.
- [ ] Merge snapshot-peer support only after direct-peer and ordinary gossip
  bootstrap tests pass.
- [x] Branch the bm Agave 4.2.1 migration from the operator-accepted
  `v0.1-cleanup @ c2b3a38` base.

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
