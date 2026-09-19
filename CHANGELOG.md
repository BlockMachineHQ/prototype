# bm — changelog

## 2026-09-19/20 (D1 throughput campaign: 0.47 → 1.2–1.3 slots/s sustained)

- Nine gated iterations toward the operator's 2–3 slots/s target, each
  validated live on D1 (runs `bm-d1-pipe-5..15`):
  - `13df65f` perf: frontier-first bounded hint scan in the live runner
    (round-robin made the frontier wait a full pending rotation) —
    0.47 → 1.02 slots/s.
  - `fd68e0a`/`f21531a`/`20569b0` perf: repair gap-fill concurrency
    (512 target slots, 250 ms cooldown, redundancy 3→2, per-peer 0.8
    req/tick, 512-slot deep frontier probing) — supply now sustains a
    2,000+ slot completed runway; 1.0 → 1.29 slots/s.
  - `5ea41de` perf: coordinator settle overlaps next-slot execution
    (pre-published frozen identities) and roots batch at 8-slot lag.
  - `286cbc3` perf: same-tick re-gather after progressing steps.
  - `9174be9` perf: skip idle steps and gate repair-selection reinstalls
    (main thread had saturated at ~94% CPU re-running the policy pass).
  - `fedf7da` perf: parallel leader-signature verification at ledger
    admission (16-shred chunks on the verification pool).
  - `6c6d01a` perf: parent-independent slot preparation ahead of the
    frozen parent (gated on parent ledger data so child-first insertion
    cannot create parent placeholder metadata); attach-only critical
    path. In-flight duty 50% → 65%.
- Net sustained rate 1.17–1.29 slots/s (2.6×); clean checkpoints on every
  stop; D1 left with a clean resumable store.
- Boundary re-confirmed with fresh evidence: `process_single_slot` p50
  554 ms (~30% random ~86 KB index-read stalls in the acc-seam) caps
  linear replay at ~1.5–1.8/s on this host; the 2–3 target needs the
  acc-seam read-path workstream and/or the native preparation/verification
  seam (pinned-fork decision).
  Evidence: `docs/reports/2026-09-19-d1-throughput-campaign.md`.

## 2026-09-19 (depth-2 fresh-run validation on D1; in-flight re-arrival fix)

- `d64711a`/`03ef2d5` fix: duplicate-version or re-emitted completion hints
  for an executing slot hit driver admission's in-flight identity gate and
  fatally ended the live session (observed on the first worker completion of
  a fresh D1 run at `7333c7c`). `Feed::step` now defers such candidates
  until the attempt settles; regression drives exact and conflicting
  re-arrivals through the in-flight window. Local and D1 gates green.
- Fresh depth-2 D1 run at `03ef2d5` (jito, 12 GiB view, pinned snapshot
  peer): healthy end to end — execution floor unchanged (511–614 ms/slot),
  zero dropped attempts, duplicate confirmations ~2 s behind, clean stop
  with published checkpoint; D1 store left clean at root ≈ 448,427,65x.
- Measured verdict: catch-up is supply-bound — 0.47–0.48 slots/s over two
  10-minute windows, pipeline in-flight never reached 2 (repair fills the
  backlog frontier sequentially; jito supplies only the live tip), gap grew
  against ~3.8/s production. Depth ≥2 cannot change the rate until supply
  reaches the ~1.5–1.9/s execution ceiling.
- Context: the operator's depth-1 default run died on the known 4 GiB
  view-budget exhaustion (run-9 class); failed-run artifacts (incl. a 531 GB
  unclean ledger) were removed within the authorized fresh-run task after
  the fail-closed `FreshSnapshotRequired` refusal.
  Evidence: `docs/reports/2026-09-19-d1-pipeline-depth2-fresh-run.md`.

## 2026-09-19 (D1 pipeline-depth-2 resume: structural pass, repair starvation, dirty store)

- `4cd2126` deployed on `bm-eu-d1`: full D1 `make gate` green; clean run-17
  store resumed with the turbine profile plus `--replay-pipeline 2`.
- Pipeline validated structurally (workers engaged, zero dropped attempts,
  roots/refresh/publication clean, per-slot execution floor unchanged) but
  throughput was unmeasurable: at the ~115k-slot resumed gap, repair
  completes frontier slots at ~0.02–0.06 slots/s (two 10-minute windows:
  29 and 11 executed; pending hints concentrate at the live tip). The
  1.2–1.3/s baseline came from a ~15k gap; bm-shred/repair is untouched by
  this revision.
- `make stop` failed with the documented crawl symptom
  (`native confirmed-root drain timed out`, exit 1); no checkpoint
  published; the D1 store now carries a dirty marker and is excluded from
  reuse pending an operator decision.
  Evidence: `docs/reports/2026-09-19-d1-pipeline-resume-starvation.md`.

## 2026-09-19 (concurrent replay slot pipeline; locally gated)

- Landed on `bm-native-driver-cutover`: bounded asynchronous replay pipeline
  in `lib/replay`, **default depth 1 keeps the historical fully-serial slot
  path** (inline execution, unchanged semantics).
  - `lib/replay/src/execution.rs`: replay split into `admit_child`,
     `AdmittedSlot::execute` (pinned native `process_single_slot` plus both
     execution/verification joins, runnable on any thread) and settlement
     (`finish_admitted`/`fail_admitted`/`drop_admitted`/`poison`). A panic
     during child construction/insertion latches the coordinator without
     touching the poisoned fork lock. `replay_slot`/`replay_child` remain
     synchronous wrappers.
  - `lib/replay/src/notifications.rs`: vote/status captures keyed by slot;
    multiple attempts interleave on the shared native senders; unknown/late
    messages remain fail-closed exactly as before.
  - `lib/replay/src/driver.rs`: `replay_window` split into
    `admit_window`/`execute_attempt`/`complete_window` with in-flight
    tracking, pipeline capacity, ledger-prune protection for in-flight
    slots, a quiescence guard for replacement retirement, and
    drop-without-publication for attempts whose Bank a concurrent root
    application pruned off the rooted lineage. The driver ledger is
    `Arc<Blockstore>` (session scratch shared with workers).
  - `lib/replay/src/feed.rs`/`live.rs`: `Feed::step` takes a candidate
    batch, admits up to the pipeline bound, executes inline at depth 1 and
    on bounded `bmSlotReplay{slot}` workers at depth >1, and settles
    completions at the start of every step. `Live` gathers up to
    `--replay-pipeline` candidates per tick and gates explicit
    replacements on `pipeline_quiescent`; `checkpoint_ready`/
    `into_checkpoint_root` require an empty pipeline; worker panics convert
    to terminal `Interrupted` and `Feed::abort` joins workers.
  - `bin/bm`: `--replay-pipeline`/`REPLAY_PIPELINE` flag (default 1); new
    metrics `bm_replay_pipeline_in_flight_slots`,
    `bm_replay_pipeline_dropped_total`.
- New regressions: driver split-API sibling overlap with reverse-order
  settlement; feed pipeline-2 (concurrent sibling admission, root
  application under flight, worker failure latch, drained checkpoint); live
  pipeline-2 admission/drain through clean shutdown; collector interleaving.
- Full local `make gate` green (fmt, provenance, check, strict clippy,
  tests, release build). The known-flaky genesis loopback test failed once
  under first full-gate load and passed focused and on gate retry (same
  behavior with the changes stashed).
- Boundary carried from the approved plan: attempts require frozen parents,
  so a linear catch-up chain still serializes on the measured
  `process_single_slot` latency floor; depth >1 overlaps sibling forks and
  preparation/settlement only. Sustained-rate effect is unmeasured on live
  hosts; D1 depth-2 validation is the next step (see the D1 resume entry
  above: structure validated, throughput measurement requires a small-gap
  or fresh near-tip run).

## 2026-09-18/19 (first live Linux/turbine run of the native cutover, D1)

- Landed on `bm-native-driver-cutover` through `eab2ef0`, live-validated on
  `bm-eu-d1` in turbine ingress with repair-driven catch-up:
  - `c4bb9a5` ops: opened TVU UDP 8000-10000 in the shared nftables source
    (applied on D1 only).
  - `c88f4f7` fix: bounded WOULDBLOCK retry in `acquire_exclusive_lock`
    (posix_spawn/fork children extend dropped flocks until exec; ~30%
    parallel-store-test flake on Linux, 0/30 after) and RLIMIT_NOFILE
    soft→hard raise at bm startup.
  - `05330ce` fix: wildcard `--gossip-host` now advertises the
    entrypoint-discovered public IP (turbine TVU setup previously exited
    fatal after base admission).
  - `666cf3e` perf: seam `Mutex`→`RwLock` for read-only account paths.
  - `ed2b3d6` perf: O(1) account-view byte accounting (per-State cached
    totals, exact deltas at every write-lock mutation) — handler store()
    previously scanned all views' maps (~47 tasks/s ceiling).
  - `b44b5eb` perf: bounded LRU of decoded disk account reads in the seam
    (evicted on every durable write; bytes count toward `used()`).
  - `94b2672`/`ec6ce52`/`a24eff7`/`eab2ef0` diag: live wait/slot/phase
    timing instrumentation and the `BM_EXECUTION=rayon` comparison hatch.
- Observed live: ~1.2–1.3 sustained slots/s (from 0.02/s at first light);
  `process_single_slot` ~525–790 ms at ~1.5k tx/slot is the serial floor
  (rayon comparison 1.12/s); >3 slots/s needs overlapping slot pipelines.
  4 GiB view budget exhausted during fast catch-up — D1 now launches with
  12 GiB and 32/256 MiB index/base Linux prefetch. Clean checkpoints
  verified on every healthy `make stop`; a clean resumable store remains
  on D1. Full local and D1 `make gate` green at the tip.
  Evidence: `docs/reports/2026-09-18-d1-turbine-native-cutover-live.md`.

## 2026-09-18 (D1 restored as active test/diagnostic host)

- Operator decision: `bm-eu-d1` is again an active operator-managed host with
  the same standing access as P1 — read-only inspection by default, and
  checkout/gate/run/stop work in `/home/bm/prototype` for tests and non-soak
  diagnostics. Sustained soaks remain on A1.
- Removed the special historical D1 store-closure carve-outs from
  `CLAUDE.md`, `STATUS.md`, and the D1 machine page; D1 stores are now governed
  by the ordinary clean-only data-state rules. The `snapshot` alias stays
  historical; the canonical name is the only access name.
- Updated `CLAUDE.md`, `docs/development/hosts.md`, `docs/README.md`,
  `docs/machines/bm-eu-d1.md` (rewritten as an active machine page), and
  `STATUS.md` (new dated entry; D1-STATE row and host-policy bullets updated).
- Refreshed D1 machine facts with a bounded read-only SSH inspection
  (2026-09-18): Netcup KVM `RS 4000 G12`, Debian 13 (`trixie`), kernel
  `6.12.107+deb13-amd64`, 12 vCPU AMD EPYC 9645, 33,653,682,176 bytes RAM
  (31.34 GiB, no swap), 1-TiB ext4 root; `/home/bm/prototype` checkout present
  and no `/home/bm/.blockmachine` runtime directory. No D1 runtime state,
  processes, or stores were changed.

## 2026-09-15 (gossip capacity pressure bounded and non-fatal, local)

- Diagnosed the a1 `1b68c78` fatal `Error: Terminal` exit: post-restart CRDS
  backlog overflowed the 262,144-key parked-vote caps within ~4 s of live
  replay, and the capacity refusal latched the driver/feed terminal while
  `Live::tick` swallowed it as droppable pressure; the next feed call exited
  with bare `FeedError::Terminal` and no logged cause.
- `Driver::observe_gossip_transactions` now unlatches before returning the
  remaining `Gossip::process` capacity errors (batch-size, `latest` voter
  caps); `Live::tick` drops such batches with a 1/s-throttled warn beside the
  existing drop counter. All non-capacity failures keep latching.
- `Gossip.retained` and `Driver.pending_gossip` are slot-keyed bounded caches:
  at the cap they evict highest-slot entries to admit nearer evidence and
  count the drops; neither set is protocol state and native confirmation
  logic is unchanged. New series `bm_votelistener_parked_evicted_total{set}`,
  `bm_votelistener_retained_keys`, `bm_votelistener_pending_gossip_keys`.
- Regressions at driver/feed/live level, including the exact a1 sequence
  (swallowed capacity then continued ticks, execution and unchanged root).
  Full `make gate` passed **373 tests, 2 ignored**, strict Clippy and release
  build; one initial gate run hit the known flaky genesis loopback timeout
  and passed on retry. Landed as one commit: unlatch-only would have traded
  the fatal exit for a catch-up livelock.
  [Report](docs/reports/2026-09-15-a1-gossip-capacity-terminal.md).

## 2026-09-15 (native incremental archive inventory compatibility, local)

- Reproduced the operator's post-merge interval error by correcting archive
  fixtures to serialize all native storages before filtering incremental files,
  matching pinned Agave `ff6499c632` `archive_snapshot_package` ordering.
- `View::pristine_archive` now excludes incremental metadata entries at/below the
  full slot from expected archive inventory. Future-slot rejection includes
  archive kind, snapshot/full slots and offending storage slot/id. Exact landed
  file and account-image verification remain enforced.
- Acquisition coverage asserts both pre-base and exact-base metadata references;
  local and loopback HTTP restore/checkpoint paths pass with production-order
  archives. Added missing incremental-file rejection and full/incremental
  future-storage rejection before opening output. Account-seam snapshot fixtures
  now also serialize the complete native inventory.
- Validation: corrected fixture failed with the original runtime error before the
  fix, then passed. Initial new-test compile errors (SlotLeader and seekable
  decoder input) and fixture setup failures (unrooted future storage and absent
  exact-base storage) were corrected. Final `make gate` passed **369 tests,
  2 ignored**, formatting, provenance, all-target check, strict Clippy and release
  build. Its first attempt stopped at the existing genesis loopback peer's
  `read_line` timeout (`WouldBlock` at `genesis_test.rs:38`); focused retry and the
  subsequent complete gate passed without changes to that test.
- No dependency changes or host/runtime-store operations. The original archive
  and running revision were not supplied, so this is deterministic local
  compatibility evidence, not a live retry result. Current incident state belongs
  in `STATUS.md`.

## 2026-09-15 (post-cutover workspace, naming and test cleanup)

- Removed `experiments/`, `lib/carve/`, `lib/parity/`, their offline binaries and
  fixtures, and the uncalled shred vote tally. Renamed the production account
  integration to `lib/acc-seam` / `bm-acc-seam`; low-level `bm-store` is unchanged.
- Renamed the sole replay modules/types and executable bootstrap by responsibility.
  Removed the old snapshot reconstruction APIs while retaining BM discovery,
  streaming extraction, scatter/merge, integrity checks and Agave Bank restore.
- Consolidated unique experiment tests into acc-seam and replay, using production
  archive attachment and public replay APIs. Removed transfer-proof scaffolding,
  redundant continuations and repeated upstream algorithm checks. Merged the
  retired standalone bank-capture harness's producer assertions into executable
  tests. Retained allocation, partial-write, lifetime, shutdown and independent
  AccountsDb controls.
- Renamed the account-view CLI/environment setting and four replay metric families;
  updated dashboard v27, profiler and Yellowstone consumers. Added lightweight
  production source provenance to `make gate`; pruned 39 unused workspace dependency
  declarations and the conformance-only dependency edge. Agave patches and all
  surviving external package identities are unchanged; persistence bytes and
  the latest genesis acquisition/fallback behavior are preserved.
- Actual local validation: `make gate` passed **368 tests, 2 ignored**, formatting,
  all-target check, strict Clippy, source provenance and release build. Additional
  checks passed: provenance regressions 4; profiler tests 23 and two self-tests;
  Yellowstone supervisor 10 and Rust 6 unit/2 CLI; dashboard 129 queries/99 metric
  families including PromQL parsing. Initial manifest-integration and private-test
  API compile failures were fixed before these passes.
- Net Rust reduction **9,853 lines (18.16%)**, accounting for relocated tests;
  separately removed 9,134 lockfile lines and 3,721 fixture-data lines. No remote
  hosts or runtime stores touched. Detailed methodology and remaining acceptance
  boundaries: [cleanup report](docs/reports/2026-09-15-post-cutover-cleanup.md).

## 2026-09-15 (genesis download diagnostics and gossip fallback, local)

- Fixed the operator-reported missing staged `genesis.bin` failure: call pinned
  Agave download/unpack functions explicitly so HTTP/transport errors survive,
  then reuse its genesis/RPC hash checks with fetching disabled. The original
  download error cannot be recovered from the supplied log.
- Genesis candidates now append deduplicated gossip RPCs after preferred snapshot
  peers. Snapshot selection stays retained; `--snapshot-peer-only` excludes the
  broader fallback. No dependency versions or pins changed.
- Seven focused genesis tests pass, including a new loopback snapshot-peer 404
  to gossip-peer success regression and pinned-only 404 error preservation with
  no cache publication. Full `make gate` passed **467 tests, 2 ignored**,
  formatting, all-target checks, strict Clippy and release build. No host run.

## 2026-09-15 (automatic genesis acquisition, local)

- Mainnet startup now defaults to the canonical genesis hash and a hash-keyed
  cache. Missing genesis uses existing RPC candidates and pinned Agave
  `download_then_check_genesis_hash`; verified staged bytes publish without
  overwriting existing input. Cached genesis loads without discovery/RPC, while
  invalid local genesis is preserved/refused before account-store admission.
- Network bootstrap retains its snapshot discovery and gossip connection across
  genesis acquisition. Local snapshot/resume can fetch missing genesis without
  requiring a current snapshot from the peer. Genesis CLI/env overrides remain.
- `cargo test -p bm genesis --offline` passed six focused tests, covering defaults,
  overrides, loopback download/fallback, archive/RPC hash mismatch, malformed
  archive, cache reuse, local-input preservation, cancellation and pre-store
  rejection. Full `make gate` passed **466 tests, 2 ignored**, formatting,
  all-target checks, strict Clippy and release build. The first gate attempt
  exceeded the shell's 200-second limit during tests; the longer rerun passed.
- Cargo.lock adds only direct BM dependency edges; all package versions and
  source pins remain unchanged. No host/live validation was performed. The
  inherited archive timeout/cancellation boundary is recorded in `STATUS.md`.

## 2026-09-15 (native executable, selection/checks and legacy removal, local)

- Published production-shared Agave commitment/confirmation and replay-selection
  seams, native block identity, landed duplicate helpers and snapshot metadata
  accessors. Final immutable dependency pin is `ff6499c63276476a4a4d378132b67b5897243e77`.
  BM uses the actual native Tower/HSF/progress and vote-listener/duplicate code;
  full `solana-core` is a build dependency without starting validator services.
- Wired native full/incremental acquisition, verified local genesis input,
  installed scheduler, root-derived ingress, repair, fanout, worker supervision
  and joined checkpoint persistence into `main.rs`. Resume checks native identity
  and the new application contract before dirtying a clean store. Legacy and
  interrupted stores are preserved/refused; no migration is added.
- Removed the SVM-direct replay engine, adapted Tower, legacy epoch reconstruction,
  executed-vote oracle and oracle checkpoint state. Replay source dropped from
  68,561 to 8,577 physical lines including tests. Native execution/status and
  external-store contract fixtures remain; obsolete implementation-copy tests are
  deleted rather than counted as native coverage.
- Review fixed confirmed ancestor notification order with a real-shred negative
  control, partial spool cleanup, pre-mutation block-ID checking and gossip join
  ordering. Frozen duplicate replacement is automatic; dead-bank/ancestor-hash
  recovery remains outside BM's fail-closed execution adapter.
- Dashboard v26 removes obsolete engine/oracle views and exposes four native
  boundary metric families. Validated 129 PromQL queries and 99 emitter-backed
  metric families. Startup flags now require genesis directory/hash; native-view
  budgeting replaces the old replay read-cache flag.
- Final `CC=/usr/bin/clang CXX=/usr/bin/clang++ make gate` passed **461 tests,
  2 ignored**, formatting, all-target checks, strict Clippy and release build.
  This includes replay55, binary36/1 ignored, native-store48, snapshot58 and
  shred103. Initial full-gate failures found an obsolete cross-crate status-cache
  fixture and an unused method in the external-store fixture; both were fixed.
- Dependency audit preserved all 749 baseline registry identities/checksums;
  70 added identities are reachable through native core. No registry version
  upgrade was required. The operator subsequently authorized BM commit/push on
  `bm-native-driver-cutover`. No host deployment, live or 32-GB acceptance.
  [Detailed evidence and remaining boundaries](docs/reports/2026-09-15-native-executable-cutover.md).

## 2026-09-14 (native installed scheduler and persistent captures, local)

- Added `NativeExecution::Unified` to driver/feed construction using Agave's
  production scheduler pool and the same vote/status sinks used by verification.
  The handler count is explicit; native cache/pooling policy and dependency pins
  are unchanged. Replay directly depends on the already-pinned scheduler crate.
- Replaced per-slot channel/thread creation with shared bounded persistent
  collectors for both native execution modes. Explicit capture fences follow
  native execution and verification joins; early Freeze/BankComplete messages
  cannot authorize publication. Overflow continues draining native sends.
- Root handoff first tears down native pool ownership, then validates idle capture
  state and joins both collectors. Late idle messages and unfenced attempts refuse
  clean shutdown. Driver field order keeps collectors alive during native teardown
  on error/unwind.
- Unified scheduler fixtures 3 passed, the focused `native_` selection passed 76,
  and strict all-target replay Clippy passed. Full `make gate` passed, including
  replay 524/2 ignored and the production release build. Added six tests covering
  real native scheduler execution, rejection/overflow, repeated roots/checkpoint,
  persistent-sender fences and late/unfinished capture refusal.
- Bootstrap remains deferred; executable adoption and legacy-engine deletion are
  still open. [Scope and evidence](docs/reports/2026-09-14-native-scheduler-capture.md).

## 2026-09-14 (native steady-state runner and joined checkpoint, local)

- Added `NativeLive` over an already-initialized native feed: bounded completion
  hints, exact window revalidation, missing-parent/capacity retention, explicit
  replacement reauthorization, native leader/admission publication and gossip
  intake under the existing feed's root/repair/publication ownership.
- Added a verification-only native gossip producer; the existing application
  listener now shares its verifier. Removed the old local verifier and moved the
  common forward-window helper out of the legacy feed. Dependency identities did
  not change; replay gains existing genesis/sanitize dependencies, and the binary
  needs sanitize only for its verifier tests.
- Added producer-group supervision, stop/join cleanup and joined-only native
  checkpoint persistence. The existing oracle bytes and native oracle identity
  share the Bank/status/account clean generation. Shred-stage joins now propagate
  worker panics after all joins, and the application refuses checkpoint on failure.
- Final lifecycle review fixed completion/gossip receiver retention through input
  joins, preventing normal downstream closure from looking like premature decode
  failure. A regression checks the last producer send at the pre-stop boundary.
- Native live fixtures 11, shred lifecycle 1 and application gossip 17 passed.
  Final `make gate` passed, including replay 518/2 ignored and shred 103. Earlier
  lint/import/serialization compile errors were corrected; the first full gate's
  200-second tool timeout was followed by a successful 600-second-bounded rerun.
- Bootstrap was explicitly deferred. The application remains on its legacy
  constructor/feed; full engine deletion and installed unified-scheduler wiring
  are not claimed. [Implementation and evidence](docs/reports/2026-09-14-native-live-runner.md).

## 2026-09-14 (native repair and bridge publication, local)

- Committed native archive acquisition as `e446d52`.
- NativeFeed now installs exact HSF/window-generation repair projections after
  steps/root refresh. Retired invalid versions and attested descendant replacement
  targets remain bounded and survive executable retirement until resolution/root.
- Added feed-owned native Bank publication and rooted-account fanout through
  charged native-store write receipts. Confirmation notifications precede root
  pruning; root batches wait for native receipts and ingress refresh, then emit
  in slot order before their root events. Partial roots cannot validate receipts.
- Added served-confirmed root/dump protection and stopped-serving root drain.
  Publisher-owned cached selections keep drain publication independent of public
  moving-bank read refusal. Unrooted served obligations prevent checkpoint handoff.
- Focused native feed 10 and root receipt 1 passed. Full `make gate` passed,
  including replay 507/2 ignored, strict Clippy and production release build.
  The first gate stopped on test-module placement Clippy; extraction to a dedicated
  test module fixed it. Executable adoption/legacy deletion remain open.
- Evidence: [native repair/publication](docs/reports/2026-09-14-native-repair-publication.md).

## 2026-09-14 (native archive acquisition continuation, local)

- Committed the existing native feed/store/checkpoint integration as `d532e29`.
- Added native local and streaming full/incremental acquisition, production
  inventory verification and Bank restoration over BM scatter/merge. The native
  path constructs no AccountsDb and no legacy stake capture.
- Bound registry identities, logical lengths and latest winner locations to
  native metadata; verify account LT hash, capitalization and data length.
  Refuse existing extraction output and preserve failed acquisition.
- Local `make gate` passed (format/check/strict Clippy/release tests/build).
  Native-store archive tests: 3 passed. Extended named-archive fixture including
  loopback streaming and wrong-base refusal: 1 passed; subsequent snapshot
  all-target strict Clippy passed. Application adoption/legacy removal are open.
- Evidence: [native archive acquisition](docs/reports/2026-09-14-native-archive-acquisition.md).

## 2026-09-14 (native replayer integration gate, local)

- Integrated exact original-shred export/admission, `NativeDriver`, native policy
  inputs and the exclusively owned `NativeFeed` with the existing selected-lineage
  oracle. Root and duplicate retirement coordinate native Bank ownership, exact
  ledger purges and bounded evidence; checkpoint handoff returns matching native
  root and oracle metadata. Native root application now prunes the program cache
  before BankForks root publication, matching pinned Agave production ordering.
- Review corrected speculative epoch publication, residual checkpoint ledger
  metadata and the narrower native simple-vote oracle population. Regressions
  preserve root-only stake authority, same-ledger child re-admission and successful
  native-parser legacy/v0 oracle capture. Final focused review found no concrete
  correctness blocker in these fixes or exact duplicate replacement.
- Final `make gate` passed **955 top-level tests / 4 ignored**, including replay
  **502 / 2 ignored**, formatting, workspace check, strict Clippy and production
  release build. Four nested subprocess pass lines are excluded from that total.
  The initial 120-second gate attempt was terminated during native snapshot tests;
  the complete rerun used a longer tool deadline and passed.
- Application live feed/bootstrap/shutdown adoption and old-engine deletion remain
  open. No commits, deployment or host observations were made.
  [Integration boundary and validation](docs/reports/2026-09-14-native-replayer-integration.md).

## 2026-09-14 (explicit native duplicate replacement, local)

- Added `NativeFeed`/`NativeDriver::propose_replacement` and
  `retire_replacement`, with exact descendant-set revalidation, commitment
  duplicate-hash authorization, confirmed-lineage and rooted-ledger refusal.
  Native leaf retirement runs deepest first, followed by Exact ledger purge,
  matching progress/capture/window retirement and a repair-refresh handoff.
  Pending replacement inputs reserve bounded Bank admission positions; only the
  selected parent/originals can replay and the frozen hash must match before
  admission/publication. Stale root proposals refuse before oracle callbacks.
- Preserved pinned Agave `54461e5` duplicate semantics: production
  `core/src/consensus.rs:1033–1090` requires historical HSF invalid ancestry for
  rollback; `core/src/replay_stage.rs:2018–2335` dumps executable ownership and
  progress. No `split_off`, HSF history reset, Tower reset, Agave or native
  coordinator changes. Native same-hash readmission collects fresh statistics;
  the legacy selector's purged-key refusal remains strict.
- Added exact native oracle capture retirement, refusing staged root
  authorization and preserving persistent oracle bytes/evidence/accounting.
  Seven regressions cover real native sibling replacement after branching
  descendants, independently computed target hashes and actual commitment
  votes, old external pins, stale plans/root proposals, rooted/confirmed
  refusal, wrong-hash publication refusal and fresh same-hash BankId captures.
- `cargo test --locked -p bm-replay --lib native_ -- --test-threads=2` passed54;
  `shadow::tests` passed27. After the pending-position budget refinement,
  `native_driver::tests` passed16 and the integrated `authorized_replacement`
  regression passed1. Strict all-target replay Clippy and scoped rustfmt checks
  passed. Initial attempts corrected a non-Copy test snapshot, an underfunded
  fixture payer and an assertion expecting a second Tower vote at the same slot;
  the production already-voted-slot refusal is preserved. No commits or host runs.

## 2026-09-14 (native driver oracle-capture review fix, local)

- `native_driver.rs` now captures oracle evidence through a separate bounded
  `TransactionStatusSender`, concurrent with native execution and joins. Uses
  pinned Agave `54461e5` success semantics and first-instruction vote parser;
  preserves simple-vote-only commitment intake. Native transaction indexes order
  retained votes; exclusive attempt ownership and the successful replay result
  bind batches to the actual BankId, with native Freeze identity cross-checking.
- Real TowerSync plus extra-instruction legacy/v0 fixtures reach the existing
  oracle threshold without advancing commitment. Instruction-error, fees-only,
  bad-PoH and bad-signature controls reject evidence. Drain controls cover bounds,
  wrong slot/BankId, missing freeze, duplicate index and fresh-attempt isolation.
- Local native-driver tests13 and broader `cargo test -p bm-replay native_ --lib`
  tests47 passed; strict all-target replay Clippy passed. Initial fixture compile
  errors and an underfunded transfer control were corrected before these passes.
  No commits or remote runs.

## 2026-09-14 (native bridge adapter, local)

- Added `native_bridge::bank_snapshot` over the exact frozen external account
  pin and a read-only native recency wrapper. Kept the old bridge snapshot
  constructor and its validity semantics; no Agave changes or queue reconstruction.
- Native bridge fixtures2, existing bridge tests29 and native-driver tests9
  passed; strict replay/bridge all-target Clippy and scoped formatting passed.
  [Details and corrected validation attempts](docs/reports/2026-09-14-native-bridge.md).

## 2026-09-14 (native storage promotion and checkpoint integration, local)

- Promoted the external account backend to `lib/native-store`; the paired harness
  shares its source and the ordinary workspace gate runs all43 native fixtures.
  Finite acquisition proof and fault injection remain development-feature APIs.
- Added native Bank/status checkpoint serialization, clean-store reopen and a
  consuming native replay root handoff that joins scheduler ownership. Dirty,
  closed and failed lifetimes cannot publish another clean checkpoint; frozen
  readers survive successful session closure.
- Published the operator-approved Agave decoder seam in `f71c700` and production
  metadata accessors in `54461e5`; updated production Cargo pins, lock and source
  provenance to the latter. Native decoding, complete-file checks and snapshot
  serialization remain shared with Agave production callers.
- Final no-override `make gate` passed914 tests/4 ignored, including release build.
  Real-entry restart, native pool teardown, failure refusal and repeated snapshot
  checkpoint/epoch continuation are covered. Live feed/bootstrap cutover and
  old-driver deletion remain incomplete.
  [Evidence and corrections](docs/reports/2026-09-14-native-store-checkpoint.md).

## 2026-09-14 (native cutover branch and exact identities)

- Committed the prior native replay/scheduler and metric retirement work as
  `630b4f8`, then created `bm-native-driver-cutover` at operator request.
- Added exact native frozen Bank lookup, parent admission and root selection,
  plus descendant-first leaf retirement through native clear-bank semantics.
  Same-slot/equal-hash replays reject stale BankIds; external account pins retain
  old values through replacement and rooting.
- Paired replay12, production check, focused production/paired strict Clippy,
  changed-file formatting and diff checks passed. Full live cutover is pending.
  [Evidence and limits](docs/reports/2026-09-14-native-replay-identities.md).

## 2026-09-14 (native replay scheduler/events and metric retirement, local)

- Wired native installed-scheduler ownership and native replay vote, transaction
  status and entry notification sinks into `native::NativeReplay`. Explicitly
  drain both execution and verification on early errors; native unwind leaves
  the coordinator terminal instead of exposing an interrupted Bank.
- Added native scheduled success/rejection/continuation and teardown tests, real
  TowerSync output through one-element concurrently drained channels, status and
  entry ordering/identity checks, and native-admission panic refusal.
- Removed four BM metric families for native cache/VM internals, their TLS timing
  aggregation and cache sampling, and the corresponding dashboard panels/queries.
  Dashboard v24 retains BM execution boundaries, account I/O and fidelity views.
- Paired experiment37 passed (replay10), strict Clippy/formatting passed; full BM
  gate871 passed/4 ignored, release build included. Three obsolete metric tests
  and one ignored metric benchmark retired; protocol regressions remain.
  [Failure diagnosis, source identity, measured reduction and limits](docs/reports/2026-09-14-native-replay-scheduler-metrics.md).

## 2026-09-14 (lib/replay native Bank first slice, local)

- Added `native::NativeReplay`: frozen-root initialization, complete-slot and
  Bank-count admission, exact native parent construction, production ledger
  verification/execution/freeze and caller-selected native root application.
  Early errors drain asynchronous verification and remove the failed candidate.
- Added seven paired bm-store/native replay regressions using genuine entry/shred
  fixtures and an independent AccountsDb-backed production replay control.
  Includes successful and failed instructions, invalid PoH/signatures/ticks,
  duplicate transactions, chained block mismatch, old readers and partial-root abort.
- Full experiment34 passed; experiment strict Clippy/formatting and full BM
  gate874 passed/5 ignored, including release build. Production module compiles
  at63bca54; paired external storage tests use unchanged Agave d87c816.
  Live feed cutover, native restart and resource acceptance remain open.
  [Source identity, commands, failures and limits](docs/reports/2026-09-14-native-replay-first-slice.md).

## 2026-09-14 (paired boundary source publication)

- Committed Agave backend/root/snapshot seams at
  `d87c81640020fe23dd77db3d1848a20f39621fb9` on `bm-4.2.1-storage-boundary`;
  recorded the exact paired checkout in the BM experiment instructions.
- Prepared the tested BM native-reuse/store/experiment changes and source-qualified
  reports on `bm-agave-boundary`. Production pins and tested runtime bytes remain
  unchanged by publication; validation scope is recorded in the P1 reports below.

## 2026-09-14 (paired native snapshot seam and P1 pass)

- Added native external snapshot stream attachment using shared production
  decoding, full/incremental field collapse, Bank reconstruction and verification.
  Complete-file caps/consumption are now shared with the native file path; full
  and incremental trailing-byte/oversize tests reject before provider initialization.
- Preserved frozen restore semantics: native initialization reconstructs caches,
  not account writes. BM independently poisons one-shot failures before callbacks.
- P1 completed11 approved steps:64 focused tests/doctests passed, including27
  experiment tests and the new Linux prefetch regression, plus strict store,
  experiment and native runtime Clippy/checks. Verified all2,003 source hashes
  before and after. No full-core/mainnet/production acquisition acceptance claim.
- P1 default checkout remains521cdab, no BM/build process, default data absent;
  isolated artifacts and prior evidence preserved. Production pins unchanged.
  [Native seam](docs/reports/2026-09-14-native-snapshot-seam.md),
  [P1 source-qualified validation](docs/reports/2026-09-14-native-bank-snapshot-p1.md).

## 2026-09-14 (pristine prefetch configuration)

- Passed `account_budget != 0` through pristine base loading to retain the registry
  required by Linux account prefetch, preserving strict sidecars and default cost.
- Added a Linux-gated public-opener budget/read regression; local pristine4,
  strict store Clippy and formatting passed. Linux execution remains pending.
- Documented the pre-dirty-marker cross-API failure limit without changing recovery
  behavior. Prior reports remain unchanged.
  [Follow-up and Linux command](docs/reports/2026-09-14-pristine-prefetch-config.md).

## 2026-09-14 (snapshot attachment review corrections)

- Added opt-in bm-store pristine opening that acquires the ordinary lifecycle
  lock before classification and never imports checkpoint/delta state or repairs
  jump sidecars. Ordinary runtime opening retains its prior behavior.
- Added a constant-scratch borrowed scanner validating all index shard/order/
  uniqueness/key bindings and every jump sample. Base point-read key mismatch now
  returns corruption in release builds as well as debug builds.
- Bound experiment attachment to a separately captured native source-transfer
  proof, including latest modification slots and independent conversion file
  identities. The BM representation is explicitly distinct from the native
  serialized storage set. Added rename, equal-write, tombstone, race and allocation
  regressions; pre-admit verification scratch before opening the input.
- Corrected native restore to `Read + Seek` and zero initialization stores. The
  former nonempty initialization-delta support claim was incorrect; snapshot root
  store callbacks now fail terminally. Earlier reports remain immutable.
- Final experiment27 and strict Clippy passed; focused store4 and full BM
  gate874/5 ignored passed. No native edits, dependency/pin changes or host work.
  [New follow-up evidence and exact limits](docs/reports/2026-09-14-native-bank-snapshot-review-fixes.md).

## 2026-09-14 (native Bank pristine disk snapshot experiment)

- Extended the isolated adapter with zero-copy native hash verification of actual
  immutable disk winners, pristine-only attachment, continuous store locking,
  dirty-before-reconstruction invalidation and a one-shot native restore wrapper
  that poisons on input errors as well as initialization failures.
- Initial BankForks publication receipts the already-present snapshot root without
  replaying genesis or copying base accounts into the delta. Native initialization
  writes, when present, use the normal root barrier's own-write suffix.
- Native SnapshotPackage/production serializer and AppendVec writer fixtures cover
  full3, merged full3/incremental7, selected roots/old readers, native modification
  slots, input rejection, prior runtime refusal and continuation through145.
- Whole isolated suite22 passed (all prior14 + new8), strict all-target Clippy and
  formatting passed with no native-source or production dependency changes.
  Checkpoint/reopen and active-reward snapshot restoration remain deferred.
  [Evidence and exact control distinction](docs/reports/2026-09-14-native-bank-snapshot-attachment.md).

## 2026-09-13 (native Bank / single-version root experiment)

- Added isolated `experiments/native-bank-store` with a real native Bank backend
  over one AccountsStore and bounded, flat in-memory fork/reader views. Paired
  Agave working source supplies shared account dispatch, native genesis/child
  execution, freeze and an external root barrier before BankForks publication.
- Review fixes cover terminal root poison, dirty marking before genesis, reserved
  preflight read scratch, registry capacity reclamation and released-view guards.
  Native frozen readers have a read-only pin; raw backend providers remain trusted.
- Local adapter14 and native backend/root fixtures passed. P1 adapter14,
  backend7, BankForks14 and pin doctests2 passed; experiment strict Clippy and
  native production check passed, with corrected native strict Clippy passing on
  the second approved attempt after the first exposed a collapsible-if lint.
- P1's old run/data were ended/removed by the operator, then absence verified.
  Isolated source manifests and both attempts are preserved; no mainnet run or
  production dependency update. Local full-core check remains blocked by native
  RocksDB C++ compilation, not established caller compatibility.
  [Implementation](docs/reports/2026-09-13-native-bank-root-experiment.md),
  [P1 first attempt](docs/reports/2026-09-13-native-bank-p1.md),
  [P1 corrected pass](docs/reports/2026-09-13-native-bank-p1-retry.md).

## 2026-09-13 (D1 preparation-enabled diagnostic resume)

- Verified operator clean stop/checkpoint at446727345 on `6473117`; resumed the
  same store with128MiB index +128MiB payload preparation and wait attribution1,
  reducing account cache to3.75GiB to retain the4GiB combined configured budget.
- Confirmed PID1092630 replay/root progress and active flush-stage timings;
  mismatch/flush errors0, inherited oracle age-outs21. Warmed performance pending.
  [Launch and verification](docs/reports/2026-09-13-d1-prefetch-resume.md).

## 2026-09-13 (Agave boundary branches and direct native reuse)

- Created BM `bm-agave-boundary` from `6473117` and a clean paired Agave
  `bm-4.2.1-storage-boundary` worktree at the unchanged `63bca54` Cargo pin.
- Removed replay's private rent-transition and per-account hash implementations
  in favor of existing public native functions. Boundary regressions and full
  local `make gate` passed (replay465/3 ignored); first gate attempt hit the
  120-second tool deadline, then the complete rerun passed.
- Recorded the operator's 32-GB/native-first ownership direction and the concrete
  Bank-storage/root-publication and Blockstore-ingress investigation. The native
  backend remains a proposal; no deployment or measured performance claim.
  [Source matrix, decisions and validation](docs/reports/2026-09-13-agave-boundary.md).

## 2026-09-13 (selective delta reuse and cache accounting integration)

- Ported same-placement delta reuse from `84ee9ba` onto the combined storage/replay
  code, preserving current deferred segment sync and required-root preparation.
- Extracted shard-locked read-cache accounting from `c640bf4`. Strengthened the
  regression to check intermediate publication; restoring the old unlock ordering
  reproduced accounted0 versus expected117 bytes.
- Full local `make gate` passed868 tests/5 ignored (replay463/3, store50/1).
  Paired workspace-backed benchmark passed; median slab write time235.411→200.247ms
  against current deferred sync. Linux/live benefit remains unmeasured for this
  integration. [Selection rationale and complete measurements](docs/reports/2026-09-13-delta-reuse-integration.md).

## 2026-09-13 (combined replay/storage local and Linux gates)

- Committed storage as `b1f5c9d`, then merged night integration `fa1620f` and
  oracle expiry diagnostics `2688966` on `bm-replay-storage-integration`.
  Combined tested runtime is `10d03a5`; all native pins/provenance use63bca54.
- Local full gate863 passed/4 ignored; wait-enabled replay461/3. Isolated D1
  full gate871/4, including replay461/3 and store55; combined prefetch/SVM checks
  and wait-focused tests passed. Both macOS and Linux release binaries built.
- Cold two-job Linux validation was slow; a six-job release build completed
  in1m52s while the original full gate continued to completion. Live D1 binary
  remained unchanged. Combined live acceptance remains open.
  [Source review, exact commands, hashes and handoff](docs/reports/2026-09-13-replay-storage-integration.md).

## 2026-09-13 (storage candidate committed for replay integration)

- Preserved the opt-in index/payload preparation, required-root preparation,
  checkpoint buffering/sync fixes, fixture cleanup and bounded profiling tools
  on `bm-storage-uring` before combining with the independent night replay work.
- Rechecked local release store tests; historical Linux validation and exact
  deployed source identities remain in the dated storage reports below.
- Preserved compact evidence and write-shape input; nested raw run logs remain
  local under the existing report-log exclusion policy.

## 2026-09-13 (storage preparation validation and handoff)

- Corrected root membership preparation at the actual commit call site and added
  a72MiB integration regression. Full Linux gate passed (replay449/2 ignored,
  store55). Required root windows now stream through bounded io_uring buffers;
  optional preparation keeps its per-call limits.
- Measured128MiB index +128MiB payload preparation within the prior4GiB combined
  budget. Execution paging waits fell to0.009s/10s in the latest capture, with no
  matched flush paging wait. The completed five-minute pace3.032/s still lost
  ground and had two age-outs, so acceptance remains open.
- D1 remains live in `bm-base-io-4`; no recorder remains. A subsequent long sample
  was interrupted. All source changes remain uncommitted.
  [Measurements and exact handoff](docs/reports/2026-09-13-d1-base-prefetch/root-required/README.md).

## 2026-09-13 (explicit index/payload preparation and required-root correction)

- Added opt-in bounded io_uring/O_DIRECT index and immutable account-payload
  preparation. Reuses fixed aligned buffers, validates completion/EOF bounds,
  and publishes base values only while hot/delta/tombstone checks remain valid.
  Existing persisted layouts and dependency versions remain unchanged.
- Real Linux tests cover cancellation on unwind, buffer reuse, chunked EOF data,
  equality with mmap, and late-prefetch write/delete races. Latest full D1 gate
  passed (replay449 passed/2 ignored, store55).
- Short captures confirmed removal of targeted execution paging, but longer
  index-only throughput failed acceptance. An incorrectly wired root-cap change
  was corrected and covered through the actual commit path with72MiB of required
  index windows. Current candidate validation remains open.
  [Evidence and exact run identities](docs/reports/2026-09-13-d1-base-prefetch/README.md).

## 2026-09-13 (D1 cleanup, test-fixture memory and fresh bootstrap)

- Operator-selected old run clean-stopped and its ledger/base plus profiling,
  benchmark and debug intermediates were removed. Reclaimed612.4GB root disk and
  6.85GB RAM-backed test leftovers; compact evidence and exact source diffs retained.
- Fixed four driver fixture cleanup omissions and replaced the observer helper's
  forgotten worker/directory with owned cleanup. Observer16/driver69 checks and
  full local gate passed (replay448 passed/2 ignored, store46). Account-store fixture
  leftovers no longer remain after those checks; package versions unchanged.
- Fresh D1 bootstrap launched on the prior gated runtime, tracing off; extraction
  progressing, snapshot verification and replay acceptance pending.
  [Receipt, validation and current run](docs/reports/2026-09-12-d1-storage-clean-bootstrap/README.md).

## 2026-09-12 (measured io_uring write-shape experiment)

- Added an isolated Linux release example using the existing io-uring0.7.14 pin.
  Seven fresh-directory cases passed current-store or direct packed-byte readback.
  Direct batching outperformed depth1 but did not beat the current store's warm
  commit phase. Indexing/reclamation and representative read/cache pressure remain
  outside the experiment; no replay speedup claimed.
  [Inputs, exact cases and limitations](docs/reports/2026-09-12-d1-storage-io-experiment/README.md).

## 2026-09-12 (D1 storage profiling and first improvements)

- Created `bm-storage-uring` from d2a4fd4 and profiled the unchanged D1 process.
  Matched stacks exposed segment-creation fsync waits. Deferring those syncs to
  before clean-checkpoint publication removed matched fsync waits in the candidate
  capture; paging/root-barrier costs remain material. Candidate clean shutdown
  and checkpoint verification passed.
- Startup profiling identified byte-at-a-time checkpoint reads. A bounded64KiB
  reader retains envelope/checksum validation; observed store reopen fell from
  246.402s to15.674s on successive checkpoints. This is a startup observation,
  not a same-input replay throughput claim.
- Local store checks and full D1 gates passed for each candidate. The latest
  diagnostic build includes bounded opt-in rooted-write shape capture (store46
  passed; replay447 passed/2 ignored) for repeatable explicit-I/O experiments.
  [Baseline and first candidate provenance](docs/reports/2026-09-12-d1-storage-baseline/README.md).

## 2026-09-13 (final verified host and residual coverage handoff)

- Reverified live executable hashes, clean revisions, collectors and mainnet
  observation at06:36 UTC. A1 remains near tip; P1 remains behind. Preserved
  independent provider prefix hashes, timing boundaries and exact run paths.
- A1 age-outs rose to91:12 later new-cohort expirations beyond the initial
  bounded zero-age-out endpoint. Updated summary without rewriting earlier
  observations. Separately published diagnostic2688966 is locally gated but
  not deployed; no expiration cause is claimed.
- [Final host handoff](docs/reports/2026-09-13-final-host-handoff.md) and
  [night report](docs/reports/2026-09-13-replay-night-summary.md).

## 2026-09-13 (06:20 post-cohort follow-up)

- Integrated primary live-read tool output relayed by the operator, with no
  preserved raw fixture: A1 gossip gap20, P1 gap14256, frozen32 each.
- A1 accounting69946=69848+86+12; age-outs79→86 after the earlier cohort floor
  crossing establish seven later post-fix new-cohort expiries. Updated tracker
  and night executive summary; preserved earlier dated evidence and endpoints.
- Retained valid15-minute Yellowstone evidence through06:05; no new provider
  interval verified at06:20. Newly diagnostic candidate being prepared, not deployed.
- Documentation accounting, gaps, links and whitespace checked; no host/code work.
  [Latest report](docs/reports/2026-09-13-post-cohort-followup.md).

## 2026-09-13 (published Yellowstone evidence merge)

- Merged published6c0e86e on compact-evidence commit ecd53e9; supervisor d1e3b34
  was already common. Resolved only STATUS/CHANGELOG conflicts, preserving both
  measured histories and the current06:05 summary. Imported dated reports retain
  their original observation scope. Runtime/build/pins remain equal to32329a2.
- Focused documentation links, accounting, hashes, artifact-size and whitespace
  checks passed; no full gate or host operations were needed.

## 2026-09-13 (post-restart Yellowstone catch-up and final near-tip window)

- Completed sparse30-minute read-only monitoring, then a bounded six-minute
  extension after analysis to obtain the final post-catch-up15-minute window.
  A1 sampled gap1–62, ending19; P1 ending14225. Recorded exact segmented rates,
  gap/churn/skew percentiles and raw-prefix hashes, with no raw artifacts in git.
- Excluded A1's117 failed scrape/restart interval and kept client rotation clocks
  separate. Leg2 output remained live through06:05UTC. Root/oracle coverage is
  reserved for the primary's matching evidence, not inferred from provider slots.
  [Measured report](docs/reports/2026-09-13-yellowstone-post-restart-thirty-minute.md).

## 2026-09-13 (supervised ten-minute Yellowstone comparison)

- Observed primary-launched TLS leg1 for600.739s with successful provider and both
  BM series. Measured same-round rates, gap buckets/extrema and timing skew;
  independently verified complete rounds, prefix digest and gap/delta identities.
- P1 gap grew162 slots; A1 ended21 slots behind the provider with sampled max67.
  Raw preserved; root/age-out coverage and bankhash fidelity remain separate,
  unmeasured gates. [Evidence](docs/reports/2026-09-13-yellowstone-supervised-ten-minute.md).

## 2026-09-13 (compact live evidence integration)

- Preserved corrected-cohort analysis, source, identity and raw hashes; raw843144
  byte sampler output remains locally ignored. Corrected draft wording to session
  bounded diagnostic, preserving numerical evidence and original draft digest.
- Preserved a compact valid-tip report and original-source hash manifest from the
  primary worktree using apply_patch; the full original artifacts remain intact.
- Joined supplied06:05 mainnet identities and Yellowstone near-tip observations
  with the separate05:59:40 oracle accounting. Historical79 age-outs remain;
  new10192=10179 matched+13 pending with0 new age-outs across2000 expired slot
  positions. P1 catch-up still fails. Healthy bounded collectors continue.
- Local accounting/identity/source-hash checks, original valid-tip hashes,
  JSON parsing, changed documentation links, staged size/credential-pattern
  checks and diff whitespace checks passed. No full gate was repeated.
- [Corrected cohort](docs/reports/2026-09-13-corrected-cohort/README.md) and
  [historical valid-tip hold](docs/reports/2026-09-13-valid-tip-hold/README.md).

## 2026-09-13 (final corrected-cohort and independent near-tip evidence)

- Recorded primary-supplied A1 deployment32329a2/PID2822765, gate855 passed/4
  ignored, checkpoint446618690 and clean/resume/child/root timings; derived
  clean-checkpoint→first-root10m11s. P1 remains521cdab/PID1830635.
- Finalized the staged deployment supplement with the corrected-cohort observer's
  369-scrape result and published Yellowstone6c0e86e final15min comparison.
  Floor2000 positions into the new cohort,0 new age-outs;10192 new computed=
  10179 matches+13 pending. A1near-tip sampled gapmax62; P1 still loses ground.
- Recorded these as bounded session diagnostics, correcting source requested-gate
  phrasing. Included a compact hosted cohort edition because the original report
  was still untracked in integration; retained source hashes and script paths.
  Complete coverage/48h/RSS acceptance remain open. Processes left ongoing.
- Clarified publication forks/probe failures, unknown native-pool RSS, retained
  historical pcaps and why removing~2ms retirement work neither establishes a
  solved feedback cycle nor attributes every remaining cost to storage.
- Verified immutable native/Yellowstone source links and documentation/accounting;
  no new Rust gate or host work. [Final report](docs/reports/2026-09-13-replay-night-summary.md).

## 2026-09-13 (interim replay-night evidence summary)

- Consolidated repository reports and preserved local A1 valid-admission,
  Yellowstone ten-minute and native verification/SVM benchmark evidence on a
  docs-only branch from32329a2. Recorded source-report hashes and transfer gaps.
- Distinguished biased old A1 recovery, fixed-frontier near-tip progress and the
  still-pending post-acea77b live oracle cohort. Kept operator-supplied retirement
  timings explicitly separate from archived benchmark evidence; no overall live
  speedup or final acceptance claimed.
- [Interim report and exact missing evidence](docs/reports/2026-09-13-replay-night-summary.md).

## 2026-09-13 (oracle and bounded supervisor integration)

- Integrated published oracle acea77b on verified521cdab and Yellowstone
  d1e3b34f574dfeeb969406fb9222e32ca12e07e6; documentation conflicts retain
  measured histories with explicitly bounded latest status.
- Runtime/tests/build/pins equal the oracle candidate with prior full gate
  855 passed/4 ignored. Integration oracle28 and wait3 passed in both modes,
  provenance5, profiler19, supervisor10 and formatting passed. No full-gate
  repetition; deployment and live acceptance remain open.
- Recorded supervisor launch from04:50:15 UTC event metadata and supplied
  P1/A1 observation limits. No host operations or raw captures committed.
- [Validation and provenance](docs/reports/2026-09-13-oracle-supervisor-integration.md).

## 2026-09-13 (bounded actual oracle-expiration diagnostics)

- Added actual-expiry WARN events with computed slot/hash, old/new floor,
  highest candidate hash/stake, candidate/global distinct-voter counts, hash
  count and voted-epoch denominator/threshold. Eight oldest details per advance;
  larger jumps log explicit suppressed counts. No voter-key dump or new metric
  labels; existing unreconciled accounting remains authoritative.
- Read-only tally summaries and fixed-size sampling preserve checkpoint layout,
  intake, retention, reconciliation and failure semantics. Local trace tests
  cover low stake, absent evidence, reconciled exclusion, strict floor boundary,
  no-op advances and21 expirations with8 details/13 suppressed.
- Focused tests and full `make gate` passed:857 top-level tests,4 ignored
  (replay459/3, shred101/0). Candidate remains undeployed by this task.
  [Evidence and inspection](docs/reports/2026-09-13-oracle-expiration-diagnostics.md).

## 2026-09-13 (selected-lineage late oracle evidence)

- Reproduced the production `observer_root` prior-root cutoff dropping a real
  successfully executed late vote that direct Oracle reconciliation accepts.
- Changed only the persistent-oracle intake lower bound to its current retained
  floor; preserved upper root bound, selected ancestry, ordered capture intake,
  deduplication, retention and post-durable failure handling.
- Added production-writer regressions for late match, sibling exclusion, one-shot
  threshold crossing across rescans, below-floor rejection and typed terminal
  late mismatch with checkpoint/reopen refusal. Full local `make gate` passed:
  855 tests,4 ignored (replay458/3). Initial gate found three test-only Clippy
  slice-clone warnings, fixed before the successful full rerun.
- [Proof, limits and validation](docs/reports/2026-09-13-oracle-late-evidence.md).

## 2026-09-13 (combined native tick and retirement integration gate)

- Preserved monitor evidence first at2fafbb8, then merged immutable tick consumer
  9150ab5 and resolved retirementcad7eccb729492b5b0cdeafb7e8a61acaa98754b.
  Only tracker/changelog conflicts; candidate runtime/tests preserved exactly.
- Full combined gate on395ba27c13db6a69592baf6a469d3580cd8df188 passed with Apple
  clang, jobs4 and the finished native target:853 top-level passed,4 ignored.
  Focused tick9, exact retirement1 and ignored RAM-only benchmark1 passed.
  All75 patches/lock sources pin63bca54; provenance5 passed within the gate.
- Recorded operator's fixed-a5769c7 A1/P1 session source. Live deployment and
  speed acceptance remain open. [Validation and raw hashes](docs/reports/2026-09-13-native-retirement-integration.md).

## 2026-09-13 (compact monitor evidence and session handoff)

- Preserved the earlier paired frontier monitor report, bounded endpoint evidence
  and analysis, plus the P1 vote-pressure report and raw SHA-256 manifest.
  Raw perf/decoded archives remain at their reported local/remote paths, ignored.
- Updated STATUS's current session source to operator-reported fixed a5769c7
  A1/PID2755473 after02:48 resume and unchanged P1/PID1767955, still below tip.
  The first A1 window is observational; no candidate live speedup is claimed.

## 2026-09-13 (P1 bounded vote-pressure profiling)

- Captured exact a5769c7/PID1767955 with20s49Hz native CPU and10s scheduler
  switch stacks; preserved22 raw files,160483062 bytes, with verified SHA-256s.
- Completed fresh five-minute meter after the initial clean-checkout guard
  detected decoder-created Python bytecode; removed only that artifact and
  disabled bytecode writes. Final checkout/executable identity matched; BM live,
  task profilers/samplers exited. No runtime change, A1/D1 or storage profiling.
- Reported inclusive CPU weights separately from elapsed boundaries and futex
  thread time; no commitment-mutex or native-readiness cause established.
  [Measurements and limitations](docs/reports/2026-09-13-vote-pressure-profile/README.md).

## 2026-09-13 (shared native tick validation and actual parent state)

- Replaced BM's tick-check port with the same `solana-entry` implementation used
  by native ledger. Published Agave63bca54a preserves error order, counter mutation
  and native BlockError mapping; no new production dependency edge.
- Bootstrap carries actual manifest tick/max heights. Exact-parent branch state
  captures/restores them, successful full-slot finalization establishes completed
  child heights, and clean resume distinguishes the original manifest identity
  from validated advanced applied roots without a new checkpoint format.
- Native entry28/ledger335 tests passed (3 ignored), plus production check and
  Clippy. BM provisional gate and immutable no-override `make gate` passed;
  final852 top-level tests,3 ignored (replay455, binary60). Coverage includes
  incomplete-anchor TooFewTicks, skipped/sibling parents, hash-error ordering and
  real fresh/anchor/advanced clean restart. All75 lock changes are source-only.
  [Detailed evidence and limits](docs/reports/2026-09-13-shared-tick-validation.md).

## 2026-09-13 (RAM-only gossip evidence retirement)

- Replaced BM FrozenBanks' root-time gossip retain scan with an expired-prefix
  range cursor; kept the inclusive slot boundary, exact hash/voter siblings and
  final-owner charge release. Pinned native gossip already uses split_off; no
  shared helper or native budget change was warranted. Selected range extraction
  after inspecting split_off's result-length recount and allocation tradeoff.
- Added root-boundary/sibling/lease regression and bounded RAM-only alternating
  retain/split/pop/range benchmark with raw per-root timings, independent exact
  key/charge checks and untimed allocator constraints. At393216 entries, partial
  expiry median5.359ms→0.154ms/root locally; full expiry roughly unchanged, empty
  costs negligible. This establishes no live replay speed or historical cause.
- Full local gate passed (replay455 passed,3 ignored); benchmark passed explicitly.
  Cold-build timeouts and one corrected benchmark type-complexity lint are recorded.
  [Evidence and reproduction](docs/reports/2026-09-13-evidence-retirement/README.md).

## 2026-09-13 (frontier integration validation)

- Integrated ddfc803 onto evidence commit001daee; resolved only STATUS/CHANGELOG,
  preserving frontier proof and fresh/P1/A1 observations. Source identity against
  the already-full-gated candidate passed outside documentation.
- Fresh integration-local release build completed in5m46s; frontier3 and wait3
  tests passed both default-off and enabled (12 successful test executions).
  Formatting and diff checks passed. Prior frontier full gate suffices for the
  identical runtime/build/pins; no repeated combined gate or host work.
  [Commands, evidence scope and deploy handoff](docs/reports/2026-09-13-frontier-integration.md).

## 2026-09-13 (applied-root vote frontier)

- Fixed the bootstrap-stuck commitment admission frontier by advancing it
  monotonically at the existing successful applied-root notification.
- Added a negative-control-proven production feed/root regression crossing
  8192 slots and boundary/lifetime tests; corrected the listener's stale gate
  comment. Full local gate passed (replay454 passed,2 ignored) after an initial
  tool timeout. Live performance acceptance remains open.
  [Evidence](docs/reports/2026-09-13-replay-frontier-fix.md).

## 2026-09-13 (fresh bootstrap and compact evidence integration)

- Preserved the P1 transition report and added compact fresh-bootstrap/A1
  transition editions from the misplaced original report directories, read-only.
  Source evidence links, raw locations and A1 artifact hashes are retained;
  archives, perf data and full mapping dumps are excluded from Git.
- Recorded operator-confirmed clean stops and reclamation: P1 595.07 GiB,
  A1 579.01 GiB. Same7e0679d fresh PIDs1734615/2689309 passed image/self-check
  and entered replay. Both Linux gates:847 top-level passed,3 ignored;851 was
  the count including four nested subprocess results.
- Recorded independent Yellowstone TLS connection01:06 UTC, ongoing at operator
  handoff; primary secret not supplied and no completed comparison claimed.
  [Fresh evidence](docs/reports/2026-09-13-fresh-replay/README.md) and
  [A1 transition](docs/reports/2026-09-13-a1-transition/README.md).

## 2026-09-13 (P1 transition profiling)

- Captured121 five-second raw metrics/process-memory samples on7e0679d/PID1734615,
  a3s19Hz CPU pilot,20s49Hz DWARF CPU and bounded scheduler/switch profiles.
  Unsupported off-CPU build and intermittent255 attachment failures documented;
  rejected artifacts retained. All294 raw source files transferred and SHA-256
  verified. Runtime code/binary unchanged; accidental Python bytecode moved from
  checkout into logs, restoring clean status. No BM signals or other-host access.
  [Findings, measurement limits and evidence](docs/reports/2026-09-13-p1-transition/README.md).

## 2026-09-13 (combined night integration, local)

- Merged wait attribution28808c4 into native selection2bad2ca as93f235f, then
  profilerfe78ba3 as5860bed. Resolved only STATUS/CHANGELOG conflicts, preserving
  dated entries and marking the profiling lifecycle handoff historical.
- Combined locked `make gate` passed with explicit Clang and four Cargo jobs,
  including replay452 passed,2 ignored. Wait-enabled focused tests3, profiler
  tests19 and both profiler self-tests passed. Source review found no integration
  correction needed; Cargo manifests/lock remain identical to2bad2ca (Agave930d26a).
- Fresh bootstrap and old-runtime reclamation remain unperformed because of the
  reported SSH/network outage; this integration performed no host work.
  [Commands, logs and review](docs/reports/2026-09-13-night-integration.md).

## 2026-09-13 (shared native account selection)

- Imported Agave's existing Bank write selector, replacing duplicated selection.
  Pinned all75 Agave dependencies to published930d26a and updated source hashes.
  Group rejection, last-write semantics and independent execution effects retain
  their contracts.
- No-override BM write2 plus real-SVM/rejection/stake7 and provenance5 tests
  passed. Full locked gate passed (844 tests,3 ignored; replay449,2 ignored),
  including workspace check, Clippy, release tests and release build. Initial
  cold release compilation hit the600s tool limit; the resumed full gate passed.
- Earlier native selector7 and existing loader15 tests passed. Targeted
  cooperative panic reproduction was not attempted; loader suite success does
  not establish cooperative-wait behavior. Performance acceptance remains open.
  [Commands, failures and evidence](docs/reports/2026-09-13-native-account-selection.md).

## 2026-09-13 (local wait-attribution validation)

- Optional execution/flush boundary aggregates and shared-overlay read sampling
  candidate passed focused tests (3), enabled debug replay (450 passed,2 ignored)
  and full local `make gate` (default-off release replay450 passed,2 ignored),
  using explicit Clang compilers and four Cargo jobs. Earlier120s focused and
  600s gate cold-build timeouts were followed by successful bounded reruns.
- Default-off propagation review removed the repeated completion flag lookup;
  hot-lock metric emission now occurs after lock release. Private channel payload
  and branch costs remain; no measured overhead or degradation cause is claimed.
  [Boundaries, caveats and validation](docs/development/replay-wait-attribution.md).

## 2026-09-13 (finite metric comparison and P1/A1 sparse evidence)

- Preserve valid nonfinite Prometheus series without invalidating unrelated
  finite measurements; expose per-series availability. Regression and19-test
  suite plus capture/analyzer self-tests pass. Generated canary/baseline reports.
- Exact old-run CPU recordings failed perf255; separate10s scheduler recordings
  completed and decoded after capture, with state/role accounting and explicit
  unknown/wait-cause limits. At the historical2026-09-12 22:35UTC observation,
  no perf remained and BM/telemetry were unchanged. Subsequent operator-directed
  stops/fresh bootstrap belong to separate lifecycle agents; this is not a
  current running-state or completed-stop assertion.
  [Evidence and blockers](docs/reports/2026-09-13-p1-a1-night-profiling/COMPARE-AND-SPARSE.md).

## 2026-09-13 (P1/A1 independent profiling review and launch)

- Original17 profiling tests and both self-tests passed. Live canaries exposed
  Linux proc sysctl ENOMEM on a4-MiB read; bounded4-KiB chunks plus a regression
  passed18 tests and both self-tests. Corrected60s canaries completed on both hosts.
- Launched independent exact-PID eight-hour telemetry in tmux on clean P1/A1
  checkouts; verified growing raw samples. Strict comparison rejects infinite
  catch-up ETA; missing cgroup files remain explicit. No perf or BM changes.
  [Review, evidence and handoff](docs/reports/2026-09-13-p1-a1-night-profiling/README.md).

## 2026-09-13 (local overnight profiling-tool validation)

- Added standalone stdlib P1/A1 telemetry with PID/start/executable identity,
  per-source raw read windows and missing evidence, finite time/output budgets,
  numeric environment whitelist and finalized failure/interruption metadata.
  Optional sparse perf uses only a directly owned unprivileged child and hard
  per-file limits; the collector never signals or restarts BM.
- Added interval-aware offline comparison and arbitrary-name CPU decoding using
  the existing analyzer; wall scopes retain independent coverage denominators.
  Reused the existing capture stat parser and environment-name allowlist.
- Local synthetic tests cover identity/reuse, resets, missing/partial evidence,
  interval/proc timing, scope coverage, redaction, budgets, capture failures and
  owned-child cleanup. Existing capture/analyzer self-tests passed. No host
  access, commit, deployment, or performance claim.
  [Usage and limitations](ops/profile-replay-night.md).
## 2026-09-13 (bounded independent Yellowstone legs)

- Added stdlib supervision of the existing Rust probe with strict time/attempt/byte
  caps, exclusive read-only completed legs, explicit gaps and owned-child cleanup.
  Credentials are inherited; stderr is count/hash only. Ten network-free tests
  passed, including the corrected SIGTERM/selector regression.
- Analyzed the existing second capture's bounded prefix: provider advancement
  continues but every BM scrape failed. No BM gap/rate or bankhash claim.
  [Validation and evidence](docs/reports/2026-09-13-yellowstone-supervisor-and-leg2.md).

## 2026-09-13 (read-only Yellowstone reference monitoring)

- Analyzed 963 complete JSONL records using bounded streaming reads; independently
  checked round completeness and window gap/advancement identities. Recorded
  five-minute rates, sampling skew, gap noise and early provider-failure termination.
- A 60.003-second file-growth check found no growth. Preserved raw output and
  recorded its digest; no host work, provider calls or credential inspection.
  [Evidence and limits](docs/reports/2026-09-13-yellowstone-reference-monitor.md).

## 2026-09-13 (local bounded Yellowstone reference client)

- Added an isolated headless Rust polling workspace in
  [`ops/yellowstone-reference`](ops/yellowstone-reference/README.md), using client
  13.5.0/proto12.7.0 with explicit TLS crypto support, env-only credentials,
  bounded request/run/output handling and allowlisted JSONL observations.
- Provider processed/finalized slot and latest-blockhash requests retain separate
  timestamps/context slots; optional explicit loopback BM metric scrapes preserve
  observation skew. BM comparison is processed-only; provider finalized rows do
  not establish BM finality. No bank-hash validation or exact-slot block-meta
  subscription is implemented. Explicit limits permit 12 hours/432,000 rounds;
  short-run defaults and first-provider-failure termination remain in effect.
- Offline build, six unit tests, two CLI subprocess tests and strict all-target
  Clippy passed locally. Inspected sibling yellow-diff without modifying it.
  No provider connection, secret-file access or host work; live validation remains
  with the primary operator. Product dependency manifests and lockfile unchanged.

## 2026-09-12 (degraded D1 capture and memory evidence)

- At operator request, trimmed both local D1 reports to READMEs, numeric summaries,
  self-contained HTML and the existing PDF. Removed30 intermediate/auxiliary files,
  updated links and recovery instructions, and added final-only rendering support.
  Raw captures on D1 remain available for regeneration.
- Captured bounded CPU/scheduler/switch stacks from the unchanged f9bb453 soak
  after tip loss; saved process/host memory and cgroup OOM counters. No BM signal
  or restart. Compared slow execution/flush work with the earlier good profile.
- Recovered an interrupted SSH export after confirming the first decoder exited;
  added keepalives and durable filtered export before transfer. Analyzer/collector
  self-tests and rendered accounting checks passed. Runtime cause and anonymous
  allocation ownership remain open; D1 was alive with~9GiB available host memory.
  [Evidence](docs/reports/2026-09-12-d1-degraded-profile/README.md).

## 2026-09-12 (D1 attached native-cache profiling)

- Imported standalone profiler tools from3e7931a plus reviewed adjacent profiling
  fixes; generalized D1 host/report identity and persistent execution-pool roles.
  Added exact executable/revision checks and recorder exception cleanup.
- Completed bounded CPU and scheduler/switch-stack captures on running f9bb453,
  exported BM-only evidence and generated SVG/Speedscope/Perfetto views. Analyzer
  self-tests and output accounting checks passed; no runtime/host configuration
  changed. D1 reached a15-slot processed gap at handoff; age-outs4 remain open.
  [Results and limitations](docs/reports/2026-09-12-d1-native-cache-profile/README.md).

## 2026-09-12 (native count-based program cache)

- Replaced BM's freeze-time retention, discovery, ranking history and byte quotas
  with persistent native cache sharing and Agave's count-based eviction. A small
  exact-bank lifecycle adapter invokes native pruning on switches/rejection and
  root adoption. Removed four custom cache/test modules and obsolete cache tiers.
- Kept upcoming-epoch preparation bank-local after the migration rollback test
  exposed accidental sharing. Updated private-cache-only assertions to shared
  identity, native invalidation and transaction/account-result checks.
- Native eviction, real-SBF sibling upgrades/close, rollback, root continuity,
  historical-parent and epoch tests passed; full local gate447 replay passed,
  2 ignored. Removed seven obsolete metric families and three dashboard panels;
  structure/coverage checks passed. Agave pin unchanged; live benefit unmeasured.
  [Evidence](docs/reports/2026-09-12-native-program-cache-replacement.md).

## 2026-09-11 (shared-read and persistent-worker integration)

- Merged base4e122fd into the storage-independent branch, preserving the Agave
  pin and both histories. Extended the root-rebase pressure regression to reuse
  the transaction harness pool before/after rebasing, with real transfer effects
  and equal serial/parallel hashes. Corrected two recipient fixture assumptions.
- Aligned rebase dashboard tooltips with overlapping worker elapsed sums and
  retry-inclusive attempts. Focused checks and full local gate passed
  (470 replay passed,4 ignored); dashboard structure/coverage checks passed.
  [Integration evidence](docs/reports/2026-09-11-shared-read-worker-integration.md).

## 2026-09-11 (catch-up base integration)

- Merged committed catch-up base0d11fd6 into the storage-independent line,
  preserving persistent workers, Agave39fe69b and original commit identities.
  Code merged automatically; reconciled both documentation histories and updated
  stale cache/repair deployment summaries from the incoming dated evidence.
- Focused cache-tier, post-root repair, scheduler, persistent-worker, real-SBF
  rollback and source-provenance checks passed. Full local `make gate` passed
  (467 replay passed,3 ignored); dashboard structure/coverage checks passed.
  [Integration evidence](docs/reports/2026-09-11-storage-independent-catchup-integration.md).

## 2026-09-11 (D1 first storage-independent replay observation)

- Operator-selected read-only D1 monitoring verified clean05e83e9 and observed
  successful snapshot verification/replay startup. Separate five-minute sample
  measured1.547 processed slots/s, increasing lag, zero mismatch/prefetch/flush
  errors and two pending computed attestations. Recorded resource deltas and
  historical-comparison limits; sustained acceptance remains open.
  [Evidence](docs/reports/2026-09-11-d1-storage-independent-replay-monitor.md).

## 2026-09-11 (storage-independent selection and worker reuse)

- Reused the feed-lifetime execution Rayon pool for transaction handlers with
  scoped completion/drain, positive capacity-checked width, and session-local
  tracing/timings. Added persistent-worker and same-pool real-SBF rollback/reuse
  regressions at widths one/two.
- Replaced BM's runnable-selection loop with Agave's shared native operation,
  also used by its pool. All75 Agave sources move coherently to39fe69b with
  source-manifest coverage and no package-version or storage-ownership change.
- Fixed bounded HTTP request framing/blocking accepted sockets in the snapshot
  test server after reproducing intermittent gate failures; added fragmentation
  and invalid-request regressions. Full local gate passed (replay465 passed,
  3 ignored); native55 logic/28 pool tests passed serially. Live performance
  remains unmeasured. [Evidence and limitations](docs/reports/2026-09-11-storage-independent-replay-workers.md).

## 2026-09-11 (shared-read parallel stake rebasing)

- Added bounded, precharged parallel preparation on the existing execution pool,
  sharing immutable views under the original guards. Parent-first publication,
  lifetime accounting, required-error ordering and serial fallback are retained.
- Review found and fixed optional eligibility panics overtaking structural errors;
  seven-case regression preserves poison and original errors. Telemetry explicitly
  distinguishes worker elapsed sums/attempt counts from enclosing wall time.
- Full local gate passed (469 replay passed,4 ignored), independent review GO.
  Live validation pending. [Evidence](docs/reports/2026-09-11-shared-read-rebase.md).

## 2026-09-11 (cold bootstrap and replay monitoring)

- Observed both fresh bc2f8ef runs pass account-image verification and bank-hash
  self-check, followed by two ten-minute replay samples. Zero mismatches,
  unreconciled age-outs, prefetch faults and flush errors; throughput still below
  tip pace with growing lag. Resources stabilized after heavy bootstrap scanning.
- Saved minute-level metric/proc/log evidence on both hosts; running binaries and
  settings unchanged. [Results](docs/reports/2026-09-11-cold-run-monitoring.md).

## 2026-09-11 (operator-selected fresh cold runs)

- Clean-stopped P1/A1 bc2f8ef, verified retirement evidence, removed their current
  default ledgers, and launched fresh snapshot bootstraps on the same revision
  and runtime settings. Verified both processes and active streamed extraction.
  Logs/profiles retained; bootstrap/replay acceptance remains pending.
- Recorded the pre-retirement performance windows and the undeployed local
  rebase candidate. [Handoff](docs/reports/2026-09-11-fresh-cold-bootstrap-handoff.md).

## 2026-09-11 (minimal dashboard guidance)

- Moved section-reading guidance from full-width text panels into the first
  panel's info tooltip in each row. Sections now open directly onto metrics.
  Local dashboard structure, coverage and idempotence checks passed.

## 2026-09-11 (BM metrics operator dashboard)

- Reworked dashboard v23 around useful advancement, catch-up, starvation evidence,
  exclusive replay timing, program reuse, repair, database cost and fidelity.
  Preserved UID `bm-substrate`; added a source-linked metric coverage index and
  an idempotent layout/query checker. Title is **BM metrics**.
- Incorporated operator-confirmed 5s Alloy cadence and operator-reported current
  300ms / future 200ms nominal pace. Performance windows are independent of the
  time picker; catch-up is judged against observed tip movement and lag decline.
- Local Grafana/Prometheus synthetic checks passed: all 421 queries executed,
  expected advancement/net-gain transition reproduced, and 18,049 shared samples
  were identical across zoom and query-step changes. Cloud publication and live
  datasource/label verification remain pending. [Operator guide](ops/grafana/README.md);
  [validation evidence](docs/reports/2026-09-11-dashboard-operator-validation.md).

## 2026-09-11 (post-root repair selection refresh)

- Refresh authoritative repair selection immediately after actual window-root
  pruning at both coordinator sites. Preserve all generation/identity checks.
- Coordinator regression proves next-slot repair completes while feed is held,
  old tickets are rejected and unchanged-root maintenance preserves new tickets;
  removing the refresh reproduces failure. Added bounded stale-selection counter.
  Full local gate passed (466 replay passed,3 ignored); live benefit pending.

## 2026-09-11 (authorized bounded cache allocation tiers)

- Added strict opt-in payload multipliers1/2/3 within the same total retained
  ceiling. Default, metadata quota, atomic lifetime charging and publication
  reserve unchanged. Admission, desired-set and quota metrics agree per budget.
- Tier3 concurrent-pressure/last-owner/refund tests and full local gate passed
  (466 replay passed,3 ignored). Live result pending.

## 2026-09-11 (incremental native scheduler admission)

- Replaced eager whole-slot native buffering with ledger-ordered incremental
  admission and unblocked-first dispatch at the same worker width. Pending
  inputs are charged and included in completion/cleanup conditions.
- Controlled dispatch fixture demonstrates chain-before-independent-backlog
  ordering;18-transaction real-SVM test preserves serial hashes/accounts/status/
  capitalization.13 scheduler and76 feed tests passed; full local gate passed
  (464 replay passed,3 ignored). Live performance pending.

## 2026-09-11 (concurrent P1/A1/Agave resource evidence)

- Recorded a read-only concurrent 60s CPU, RSS, page-cache, I/O and replay sample
  on P1, A1 and operator-selected `sahil` running Agave4.2.1. Captured revision
  differences, P1's intervening restart/warm-up, cgroup limits, exact counter
  deltas and comparison limits. No causal speedup or sustained acceptance claim.
  [Report](docs/reports/2026-09-11-p1-a1-agave-resource-sample.md).

## 2026-09-11 (opt-in byte-ranking experiment)

- Added exact-opt-in `BM_EXPERIMENTAL_BYTE_CACHE_RANKING=1` for byte-penalized
  optional selection under the same lifetime quotas and protocol fences.
  Default selection unchanged. Differential fixtures cover equal modeled costs
  and an expensive large incumbent, identical bank hashes/accounts and owner
  release. Full local gate passed (462 replay passed,3 ignored), explicit
  experiment passed. x86 and live throughput benefit pending.

## 2026-09-11 (catch-up history diagnostic)

- Added bounded history-ranking outcomes and once-per-Discovery suppression
  counter, with exact emitted-series and concurrent suppression regression.
  Focused tests and full local `make gate` passed (462 replay passed,2 ignored).
- Captured current P1/A1 CPU profiles and resource samples; sustained throughput
  remains below target. [Evidence](docs/reports/2026-09-11-catchup-continuation.md).

## 2026-09-11 (lib honesty audit Tier3, local)

- Conflicting slot-parent hints remain ambiguous until pruning; private retained
  ancestry stays exact. Eliminated production legacy write-delta stash and
  unused mutable bridge reader/finalized publisher/discarded stake plumbing;
  retained required cross-crate harness seams explicitly.
- Fixed carve `--packets`, typed both rooted bank-hash mismatch paths while
  preserving storage/adoption ordering, aligned Turbine coalescing to pinned5ms,
  and removed unreachable fixed-FEC size-learning state with regressions.
- Replaced synthetic download completion with explicit acquisition mode;
  dashboard v22 shows skips separately from actual progress. Full local
  `make gate` passed (replay461 passed,2 manual tests ignored; shred100 passed).
  No live performance claim. [Evidence](docs/reports/2026-09-11-lib-honesty-tier3.md).

## 2026-09-11 (lib honesty audit, local)

- Corrected stale source/metric contracts across lib against the actual locked
  Agave revision. Added scratch/frozen-delta hit and accounted cache-byte metrics;
  wired selected-payload peek timing and sampled HSF transitions; removed dead
  timing/profile declarations and unused helpers. Added diagnostic regressions.
- Dashboard v21 corrects the earlier v20 CPU-core/true-utilization claims:
  elapsed spans include waits and overlap. It fixes scope-label matching in
  closure queries and uses computed-pending for computed oracle accounting.
  Zero eviction counts and hot-hit observations do not prove dead code; slot
  wall-stage ordering was verified intentional and preserved.
- Targeted tests and full local `make gate` passed (replay459 passed,2 manual
  tests ignored). Live rendering/overhead unmeasured; Tier3 behavior decisions
  remain open. [Evidence and dispositions](docs/reports/2026-09-11-lib-honesty-audit.md).

## 2026-09-11 (catch-up night, local candidates)

- Opt-in `BM_TRACE_BIRTHS=1` removes default recent-birth trace locking/logging;
  named account traces remain independent. Full local gate passed.
- Bounded exact-identity optional ranking history preserves usage across cold
  private-cache rebuilds without changing native counters or retaining code.
  Any native reload irreversibly suppresses history for that driver lifetime to
  avoid recounting surviving copied-statistics lineages. Same caps and fences.
  Real-SVM pressure differential reduces loads121→77 with identical hashes/accounts;
  full local gate passed (458 replay tests). Live validation pending.
- Bounded sudo CPU profiles and successful P1 exact-path clean stop recorded in
  [night evidence](docs/reports/2026-09-11-catchup-night.md).

## 2026-09-11 (dashboard replay-performance model, local)

- Reworked the Grafana replay-performance panels into three explicit layers,
  dashboard-only (`ops/grafana/bm-dashboard.json`, version 20): utilization —
  stage ms/s converted to cores busy (÷1e9) with a dashed exec-pool cap
  reference; cost — new µs/tx panel plus a dashed execute_svm core-ms/slot
  contrast in the ms/slot panel; capacity — panel 1014's span-occupancy series
  replaced by true exec-pool thread-busy (svm+commit+check ÷ threads) and a
  feed-busy (non-idle feed wall) series, both threshold-colored at 0.75/0.90.
- New "Wall accounting closure by scope" panel: stage-sum ÷ elapsed per wall
  scope, green band 0.98–1.02, promoting the unclosed-scope accounting check to
  a first-class series. JSON validated; every expr uses existing metrics only.

## 2026-09-10 (ranked replacement iteration 4, live)

- `51cf342` passed P1/A1 full Linux gates after successful exact-path clean stops
  on `0d49e39`, then resumed P1 checkpoint 445902842 and A1 checkpoint 445944987.
  P1 x86 real-SVM benchmark passed: actual loads/JIT compilations both 96→43.
- Fresh ten-minute paired sample: P1 1.335/s, A1 2.169/s processed advancement,
  increasing lag. A1 admitted 182 payloads/181.47 MB within unchanged lifetime
  quota; P1 admitted none. Large cold-load populations remain; no causal live
  speedup or target acceptance. Zero mismatch/prefetch/flush counters; P1
  unreconciled held 52, A1 3→7. Both runs remain live at explicit handoff.
  [Exact evidence, limits and next work](docs/reports/2026-09-10-ranked-cache-replacement-iteration4.md).

## 2026-09-10 (ranked cache replacement iteration 4, local)

- Select the desired per-bank compiled set by native scores within the existing
  payload quota, including places awaiting lifetime reservation. Lower-ranked
  inherited owners stop propagating; no charge refunds before last-owner drop.
- New real-SVM pressure benchmark: cold loads 96→43, hot admission after the
  32-bank owner lifetime, identical bank hashes/accounts/checkpoint sections.
  Full local gate passed (448 replay tests), including first-root runway and
  existing sibling/environment/weak-owner barriers. Live rollout pending;
  [report](docs/reports/2026-09-10-ranked-cache-replacement-iteration4.md).

## 2026-09-10 (cache admission iteration 3, P1/A1 rollout)

- `0d49e39` passed both Linux gates after exact-path clean stops on `0a3324f`.
  Resumed P1 checkpoint 445900021 and A1 checkpoint 445941468 in their selected
  existing stores; no fallback, rotation or old A1 default-ledger operation.
- Five-minute paired sample: P1 1.239 and A1 1.796 processed-slot advancement/s,
  increasing lag; payload refusal dominated freeze exclusions (28,145/39,475),
  new payload admissions 7/17. Zero mismatch/prefetch/flush errors; P1 inherited
  unreconciled count reached 51, A1 remained zero. No speedup/acceptance claim.
- P1 x86_64 real-SVM quota benchmark passed. Both hosts remain running the
  diagnostic candidate; exact paths, PIDs, checksums, windows, limitations and
  ranked-replacement follow-up are in the
  [report](docs/reports/2026-09-10-cache-admission-iteration3.md).

## 2026-09-10 (cache admission iteration 3, local gate)

- Added freeze-boundary admission cause/count/byte accounting under unchanged
  retention policy and caps; extended the real-SVM benchmark with payload-quota
  refusal, reproducing 48 cold loads in 48 banks despite enabled rediscovery.
- Narrow retention/discovery tests and full local `make gate` passed (447 replay
  tests, one ignored manual benchmark). A preceding full gate found the exact
  zero-duration early-return assertion defect; the test helper now checks metric
  presence and partition equality without requiring a positive clock interval.
- **Correction to iteration-2 results below:** no_work does not prove root-evidence
  starvation; nested worker elapsed/feed is not execution concurrency; unequal
  workload samples do not prove a causal speedup or dependency-bound critical
  path. Those interpretations are withdrawn. See
  [iteration 3](docs/reports/2026-09-10-cache-admission-iteration3.md).

## 2026-09-10 (Confirmed Ctrl+C and graceful lifecycle signals, local)

- Replace the undifferentiated ctrlc callback with a signal-aware worker using
  the already-locked signal-hook 0.4.4. SIGINT needs two presses within two seconds;
  SIGTERM/SIGHUP request graceful shutdown immediately. Repeated handled signals
  never escalate. Unhandled terminating signals retain their default behavior.
- Launch bm directly after building, trap SIGINT in the run shell and keep tee
  alive through interrupts. `make stop` now sends one direct SIGTERM, bypassing
  interactive confirmation while retaining its wait and checkpoint checks.
- Remove the unused ctrlc dependency and its orphaned Apple dependencies from
  the lockfile; no remaining dependency version or Agave revision changes.
- Validation: full local `make gate` passed, including 56 bm tests and existing
  checkpoint/restart regressions. `python3 ops/test_shutdown.py` passed four
  production-handler/Makefile fixture cases: timed foreground-group confirmation,
  direct TERM, abnormal exit, and abnormal exit after an accidental Ctrl+C.
  Rust subprocess coverage also checks HUP, repeated signals during a simulated
  drain, and default termination. The ignored signal-child test is invoked by
  these fixtures, not a skipped acceptance test.
- On macOS, make can itself report SIGINT after bm exits cleanly; bm's exit
  marker and log survive. Linux `/proc` stop verification and live checkpoint
  acceptance were not exercised (local container runtime unavailable). No host
  or store was operated. Input policy and limitations:
  [stop inputs](docs/development/hosts.md#stop-inputs).

## 2026-09-10 (replay throughput iteration 2 results, live)

- Live `0a3324f` five-minute samples: P1 1.73–1.85 slots/s (was 1.47; root
  share 24.4%→16.6%, rebase stakes ~90→~48 ms/s), A1 fresh leg 2.14–2.64
  slots/s (was 1.88). Idle/no_work appeared on both hosts (8–15%) — root
  evidence cadence is now a co-limiter. Execution is dependency/compile-latency
  bound (SVM call concurrency ~1.75x wall on 10/14 handlers; program_cache
  74–83% of feed wall in nested worker elapsed). Next targets in measured
  order: program-cache residency/compile latency, flush barrier internals,
  scheduler session reuse. Both hosts left running healthy in
  `bm-{p1,a1}-0a3324f` tmux sessions.

## 2026-09-10 (replay throughput iteration 2: pure stake rebase)

- Replace the descendant-rebase stake round trip (live-cache
  begin/install/capture/restore) with a read-only pure delta transformation;
  live measurement attributed ~90 of the ~110 ms/s rebase cost to that round
  trip (38 descendants/s, ~650 undo entries each).
- Existing cumulative-delta/rebase regressions unchanged and passing; full
  local `make gate` passed. Deployed to P1 (resumed) and A1 (fresh leg after
  its store hit the designed shutdown root-drain refusal; terminal store
  preserved). Evidence:
  [iteration report](docs/reports/2026-09-10-replay-throughput-sample-and-perf-iteration1.md).

## 2026-09-10 (replay throughput iteration 1, `v0.1-replay-perf`)

- Fix hot-path redundant work found by the pinned-Agave audit: skip the stakes
  write-lock for unrelated-owner non-member accounts (read-guard fast path,
  no-op in every phase), recover fatal-evidence transactions lazily from the
  borrowed original entry instead of eager per-transaction clones, and run
  original-entry admission once (remove the duplicate pre-dataflow pass).
- Instrument rebase substages (`bm_replay_rebase_detail_ns_total`,
  `bm_replay_rebase_detail_total`) ahead of any descendant rebase stake
  round-trip rewrite.
- New fast-path regression test; full local `make gate` passed (829+ tests,
  447 replay). Evidence and targets:
  [throughput sample and iteration 1](docs/reports/2026-09-10-replay-throughput-sample-and-perf-iteration1.md).
  Live validation on P1/A1 pending.

## 2026-09-10 (Phase 1 dashboard row)

- Add the "Replay wall accounting" row (dashboard v19, ids 1095-1107) covering
  the Phase 1 series: exclusive feed-loop breakdown with its independent
  elapsed denominator, slot/parent/candidate/root/root_write substages
  (including the root flush barrier), verification wall vs exposed join tail,
  attempt/deferral outcomes by scope, and native program-cache scalar events
  with ok/poisoned sample health. Panel descriptions carry the non-additivity
  and overlap semantics from `docs/design/replay-metrics.md`.
- Validated JSON structure and cross-checked all 43 scope/stage label pairs
  against the constants in `lib/replay/src/wall_metrics.rs`.

## 2026-09-10 (Makefile snapshot default)

- Remove `--fresh-snapshot` from default `make run` flags; explicit fresh bootstrap
  remains available through `EXTRA_FLAGS="--fresh-snapshot"`.
- Validated default and explicit-fresh command expansion with `make -n run`.

## 2026-09-10 (Phase 1 replay metric accounting, local)

- Add closed exclusive feed-loop wall accounting with an independent elapsed
  denominator, nested candidate/parent/slot/verification/root scopes, root flush
  barrier and verification join-tail attribution. Count all completed attempts,
  including deferrals, rejection, errors and unwinds; retain overlap semantics.
- Batch existing SVM timing series at scoped handler exit without changing names,
  units, modes or returned-call denominators. Sample nine public native cache
  scalar deltas at the execution boundary, omitting/counting poisoned samples.
  No new per-account/transaction clocks, shared timing atomics or cache scans.
- Add aggregation, accounting, unwind and real lifecycle failure assertions plus
  a release three-arm overhead harness. Narrow checks and final `make gate` passed:
  formatting, all-target check, strict Clippy, 829 top-level release tests (446
  replay), and release build. The separately run manual harness passed; its ARM64
  instrumentation-only medians were 78.340 ms singleton, 0.847 ms batched/new,
  0.131 ms disabled per 65,536 tuples. No full-replay or x86 speedup claim.
- [Metric semantics and validation plan](docs/design/replay-metrics.md);
  [tested source identities, checks and overhead results](docs/reports/2026-09-10-replay-metrics-phase1.md).
  Local validation only; host deployment and end-to-end overhead acceptance remain open.

## 2026-09-10 (builtin activation metadata and branch ownership)

- Preserve feature activation slots in `register_builtins`, matching pinned Agave
  `Bank::add_active_builtin_programs` during initialization and processor
  reconstruction. Ungated builtins retain slot zero; epoch-transition registration
  already used the native lookup. No transaction-output divergence was established.
- Add a focused cache regression for inactive exclusion, nonzero deployment and
  effective slots at activation and later reconstruction, and ungated slot zero.
  `cargo test -p bm-replay --release --locked builtin_registration_preserves_activation_metadata_on_reconstruction`
  passed (1 test). Full local `make gate` then passed formatting, all-target
  check, strict Clippy, workspace release tests (440 replay), and release build
  after correcting the initial formatting-check failure. No host validation.
- Give the previously historical-only metadata finding a current closure in
  `STATUS.md`; add runtime imports to its Branches table, identify observer cutover
  as the predecessor, and explicitly leave merge/promotion disposition pending
  the operator's decision.

## 2026-09-10 (vote-admission evidence lifetime audit fixes)

- Retain the commitment tally and its charge after >2/3 publication, preserving
  partial stakes and consumed two-hash allowances until root retirement. Release
  terminal intake independently; late evidence needs no new tally reservation.
- Reconstruct admission counts from serialized voter sets when decoding
  `SlotConfirm`. Keep the existing checkpoint wire layout/version and reject
  over-cap persisted evidence rather than guessing its original admission order.
- Reproduced both commitment failure cases and the checkpoint allowance reset
  before fixing them. Added charge-lifetime/bootstrap-binding, crossing, wire
  compatibility, zero-stake and production oracle restart/error regressions.
- Focused tests passed, followed by full local `make gate`: formatting, all-target
  check, strict Clippy, 822 top-level release tests (439 replay), and release build.
  No host validation was performed. Changes were validated on the working tree
  based on `5a22784`; Agave remains pinned to `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`.
  [Reproductions, compatibility and validation](docs/reports/2026-09-10-vote-admission-evidence-lifetime.md).

## 2026-09-10 (append-vec-major base verify fold)

- Fix the bootstrap account-image verification wedge observed live on both
  hosts at `58ce2e2`: the shard-major parallel fold re-faulted shared
  append-vec pages ~10x with readaround (P1/A1 sustained ~14-18k major
  faults/s, projecting a 10-20 h silent phase-5 window that SIGINT cannot
  interrupt; A1's wedged run was later OOM-killed by the kernel).
- `Base::fold_winners` now collects per-append-vec winner offsets from the
  index (two sequential shard passes, exact-capacity vectors) and folds each
  file's winners in ascending offset order, parallel across files. The folded
  record set and order-independent accumulator are unchanged, so lt-hash and
  capitalization results are identical. Bounded progress logs replace the
  silent window ("validating snapshot account image", collect/fold/progress).
- Local `make gate` passed 817 top-level release tests; the P1 Linux gate
  passed on the exact commit. P1 live validation: fold completed in 226 s
  (winner collection 338 s) and the account-image gate passed for the first
  time on real mainnet data (slot 445862023, 1,166,087,541 winners,
  capitalization and data length matched); replay reached zero-mismatch
  accounting. [Wedge analysis, fix and P1 timeline](docs/reports/2026-09-10-base-fold-verify-wedge.md).

## 2026-09-10 (dynamic snapshot fee governor)

- Fix the operator-reported A1 bootstrap exit rejecting current=5000,
  target=10000, target signatures/slot=20000. Restore the snapshot governor and
  derive child fees with the already-locked `solana-fee-calculator` 3.2.2.
- Preserve exact-parent signature counts and governor state through retained
  forks and rollback. SVM nonce writes use the fee registered with the execution
  blockhash; freeze writes the child governor fee into RecentBlockhashes. Ordinary
  transaction pricing remains FeeStructure-based.
- Require `fee_governor_v1` on resume, explicitly persisting the current fee that
  native serde skips, the frozen signature count and last-blockhash fee. Missing,
  truncated and trailing-byte checkpoint sections are refused; older checkpoints
  require a fresh snapshot.
- Targeted manifest, real-SVM nonce/fork, and dynamic-fee multi-restart boundary
  tests passed. All local gate stages passed: fmt, all-target check, strict clippy,
  815 top-level release tests (434 replay), and workspace release build. The first
  `make gate` hit the tool's 120-second timeout during tests; `make test build`
  completed with a longer timeout. No remote run or package-version/pin change.

## 2026-09-09 (native transaction-granularity scheduling)

- Published Agave `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`: public FIFO
  initial-capacity constructor, retaining native default 128 and priority behavior.
  bm uses zero initial blocked capacity and the existing native scheduling engine;
  no full scheduler pool/core dependency or copied unsafe token implementation.
- Replaced local entry FIFO with transaction tasks, scoped per-slot coordinator,
  commit-before-deschedule handoff and joined failure cleanup. Preserve original
  entry admission/raw verification and whole-candidate rollback. Correct the old
  conditional same-entry conflict rejection to this pin's unconditional relaxation.
- Transaction lock/DAG metrics have new names and dashboard queries/legends.
  WARN failure diagnostics include slot-global task and raw-entry/local indices.
  Added real-SVM ten-task concurrency/vote order, signature-only rejection, and
  same-entry program/stake-cache rollback coverage at widths 1 and 2.
- Final full gate passed 813 top-level tests (433 replay); native queue suite
  passed 47 tests. One earlier gate stopped on existing CLI DNS resolution and
  passed isolated retry, followed by the complete gate, without a code change.
  Reviews found no remaining actionable issues after diagnostic/fixture fixes.
  No hosts, checkpoint schemas or package versions changed. Performance and
  independent native-runtime acceptance remain unproved.
  [Commands, metric changes and limits](docs/reports/2026-09-09-native-transaction-scheduling.md).

## 2026-09-09 (native verified compiled-load rediscovery)

- Published Agave `fb561e6d0bebee926f49593dd8c0fee9f392092c`: optional per-call
  ProgramLoadCache after native AccountLoader resolution, with opaque source
  identity and native-issued weak verification receipts. Default Bank/preparation
  paths remain disabled; hits rejoin native visibility, metrics and cooperative
  insertion. Prevent aliased ProgramStatistics self-merges during unloaded reuse.
- Added driver-scoped weak discovery of already-charged compiled wrappers and
  private-processor-lifetime acquired leases. Only successful retained admission
  registers provenance; freeze shares the original charge. Explicit normal and
  abandoned/poisoned teardown destroys the private processor before its leases.
  Discovery has hard count/subquota bounds within existing caps and cold fallback.
- Sparse gap-10 workload uses one new load versus five with discovery disabled,
  with matching state/hash and four shared payload/charge acquisitions. Native
  private-cache misses remain five in both arms; they are not compilation counts.
  Prior alternating/rotating reuse and the 40-bank root-runway fixture remain.
- Final full gate passed 802 top-level tests (422 replay). Native suites passed
  with and without metrics; reviews found no confirmed defects. Added controlled
  source-drop, poisoned abandonment, exact metric and static-layout budget tests.
  No live/JIT throughput claim or host work. Pins move coherently; the only new
  lock dependency edge is SVM to the already-locked SHA-256 implementation.
  [Evidence and ownership limits](docs/reports/2026-09-09-verified-compiled-rediscovery.md).

## 2026-09-09 (bounded useful-idle compiled retention)

- Replace used-this-bank-only propagation with an eight-slot optional idle grace;
  propagation does not refresh access. Capture native retention_score once per
  eligible entry, admit by score with deterministic pubkey ties, then restore
  pubkey ordering. Preserve exact-parent private indices and latest-version,
  environment/deployment/ancestry barriers. No unsafe reload or interner added.
- Charge the existing temporary candidate-vector capacity and filtered frozen
  metadata separately; quotas, global headroom and optional cold fallback are
  unchanged. Tests cover score ordering, real pin/refund lifetimes, expiry and
  latest closed/unloaded/failed-verification barriers, including future stats.
- Same-input 48-bank fixtures reduce loads 24 -> 1 (alternating) and 48 -> 3
  (rotating), with matching hashes/accounts and shared payload/charge identity.
  The original quota/runway fixture reaches durable root 10 without cap changes.
  ARM64 timing medians do not improve; this is reload avoidance, not a measured
  throughput or JIT gain. Before-source archival limitations are explicit.
- Full local gate passed 795 top-level tests (415 replay), including a final
  rerun after adding direct failed-verification barrier coverage. Review found
  no introduced correctness defect. Pins/dependencies/checkpoints/hosts unchanged.
  [Benchmark and evidence](docs/reports/2026-09-09-useful-idle-cache-retention.md).

## 2026-09-09 (fee admission, migration environment and pre-freeze repair)

- Refuse unsupported dynamic and non-5000-target fee governors at manifest parse
  and before replay initialization, including resume. Preserve native irrelevant
  min/max/burn inputs; no governor state or checkpoint format was added.
- Correct migration environment ordering: inherited current/matching upcoming
  selection during feature migration, post-activation current installation after
  epoch reward initialization, and inherited-current cache merge. Published Agave
  `39bf2ac4a75417d6b72f68a732765ce090c1787c` adds an independent native Bank
  migration fixture only; native production code is unchanged. Both sides test
  the same real ELF and ten environment cases with account/capitalization/cache
  assertions. Existing bm sibling/rollback controls remain.
- Add bounded, charged authoritative pre-freeze rejection metadata. Accepted
  exact-hash confirmation now activates existing duplicate replacement discovery
  for never-frozen failures. Preserve hashless identity, failed-status rollback,
  generation fencing, matching-freeze completion, local winner precedence and
  root-retired tombstones. No ancestor service or new store recovery mode.
- Full local gate passed on first invocation: 792 top-level tests, including 412
  replay. No snapshot-test retry. Native migration suite passed 50 tests; reviews
  found no introduced defects. Pins move coherently; no package versions or
  dependency lists change. No hosts were touched. Operational compatibility and
  broader recovery/performance acceptance remain open.
  [Evidence and limitations](docs/reports/2026-09-09-admission-migration-rejection-repair.md).

## 2026-09-09 (sysvar, ordered rent and reward close-out corrections)

- Published Agave `2299355959d9804610ba5c41dd0368660acee4bf`: shared sysvar
  inheritance/funding and ordered rent-activation helpers. Native Bank stores
  every intermediate rent transition; the native capitalization/store path is
  unchanged. No dependency versions or additional packages changed.
- Removed recurring snapshot account templates in bm. Current branch fields
  feed sysvar construction; explicit sysvar stores account for capitalization
  once. Rent, StakeHistory, LastRestartSlot and EpochRewards use that path,
  separate from reward issuance, fee burns and migration accounting.
- Preserve ordered rent account effects; fix block_revenue_sharing EpochRewards
  close-out to burn actual account excess, and allow absent historical commission
  maps to fall through while retaining malformed-present failures.
- Full local gate passed on first invocation: 781 top-level tests, including
  403 replay; two child subprocess executions are excluded from that total.
  Added production-path balance/capitalization/hash/sibling/clean-reopen coverage.
  Test-only aligned ELF storage fixes the previously observed fixture alignment
  assumption without changing production loading or ELF bytes. Native tests and
  normal-feature check passed; source review found no introduced defects.
- No hosts or stores were touched; complete epoch parity and live acceptance
  remain open. [Commands and limits](docs/reports/2026-09-09-sysvar-rent-reward-corrections.md).

## 2026-09-09 (pinned gossip admission contract)

- Ported the pinned `SlotVoteTracker::add_optimistic_vote` admission kernel into
  `SlotConfirm`: two-distinct-hashes-per-voter-per-slot budget (third hash
  dropped pre-tally, verbatim), per-hash one-shot 52%/2/3 crossings computed
  latch-independently with the pinned floor formula, budget charged on admitted
  first (voter, hash) including zero-stake. Checkpoint serialization is
  byte-identical; the parity differential now covers two-hash streams and exact
  floor boundaries against the shared pinned tracker.
- Conflicting duplicate-confirmed crossings (second distinct hash > 52% for a
  latched slot, including post-2/3 flips) now record a sticky conflict and the
  feed fails closed with a typed `RetainedInvariant` fatal quoting the pinned
  split-tolerance rationale. Three tests that codified silent survival now
  assert the fatal; local-vs-gossip precedence remains pinned parity.
  Confirmed-slot re-observation no longer charges the terminal intake quota.
- Listener: root+50,000 future bound on gossip intake, exactly-once
  is_new+positive-stake shadow forwarding (gate pruned at the tracker's applied
  floor), and a bounded(1024) shadow channel with full/disconnected drop
  counters. Feed gossip drain raised to drain-until-empty (≤64 batches).
- Full local gate passed 767 tests (390 replay, 96 shred, 51 bm) with zero
  failures. Independent review's five findings (confirmed-slot intake exposure,
  forward-gate band, disconnected accounting, two doc inaccuracies) were fixed
  and re-gated. No Agave change was needed; Cargo.lock untouched.
  [Commands, coverage, limits](docs/reports/2026-09-09-gossip-admission-contract.md).

## 2026-09-09 (account-lock admission and snapshot image verification)

- Adopted the pinned `validate_account_locks` in replay entry admission after
  ALT resolution: feature-selected 64/128 limit (`increase_tx_account_lock_limit`)
  and full static+dynamic key uniqueness, in pinned first-error order
  (duplicate message hash, then lock validation, per index). Failures are
  block-rejecting with no fees/statuses/writes, matching pinned replay
  semantics. Valid-transaction behavior is unchanged.
- Added bootstrap account-image verification: folds the pinned
  `AccountsDb::lt_hash_account` over every merged base winner (order-independent
  LtHash, rayon per shard), compares the full 2048-byte lattice result and
  capitalization against the manifest, and stamps `meta/image_verified` before
  any publish gate. Tampered winner bytes or wrong capitalization now abort
  bootstrap with nothing reusable.
- Bound the selected snapshot identity to extracted content on network full,
  incremental, and local-archive paths: manifest slot and lattice checksum must
  equal the content-addressed filename identity, else `IdentityMismatch` bails
  immediately without burning ranked peers (availability trade-off documented).
- Full local gate passed 742 tests (385 replay, 54 snapshot, 43 store) with
  zero failures. Independent review found no blockers; two low-severity
  documentation fixes were applied. Cargo.lock gained only the two expected
  `solana-accounts-db` consumer edges; no Agave change was needed this slice.
  [Commands, coverage, limits](docs/reports/2026-09-09-account-locks-snapshot-verification.md).

## 2026-09-09 (shared Core-BPF checks and hardened archive admission)

- Published Agave `079520136f` Core-BPF reader/synthesis extraction and
  `1eec90b0590d7d995d1dd32e99e1a87238d1b645` shared hardened archive visitor.
  Native callers use the same implementations; Bank migration effects and native
  filesystem extraction remain in their original runtimes.
- Replaced bm Core-BPF validation/error/synthesis copies with native imports and
  two Rent adapters. Corrected the zero-rent floor to one lamport, preserving
  native layout, authority/error order and fail-loud storage reads.
- Adopted the shared snapshot visitor, supported version validation, GNU sparse
  logical reads and exact bounded payload reads. Added duplicate-slot fences and
  create-new landing to prevent filename/alias overwrites. Explicit bm restrictions
  refuse logical AV/manifest/status entries over 512 MiB and cross-archive slot
  overlap; these are not complete native acceptance or global-memory parity.
- Full local gate passed 724 tests, including 379 replay. Targeted native tests
  passed 49 Core-BPF, 7 external Core-BPF, 32 snapshot unit and 1 external snapshot
  test; a separate normal-feature Core-BPF consumer also passed 7 tests. Reviews
  found no introduced defects. No package versions or checkpoint format changed,
  and no hosts/stores were touched. Authentication and lifecycle work remain open.
  [Commands, failures, limits](docs/reports/2026-09-09-runtime-imports-core-bpf-snapshot.md).

## 2026-09-09 (shared native consensus and HSF)

- Published Agave `47e42d3d47ba25766ac04046246e62fab591553b`: moved HSF and
  five consensus leaves into runtime, with core reexporting the same types and
  retaining its ForkChoice/Bank/Tower adapter. Native map-based vote updates
  delegate to the shared epoch-stake lookup kernel. Existing algorithm ordering
  and failure behavior remain; no private HSF fields were exposed.
- Deleted six bm implementations (2,480 lines), replacing them with runtime
  reexports. Shadow and fixtures supply actual bm stake tables; pending-epoch
  deferral, max-slot/min-hash normalization and adapted Tower selection remain.
  No solana-core/validator packages or package versions were added. Removed
  unused direct log/trees edges; runtime's trees helper stays dev-only.
- Full local gate passed 710 tests, including 375 replay. Count transition:
  715 minus 14 moved leaf tests plus nine grouped consumer-contract tests.
  Native validation passed 264 tests across runtime, core consensus, repair and
  selected replay cases; one pre-existing replay test remained ignored. Normal
  core/runtime library checks passed. Reviews found no defects.
- Updated selected-source provenance to distinguish runtime implementations,
  native core adapters and remaining local Tower adaptation. No host/store work,
  live speedup or independent whole-replayer parity is claimed.
  [Validation and scope](docs/reports/2026-09-09-runtime-imports-consensus.md).

## 2026-09-09 (native reward/stake import slice)

- Published Agave `500035cd1f45f9ec7c29e5b962beae12563922f3`: explicit Tower
  redemption facade, points/environment exports, stake dispatch and distribution
  rent-cap re-export. Native algorithms, constants and failure semantics remain
  unchanged; no public Bank services or Alpenglow input types were added.
- Replaced bm reward/credit/commission-split arithmetic, rent adjustment and stake
  dispatch with imports. Fresh and restored callers pass actual environment
  flags. Native VAT selection replaces the local filter with one additional
  shallow input-map clone. CCC payout, plan retention and checkpoint state stay
  local. No dependency versions or checkpoint format changed.
- Added regression coverage for native migration-marker termination and explicit
  non-stake/no-credits adaptation; commission vectors now use real redemption.
  The marker behavior is a correction relative to the removed bm loop, not a
  universal mechanical-equivalence claim.
- Full local `make gate` passed 715 tests (375 replay). Agave passed 10 external
  consumer tests, 24 reward, 17 stake and 79 partitioned-reward upstream tests,
  plus a normal-feature library check. Source review found no defects. No hosts
  were touched, and no live performance/full-parity pass is claimed.
  [Commands and evidence](docs/reports/2026-09-09-runtime-imports-rewards-stakes.md).

## 2026-09-09 (first paired runtime export/import slice)

- Recorded the operator-approved [paired runtime plan](docs/design/agave-runtime-imports.md)
  for bm `v0.1-agave-runtime-imports` at base `eb3e388` and Agave
  `bm-4.2.1-runtime-exports` at base `3e516432` in isolated worktrees.
- Baseline result: `/usr/bin/time -l make gate` passed in 434.33 s,
  712 top-level tests including 372 replay tests.
- Published Agave export `1d43ffdf9c34c4dc9e75767c413c743d059a8810` makes 15
  visibility changes with no function-body changes. Four external tests, five
  upstream timestamp tests, one slot test and the normal-feature library check
  passed. Native LTO required invocation-only overrides recorded in the report.
- Imported timestamp and slot-parameter algorithms; retained bm snapshot and
  year-duration adapters and all existing tests. All 75 Agave patch sources now
  resolve to the export SHA. Lockfile changes are source identities and one
  direct runtime dependency edge only, without version or checksum changes.
- Integrated `make gate` passed 712 tests, including 372 replay tests. Selected
  source provenance and production feature checks passed; independent source
  review found no defects. This is not a live performance or full parity pass.
  [Commands, failures and evidence](docs/reports/2026-09-09-runtime-imports-first-slice.md).
- Added the branch-local A1 protection warning from the original worktree's
  04:48Z resume on `7525bef`. No live host verification or host work was performed;
  original-worktree uncommitted operator documentation remains untouched.

## 2026-09-09 (A1 quota diagnostic and night close-out)

- Exact `7525bef` passed A1's full gate and fresh self-check. Approximately 31 min
  replay produced 3,829 exact matches, zero mismatch, and a supported clean
  checkpoint at `445516609`. Optional cache refusals no longer blocked first-root
  or continuing root progress; preimages stayed 13-29 MB.
- Near-tip target failed: 2.048 matches/s versus 3.144 tip slots/s. Cache/JIT remains
  dominant under quota pressure; no sustained speed or full parity pass claimed.
- All bm hosts cleanly idle or terminal-and-preserved at 04:31Z. Sahil original
  reference healthy and unchanged. No data deletion or additional reopen selected.
  [Final evidence and safe handoff](docs/reports/2026-09-08-core-replayer-night.md).

## 2026-09-09 (cache warmup wedge and optional lifetime quota)

- D1 `4869d4c` passed 710 tests and showed 1.87x same-bank warm handler speedup,
  but optional cache retention blocked the first root after 31 banks. Typed wedge
  fatal preserved a terminal store; no new root/match or clean checkpoint passed.
- Added separate lifetime payload/metadata cache subquotas totaling 1/8 of retained
  limit, bounded hot-seed propagation and owner/quota/refusal metrics. Global
  cap/high-water/wedge behavior unchanged; optional refusal cold-loads.
- Full local gate and source review passed. Forty real-ELF banks under quota
  pressure retain hot code and make durable Tower-root progress.
- Operator selected A1 fresh diagnostic with measured disk sizing and 64 GiB
  reserve, no cleanup. [Evidence](docs/reports/2026-09-08-core-replayer-night.md).

## 2026-09-09 (clean reopen attribution and bounded compiled-cache reuse)

- D1 `debd533` passed 709 tests, added 915 exact matches after the named clean
  reopen and clean-stopped. Finalized advanced and preimages stayed 15-20 MB.
- Measured program cache 54.58% of summed returned SVM-call time, with JIT 26.94%
  and ELF 17.92%; implemented exact-parent loaded-entry reuse in fresh private
  cache maps with shared charged compiled allocations and cold fallback.
- Source review and full local gate passed; same-slot conflicting ELF versions,
  upgrades/close, environments, pressure and rollback remain isolated. No
  dependency or checkpoint identity change. Live speedup is not yet established.
- [Diagnostic and benchmark selection](docs/reports/2026-09-08-core-replayer-night.md).

## Core night (D1 live CCC validation; finalized pin and timing follow-up)

- `5d9d4c7` gated on D1, passed fresh self-check/startup and clean-stopped after
  2,210 exact matches. Bank/view counts remained bounded, but throughput and
  overall retained-byte stability failed the diagnostic target.
- Fixed finalized publication when supermajority equals the previous applied
  root, including no-new-root catch-up, monotone publication and exact historical
  snapshot/preimage-release regressions.
- Added bounded pinned-SVM timing labels for returned handler calls, including
  rejected work. Exposes existing overlapping cache/load/JIT/execute scopes;
  no cache behavior changes. Direct timings dependency keeps the existing pin.
- Operator selected the exact clean D1 checkpoint for a diagnostic reopen.
  [Measurements, checkpoint and limits](docs/reports/2026-09-08-core-replayer-night.md).

## 2026-09-08 (core night: active inflation collector fix-forward)

- `6476b3f` passed P1/D1 full gates. P1 extracted epoch-1031 snapshot 445447490
  but failed before replay at the existing unported CCC guard; failed extraction
  and evidence remain closed and preserved, with no checkpoint or capture pass.
- Ported pinned inflation collector accounting, including destination collisions,
  invalid/overflow burns, post-VAT balances, incinerator ordering and exact
  capitalization versus EpochRewards consumption. No dependency/schema change.
- Full local gate passed the port; strengthened the real clean-reopen reward
  fixture with active CCC, different historical/current rates and collectors,
  and unpaid stake rewards. No commission is repaid after restart.
- Operator selected D1 fresh validation to avoid retiring P1's failed extraction.
  [Evidence and remaining limits](docs/reports/2026-09-08-core-replayer-night.md).

## 2026-09-08 (core night: retained-chain and block-rejection local validation)

- Reproduced and fixed retained descendant account-chain growth across rolling
  roots, including exact stake-history rebasing, bounded incremental internal
  replacement, immutable historical reads and poisoned-writer failure tests.
- Removed the arbitrary 512-hop ancestry cutoff without guessing missing edges.
- Matched pinned Agave outer transaction/sanitation rejection, retaining valid
  processed-failure and FeesOnly effects; added shared-failure precedence,
  concurrent rejection/pressure ordering and bank-qualified evidence regressions.
- Full local `make gate` passed. The first gate exposed invalid duplicate-bearing
  boundary fixtures; successful streams now exclude duplicates and separate
  snapshot/restart probes require exact AlreadyProcessed rejection.
- Read-only host preflight completed. Approved A1 evidence copies were verified;
  cleanup stopped because the approved privileged reference-check tool is absent.
  No original stores were removed. [Evidence and limits](docs/reports/2026-09-08-core-replayer-night.md).

## 2026-09-08 (tower-split roots landed; registry-tag leak fixed; residual view leak measured)

- Landed the split-root architecture (operator go on the audit's item 1) in
  `73cc49f`: `RootAuthorization` (Supermajority | Tower) on the writer,
  31-lockout eviction evidence from the ShadowTower, `apply_cluster_roots`
  applying at max(tower, supermajority), Rooted events/account updates at
  applied-root cadence (agave ROOTED semantics) with served
  Finalized/cluster-finalized/Confirmed publications supermajority-gated;
  eviction unit test + coordinator split regression. 699-test gate green
  locally and on P1/A1/D1.
- Live validation on P1 proved the design: unrooted span collapsed to 32
  banks, applications fire per eviction, serving tracks the supermajority
  root — the catch-up-lag capacity wall is gone. Default-cap legs still died
  at the cap, driving a three-instrument diagnosis:
  `11c0466` per-owner budget gauges (preimage exonerated at 0.38 GB;
  scratch_write dominant), `065709d` span/count gauges + per-application
  INFO log (linear +35 MB/application, path_len 1, span 32),
  `b64e4bc` live view/scratch/registry counters (+1 registry bank and +1
  view per application).
- `ab39725` fixed the first leak: the frozen root record now preserves
  `retired_tag` when the writer anchor replaces it, so the next retirement
  marks the ObserverForks registry entry dead (a None tag skipped mark_dead).
  Registry count holds flat at 32; default-cap leg life extended ~2 -> ~18
  minutes. Residual blocker (recorded, next session): exactly +1
  FrozenAccountView (~25-35 MB) per application outlives its registry entry.
  [Session report](docs/reports/2026-09-08-tower-split-roots-and-ratchet.md).

## 2026-09-08 (verbatim Agave audit: root stall root-caused; machines closed out)

- Completed the 1:1 pinned-Agave comparison of the replayer (`377215f` vs
  fork `3e51643` = upstream v4.2.1 + shred export) —
  [audit report](docs/reports/2026-09-08-agave-verbatim-replay-audit.md). The
  root stall is attributed to two compounding deviations, not vote processing:
  bm gates retention release on the cluster supermajority root (trailing the
  frontier by the full catch-up lag) where Agave roots at its local
  31-lockout tower cadence with supermajority roots as a read-side floor; and
  bm charges ~8-10 MB/bank reservations plus per-(key,anchor) preimage
  captures where Agave charges deduped written bytes with metadata-only
  squash. Fix direction recorded (top item: split the retirement root from
  the served Finalized root — architecture change awaiting operator go).
  Gossip-vote handling, HSF weight sources, and 0.52/2/3 thresholds are
  confirmed verbatim; the stale CLAUDE.md fork-choice source-map row is
  corrected to `lib/replay/src/shadow.rs`.
- Close-out verification (read-only, 12:01-12:05Z): no bm process or tmux on
  P1/A1/D1, all worktrees clean on the branch; P1 is at `ed8c76b`
  (correcting STATUS's `4827c6a` claim); all night fatal-evidence sets and the
  A1/D1 terminal stores verified in place; sahil reference healthy
  (processed 445,333,413). No store opened, removed, or modified.

## 2026-09-08 (retention-capacity night: four fixes, catch-up-to-tip, ratchet attributed)

- Landed `a6d520b` (696-test gate): the near-cap typed fatal in
  `run_speculative_step` became 15/16 high-water deferral with a 180s
  sustained-wedge fatal (at high water, applied root static, bytes not
  falling); `BM_MAX_RETAINED_BYTES` env-tunable (default 8 GiB unchanged);
  `bm_replay_retained_limit` gauge; production-coordinator regression proving
  `apply_root` + retire strictly releases `retained_bytes` (no coordinator
  ratchet), deferral at a full budget, and resume.
- Landed `5bc53e0`+`b203e4a` (697): at high water selection continues
  restricted to children of the vendored-HSF best head — blanket deferral had
  closed the drain valve (root evidence arrives through vote-account states in
  newly frozen banks; the a6d520b P1 canary wedged exactly there and the
  typed backstop fired as designed). `b203e4a` is the clippy allow `5bc53e0`
  missed.
- Landed `ed8c76b` (697): the b203e4a P1 canary raced the writer to the cap
  (root validation lost the last 11 MB at 8587055697/8589934592), so at high
  water at most ONE root-progress slot executes per applied-root advance.
- Landed `4827c6a` (697): `BM_MAX_BRANCH_DEPTH` env-tunable (floored at the
  512 default) — the A1 28-GiB soak halted typed on a 512-deep retained
  chain, a pre-cutover design default that no longer bounds only optional
  speculation.
- Host validation of the generation: P1's ed8c76b canary **reached the live
  tip** before dying at the 8-GiB cap on a 14.5-KB required intake; A1's
  28-GiB leg showed root == frontier the whole run (cap sizing fixes root
  cadence); 36 GiB on A1 also filled — the catch-up span (~2,400 slots ×
  ~14 MB) structurally matches any cap that fits 62.8-GiB RAM, and
  sub-cluster-cadence throttling starves the root permanently (vote evidence
  is transient). Ratchet attributed to `stage_commit`'s per-anchor preimage
  capture (overlay.rs:848-900). Full evidence and host rotations in the
  [night report](docs/reports/2026-09-08-retention-capacity-night.md).

## 2026-09-08 (first cutover canary: authority live, capacity fail-closed)

- P1 passed the full 693-test gate on `8357d8c` and ran the first live
  cutover canary (operator-launched, default paths, no capture). Observer
  authority was acquired, retained execution ran with HSF-consistent
  selection, exact-hash >2/3 confirmations published, and 151 slots were
  writer-rooted with 152/152 oracle matches and zero mismatch. The leg then
  halted typed-fail-closed on the 8-GiB retained-account budget — the
  pre-cutover near-cap fatal at `feed.rs:2080` that must become high-water
  deferral now that retained execution is the only engine. P1 retained-only
  throughput measured 1.55 slots/s vs 2.9 tip. Failed store and logs removed
  after evidence extraction.
  [Canary report](docs/reports/2026-09-08-s7-cutover-p1-first-canary.md).
- Hosts rotated for the night session: the A1 `8ac2764` leg was ended by the
  operator and A1 is idle on the branch with `~/.blockmachine` removed (the
  soak host); D1 reactivated on the branch (superseding its
  historical-evidence-only status), its superseded `headroom-5d03552-d1` root
  removed after evidence check; P1 idle with an empty `~/.blockmachine`;
  sahil unchanged. STATUS owns the five-phase night plan.

## 2026-09-08 (S7 one-shot latch removal; observer authority is production)

- Landed the big-bang cutover on branch `v0.1-observer-cutover` (base
  `5d03552`) under an explicit operator decision that waived the
  divergence-window and S6-capture prerequisites for this branch only. The
  feed acquires `ObserverRootWriter` before replay; all execution is retained
  (`with_retained_parent`); roots apply through `writer.apply_root` at
  supermajority-root cadence with exact frozen ancestry (no clamping);
  shutdown drains the served confirmed obligation through
  `bridge.stop_serving_banks()` + `writer.finish()`, with main owning the
  final metadata publication. Losing siblings never enter the slot-only
  oracle. [Cutover report](docs/reports/2026-09-08-s7-cutover-latch-removal.md).
- Deleted the 52% subtree latch (`bm_shred::ForkChoice`), the raw descendant
  vote harvest, `ConfirmedGate`/`Committed` phases and their view watermarks,
  the listener's fork-choice half, repair's fork-choice fallback, the gate
  metric family and dashboard panels, and bm-latch parity fixtures. Verified
  gossip now feeds only exact-hash confirmation and switch evidence (P0-2's
  unverified-stake deviation closed). New production coordinator test drives
  siblings → winner rooting → served-bank drain → checkpoint/reopen end to
  end. Full local `make gate`: **693 tests**, all checks and release build
  passed. No host has run this revision; S6/S8 remain open.

## 2026-09-07 (required confirmation headroom)

- P1 passed the `dd409f6` 730-test gate and fresh bootstrap, then failed after
  887 exact matches on required confirmation-evidence capacity. Its capture
  retained 1,767 valid contiguous transitions but omitted `end` after abort;
  store and quarantine remain closed. [P1 report](docs/reports/2026-09-07-observer-root-p1-canary.md).
- Reproduced optional intake exhausting the hard quota before a frozen-bank
  vote. Reserved entry and atomically enforced byte headroom for required work,
  preserved accepted tallies, added capacity discriminators and refund/binding/
  concurrency regressions. Hard caps and vote thresholds are unchanged. Full
  local gate: **735 tests**, all checks and release build passed. A fresh D1
  diagnostic is selected; the original P1 branch is not uniquely attributed.
  [Fix report](docs/reports/2026-09-07-confirmation-headroom.md).

## 2026-09-07 (observer root writer and duplicate lifecycle prepared)

- Prepared an explicitly inactive observer-root writer using the existing sole
  flush worker. Tests persist a winning sibling's actual deltas, restore exact
  root/epoch/reward/status state, preserve old pins, exclude canonical writes,
  and poison confirmed/root contradictions and concrete oracle mismatches before
  mutation. Malformed proposals and unresolved future evidence are distinct from
  authenticated contradictions. The canonical latch remains active.
- Completed separate duplicate-52% and bank-local duplicate evidence, actual
  loser/status/progress removal, slot-keyed processed replacement/fallback,
  unknown-winner wire repair and real-SVM hash verification. Added multi-height,
  ambiguous-vote restoration, shared rejected-prefix, and saturation regressions.
  Full local `make gate`: **730 tests**, all checks and release build passed.
  [Preparation evidence](docs/reports/2026-09-07-observer-root-preparation.md).
- A1's `8ac2764` clean reopen closed lag and passed a 20-minute near-tip diagnostic;
  ready-step retained wall share fell 36.12% to 16.10%. Later lag and oracle
  age-outs keep sustained acceptance open. Sahil remains healthy after the exact
  unused-archive retirement; its journal still does not satisfy S6.

## 2026-09-07 (A1 advancing; redundant replay cadence bounded)

- `b331899` passed the P1/A1 full gates and fresh A1 replay surpassed the prior
  panic length, with 4,751 matches and 1,333 retained executions at 09:16Z.
  Near-tip acceptance remains open. Its measured retained-step wall cost was
  36.12%, motivating a smaller opportunistic budget while preserving four-bank
  polling and all Wait/pressure/drain work. Full local gate: **694 tests** plus
  checks/build passed; a named clean-stop/resume benchmark is selected, not yet
  measured. [A1 baseline](docs/reports/2026-09-07-pending-metadata-a1-diagnostic.md).

## 2026-09-07 (pending metadata adoption fix; STRAND evidence narrowed)

- A1's fresh `f3240d7` diagnostic exposed a None-versus-validated-metadata
  assertion during canonical advancement. Reproduced late pending completion
  without a surviving peek, fixed adoption/hydration, and retained genuine
  metadata/hash/parent conflict failures. Full local gate: **693 tests** plus
  all checks/build passed. The failed A1 store remains closed and quarantined;
  another fresh diagnostic is selected after bounded capacity reclamation.
  [A1 report](docs/reports/2026-09-07-prelatch-a1-diagnostic.md).
- Recovered historical ALT signatures and correlated the exact extension with
  preserved bm logs. The cluster extended 20 to 26 addresses; bm executed that
  transaction with a payer rent failure. This narrows STRAND C to the prior
  payer/rent-state boundary, not a demonstrated successful extension lost at
  promotion. [Evidence](docs/reports/2026-09-07-strand-reference-evidence.md).
- Sahil's pinned minimal-index reference completed index construction and
  entered live replay without a new OOM. Strict capture and matched-window
  acceptance remain open. [Reference report](docs/reports/2026-09-07-pinned-observer-night.md).

## 2026-09-07 (spool-floor fix live-validated; A1 diagnostic selected)

- `f3240d7` passed P1/D1 full gates (691 tests). The named clean D1 seed
  checkpoint reopened without snapshot acquisition, added 2,460 exact matches,
  exercised 701 retained banks and clean-drained 32 slots to checkpoint
  `444982387`. Zero mismatch/age-out/prefetch/flush error; near-tip validation
  failed because the 32-GB host did not close its lag. A fresh A1 diagnostic is
  selected under the session authority, not a D1 performance or S6 waiver.
  [D1 evidence](docs/reports/2026-09-07-spool-floor-d1-resume.md).

## 2026-09-07 (first-bank canary stall reproduced and fixed locally)

- P1 and D1 passed the full 688-test gate on `83f1c93`. D1 passed fresh mainnet
  status/bootstrap initialization and self-check, then stalled at the snapshot.
  Its supported stop published a clean seed-only checkpoint. The temporary spool
  filter floor could not reset to the snapshot root because `set_root` used
  `fetch_max`, rejecting nearby repair and completed-window peeks. Restored the
  handoff reset without weakening the window's monotone actual root. Three
  production-path regressions and the full 691-test local gate passed. Live fix
  acceptance is pending. [D1 report](docs/reports/2026-09-07-prelatch-d1-canary.md).

## 2026-09-07 (integrated pre-latch prerequisites; local gate)

- Integrated exact snapshot block identity and status-cache bootstrap/restart,
  historical retained execution, branch-local epoch/reward state, bank-state
  root evidence, exact ancestry/retention, pinned commitment serving and bm
  source capture. Completed the associated shred recovery/repair and Tower
  input work. The canonical latch remains enabled and has the only live store
  promotion path. Full local `make gate`: **688 tests**, formatting, all-target
  check/Clippy and release build passed. Earlier integration failures and
  review-triggered regressions are recorded in the
  [local report](docs/reports/2026-09-07-prelatch-integration.md).
- P1/D1 capacity preparation completed with explicit inventories and preserved
  evidence; D1 supported stop published a clean checkpoint before obsolete bench
  data disposal. No store was reopened. [Preparation evidence](docs/reports/2026-09-07-prelatch-host-preparation.md).
- Sahil built and launched the pinned minimal-index observer with a derivative
  resolver journal. Bootstrap and complete independent transition capture are
  not established; the journal is explicitly incomplete, not S6 evidence.
  [Reference lane](docs/reports/2026-09-07-pinned-observer-night.md).

## 2026-09-06 (retained-bank host diagnostics; A1 left running)

- Candidate `cb2a9e5` passed the full 570-test gate on both hosts using isolated
  disk-backed `TMPDIR`. P1's initial failure was followed by same-workspace-binary
  `ENOSPC` reproduction; no tests were weakened and no old tmp state was cleaned.
  P1 fresh replay exact-matched 5,468 banks, exercised 77 speculative executions,
  and clean-stopped at `444875654`, but missed near-tip validation. The operator
  explicitly selected an A1 diagnostic despite that P1 limitation.
  [P1 evidence](docs/reports/2026-09-06-retained-bank-p1-canary.md).
- A1's old `30c8027` supported stop hit its 840-second root-drain timeout after
  the vote listener exited early. No signal escalation occurred. The operator
  separately approved deleting only that run's ledger/snapshots after evidence
  preservation; logs/default ledger/P1 state were retained. The new `cb2a9e5`
  leg launched fresh at 21:11Z, passed self-check and a 20-minute near-tip window,
  and remains running in `bm-a1-soak-cb2a9e5`. At 22:00Z:
  **7,107 = 7,100 matched + 7 pending**, zero mismatch/age-out/prefetch/flush error,
  80 speculative executions. This is diagnostic evidence, not parity or 48-hour
  acceptance. [A1 handoff](docs/reports/2026-09-06-retained-bank-a1-diagnostic-soak.md).

## 2026-09-06 (retained-bank local validation; host rollout authorized)

- Added current-anchor retained primary/sibling/descendant execution: immutable
  account pins and deltas, exact parent block IDs, sparse cumulative cache state,
  private program caches, complete canonical workspace restoration, and bounded
  fair discovery/selection. Validated version reads enforce pinned fixed-FEC
  layout and chain predicates without consuming canonical payloads. Review
  regressions closed capacity-fatal/churn/starvation paths, skipped-parent-hash
  pruning, and cooperative-loader panic deadlocks. The full local `make gate`
  passed **570 tests**, formatting, check, Clippy, and release build. Details and
  limits: [local validation report](docs/reports/2026-09-06-retained-bank-local-validation.md).
- The operator approved commit/push, P1 canary, then a fresh isolated A1 soak
  after supported clean stop. Read-only preflight found P1 idle and A1 still
  advancing on `30c8027`, with 220 computed age-outs and no observed reconciled
  mismatch. No acceptance gate or historical-store reuse is implied.

## 2026-09-06 (local landing prerequisites; not deployed)

- Validated the first speculative-landing slice on the working tree based on
  `87e46b5`: fail-closed root drain/checkpoint authorization, listener lifetime,
  failed/panicked flush-barrier handling, exact-freeze confirmation, and corrected
  Tower thresholds with bank-local vote statistics and same-epoch sparse cache
  rollback. Missing live stake-capture input now refuses startup. Added strict
  hash-qualified trace comparison with explicit incomplete evidence; production
  capture remains unwired. The final full `make gate` passed **522 tests** plus
  formatting/check/Clippy/release build after clearing stale local parity build
  artifacts; the initial integrated gate failure is preserved in the
  [checkpoint report](docs/reports/2026-09-06-spec-replay-landing-prerequisites.md).
  No deployment, latch removal, or checkpoint-format change. The operator
  subsequently selected this validated checkpoint for commit and push.
- Read-only A1 follow-up at 07:46Z found the unchanged `30c8027` canary near tip:
  **52,660 computed = 52,604 matched + 44 age-outs + 12 pending**, zero
  reconciled mismatch/flush error/prefetch fault, and continuing direct decode.
  Additional age-outs keep coverage acceptance open. P1 remained idle at the
  earlier check. No host or store mutation; Keep Running remains selected.
  [Evidence](docs/reports/2026-09-06-a1-canary-30c8027-followup.md).

## 2026-09-06 (candidate pushed; A1 rotation selected)

- Committed and pushed the validated blocker candidate as `30c8027` on
  `v0.1-spec-replay`. The operator selected A1 rather than P1 for the fresh
  canary, with isolated paths and existing data preserved.
- Read-only inspection found P1 idle with a partial extraction left by an
  exit-137 run; P1 was not changed. A1 was still running `5678e5f`, at tip but
  oracle-starved: two samples held 4,908 matches and 8,192 pending while
  computed/age-out counts rose from 57,327/44,227 to 57,585/44,485, with zero
  reported mismatches. These are pre-stop samples, not final accounting.
- The supported `make stop` on A1's unchanged checkout returned success and
  verified a clean checkpoint at `444682478` (02:46:32Z). That store remains
  closed and evidence-degraded; no reopen was selected. The idle checkout was
  switched to the task branch and fast-forwarded to `30c8027` for its gate.
- A1's complete `make gate` passed, including **488 tests** and the release
  build. An initial shell-PATH failure was retried using the already installed
  Cargo; no package or host configuration changed. The fresh candidate started
  in tmux `bm-canary-30c8027` at 02:55:35Z and passed snapshot self-check at
  `444686609`. A 03:29Z sample showed **4,044 computed = 4,039 matched + 5
  pending**, zero mismatch/age-out/prefetch/flush error, and lag 3.
- Direct decode was initially zero while repair supplied the run. The operator
  selected **Keep Running**; direct decode subsequently rose from 199,452 at
  03:35:19Z to 331,813 at 03:36:58Z without an agent network/configuration change.
  The latter sample had **5,442 computed = 5,436 matched + 6 pending**, zero
  mismatch/age-out/prefetch/flush error, and lag 5. The gap/recovery cause was
  not attributed and canary acceptance remains open. The
  [A1 handoff report](docs/reports/2026-09-06-a1-canary-30c8027-handoff.md)
  records the live paths, executable identity, samples, and remaining limits.

## 2026-09-06 (local STRAND/oracle hardening; runtime acceptance still open)

- **Candidate based on `5678e5f`, validated before deployment:** scratch writes
  now freeze against the independent raw hash-input map before filtering
  unchanged writes. Open/frozen/taken lifecycle checks reject late writes,
  missing/double/unfrozen promotion, and bootstrap-fallback writes after replay
  starts. Scratch identity/mode appears in tracing; fatal evidence still
  publishes when a scratch consistency panic poisons its lock.
- **Account-view fixes:** zero-lamport scratch writes read absent, ALT lookup
  cannot fall through a scratch deletion, and speculative freeze cannot leave
  a canonical publication delta. A deterministic paused-reader test reproduced
  an old durable value overwriting a newer cache entry after promotion/flush;
  holding the hot read guard through cache refill fixes writes and deletions.
- **Real restart coverage:** the harness retains/reconciles/checkpoints its
  live oracle. The boundary fixture now has the required native program
  accounts and attests bank hashes rather than PoH blockhashes. One-handler
  uninterrupted execution and two-handler execution with three clean restarts
  consume identical signed entries, preserve partial tallies, and compare
  account bytes. A self-closing source funds a newborn wallet that spends
  within the birth slot and next slot, then survives all three restarts.
- **Starvation discriminator:** actual SVM controls distinguish successful
  votes, paid `SlotHashMismatch` failures, and missing-payer failures. Failed
  votes contribute no oracle evidence; zero mismatch alone is insufficient.
  Fixed-label execution/intake counters and pending-component/floor gauges
  expose the funnel. Successful-vote selection now includes pinned Agave's
  simple-vote guard. Oracle v3 fields, thresholds, and vote source are unchanged.
- **Validation:** `make gate` passed locally on macOS: formatting, all-target
  check, Clippy with `-D warnings`, **488 tests**, and release workspace build.
  Initial fixture and stale-cache regression failures were reproduced before
  their fixes. Existing formatting/Clippy defects exposed by the gate were
  corrected without changing their runtime behavior. Cargo still reports the
  dependency future-compatibility warning for `proc-macro-error2 2.0.1`.
- Historical account-loss and fresh/resume starvation attribution remain open;
  no host/store operations or acceptance soak occurred. The
  [local report](docs/reports/2026-09-06-strand-oracle-local-hardening.md)
  records the candidate diff identity, evidence corrections, tests, and limits.

## 2026-09-05 (session 11 — crash inventory recorded; ALT per-tx-failure)

- **STATUS records the urgent pair**: `STRAND` (the scratch-stranding
  family — five live crashes across three variants; the captured
  anatomy, the 1,629-orphans/leg evidence, the fence status, and the
  next-agent investigation plan) and `RESUME-STARVE` (the resume-oracle
  starvation covering the divergences). The full session-11 crash
  inventory (what's fixed vs what's STRAND) is in STATUS for the next
  agent.
- **ALT per-tx-failure containment landed**: the two ALT-resolution
  errors (table absent, index outside the table) are per-TRANSACTION
  failures at sanitize (agave check-stage semantics) instead of block
  fatals — the failing tx drops from the entry's execution set (no fee,
  no signature count, no writes; its signatures exit sig-verify) with
  per-tx evidence retained in the fatal-capture store and the new
  `bm_replay_alt_tx_notprocessed_total` counter. Where the cluster
  actually executed the dropped tx, the bank-hash mismatch on oracle
  reconciliation stays fatal (the P0-1 discipline). Non-ALT sanitize
  errors remain fatal. Tests: the drop/survive shape and the
  non-ALT-still-fatal shape.

## 2026-09-05 (session 10, addendum — epoch-crossing lag attributed)

- **The "exact match lagging" episode on the A1 `85ca7de` leg
  root-attributed and self-healed**: the epoch-1029 boundary crossing
  (444,528,000) slowed replay; the frontier fell >128 slots behind the
  tip; the gossip window gate dropped the entire live vote stream
  (~1,020/s out-of-window); confirmation degraded to the block-harvest
  while the frontier closed at ~1.4 slots/s net and re-entered the
  window in ~7 minutes — votes (+218/s in-window), the supermajority
  root, and the applied root all resumed; zero mismatch, oracle
  reconciling (fresh leg — the starvation cover is resume-specific).
  `bm_bank_slot` appeared frozen mid-episode because the catch-up apply
  batch's 20k-slot flush FIFO was still draining. Expected signature for
  the acceptance soak at every boundary crossing, not a failure.

## 2026-09-05 (session 10 — the blocker-3 anatomy captured + fenced)

- **The captured trail pinned the loss** (A1 leg `90e171e`, fresh
  resume, 38,482 slots): the fourth repro's payer was born at
  `444429792` by another self-closing drain; its FUNDING SOURCE died at
  slot `444428522` — the source's write staged into the scratch on time
  (04:32:02.272) but the promoted scratch missed it (59 keys committed
  at .3398+; this key never). Across the leg **1,629 orphaned writes**
  share the signature in bursts (whole scratch objects stranded). The
  probe confirmed pure absence at the failure (no tombstone, no
  pending, not in base).
- **The cover identified**: the resume-oracle starvation froze
  `oldest_unreconciled` at resume+3 for the ENTIRE leg — nothing
  reconciled, so the divergent slots' hash mismatches stayed hidden.
  The starvation and the view hole are one investigation now.
- **Scratch birth-slot fencing landed (`85ca7de`)**: every scratch
  carries its birth slot; `stage_active` and `promote_scratch` assert
  the caller's slot matches — the silent stranding becomes a loud
  supervised fatal naming both slots. `prepare_slot` replaces a foreign
  empty leftover scratch instead of silently reusing it. Live on A1.

## 2026-09-05 (session 9, late night — probe readout + birth tracing)

- **The third blocker-3 reproduction delivered the probe readout**
  (fresh leg `1b0d797`, fatal at `444383707`): the payer was born at
  `444383642` by a self-closing drain tx (the same shape as both prior
  repros), bm replayed the full funding block (963/963 txs), and the
  probe showed PURE ABSENCE — hot=none, pending=none, no tombstone,
  base=Absent — pinning the loss BEFORE stage_commit (hot removal
  implies the same request carried the write durable). The
  birth-tracing ring (`cdca262`+`b90afb3`) now traces the 256 most
  recent account births through every tier live on A1; the next
  reproduction names the exact losing line.
- **Two OOM root causes fixed**: the write-delta stash leak
  (`1b0d797` — publish_account_updates' subscriber gate skipped the
  take, accumulating ~1-16 MB/slot; the PRIMARY) and root-application
  warmup starvation (`0b33be4` — bootstrap-root seeding + the catch-up
  fast path). The Phase 5 stop path validated live twice more (clean
  SIGINT → drain → checkpoint, exit 0).

## 2026-09-05 (session 9, night — OOM fix + blocker-3 instrumentation)

- **Fixed the catch-up OOM (`0b33be4`)**: a fresh leg's root aggregation
  warms for minutes while catch-up replays ~100 slots/s — the S3 sealing
  gate starved and the whole catch-up accumulated unsealed until the
  kernel killed bm at 62.7 GB RSS (A1, ~3,800 slots in). The tracker now
  seeds its aggregation baseline at the bootstrap root (a finalized
  snapshot root by definition) and root application takes a catch-up
  fast path (confirmed tip leading the frontier by >128 slots → seal to
  frontier; tip-hold keeps the verified-gossip-root path).
- **Confirmed-chain ambiguity relaxed to evidence (`cf1ef89`)**: third
  live false-positive (late lower entry vs a higher tip — a slot-keyed
  duplicate shape the latch and the exact-hash tally disagree on); the
  sync records unprovable lineages as ambiguous evidence and ROOT
  APPLICATION stays the fatal adjudicator (the design's containment
  contract). Vote-batch dedup fix (`d43231e`) for a slot legally
  carrying two vote txs from one validator.
- **Blocker-3 root-cause narrowed + instrumented (`96c27cc`)**: both
  failing payers are freshly-created wallets (on-chain history begins
  444225414 / 444008416, in-range) funded by self-closing drain txs; bm
  replayed the full funding blocks (1174/1174 txs, hashes matched) and
  lost the birth-write post-freeze — absent from every tier at death.
  New probes: OverlayStore::probe (all-tier state with tombstone slots),
  the ALT-audit failure-site auto-probe, artifact static-key probes,
  BM_TRACE_ACCOUNTS tracing. The live validation of the Phase 5 stop
  path also landed (clean SIGINT → drain → checkpoint at 444345915,
  exit 0 in 85 s).

## 2026-09-04 (session 9, evening — S5 + three live-regression fixes)

- **Landed S5 — processed publication + commitment-aware fanout serving
  (`e04f52b` + `81fb09f`, gate green)**: the Tower-votable frozen bank
  publishes as `processed` (both freeze-time selections;
  `view.advance_processed_slot`); fanout RPC + stream resolve
  Processed → the tower tip (committed frontier until its first
  selection) and Finalized → the applied root; account reads route
  through the replay overlay (hot tier → W2 → durable) instead of the
  durable base, fixing the documented flush-lagged mixed-view defect.
  New dashboard panels: commitment separation, the applied-root window,
  tower switch/veto evidence.
- **Two live lineage false-positives found on A1 and fixed**: sparse
  confirmed slots (entries are typically 4-8 slots apart — only
  direct-attestation slots cross >2/3 — so the chain is not contiguous)
  defeated both the contiguity fast path and the per-commit-rerooted
  HSF walk. Fixes: canonical entries descend by construction (the
  canonical chain is linear; no walk, no contiguity), and the shadow
  HSF/tower reroot at APPLIED-ROOT cadence (upstream BankForks/Tower
  lifetime — the tree keeps real depth above the durable root).
  Fail-stop containment held in both cases: fatal before any seal, store
  left dirty, nothing above the applied root.
- **Fixed a fatal-shutdown join deadlock (`81fb09f`)**: the S5 bridge
  reader held `Arc<OverlayStore>`, keeping the flush worker's channel
  open past main's join — every fatal exit hung in teardown (reproduced
  live: A1's 19:32Z fatal never printed its final exit line). The reader
  now holds a sender-free `OverlayReader` handle.
- **A1 incident awaiting the operator**: a rotation race orphaned the
  19:15Z leg's pipeline across a tmux kill-session (bash/bm/tee survived
  SIGHUP), and its pre-fix deadlocked fatal exit (pid 3508635, binary
  since replaced) survives SIGINT holding ports 8001/8002/9100. It
  awaits operator clearing; the next leg starts `--fresh-snapshot`
  (the store is terminal/dirty). Rotation procedure corrected: verify no
  bm process survives a session kill before relaunching.

## 2026-09-04 (session 9, continuation — Phases 4 and 5 landed)

- **Landed S2 — Phase 4 (`cc882fe`, gate green)**: confirmed publication
  re-keyed from commit to FREEZE (`note_frozen` — exact-slot publication
  when ANY bm bank freezes at the slot, canonical or speculative sibling,
  slot-keyed without a hash re-check; the visible confirmed tip is a
  monotone publication watermark that may lead the committed frontier).
  New `confirmed.rs`: the RAM confirmed chain over bm's frozen banks —
  served/attested/canonical evidence per entry, bidirectional lineage
  checks (a late lower freeze must be an ancestor of the tip), bounded at
  8192, cross-epoch entries counted loudly. A lineage break is fatal and
  extraction-poisoned BEFORE any store mutation (design test 9). Metrics:
  `bm_replay_confirmed_{chain_tip,chain_len,pending_root,cross_epoch_
  total,violation_total}`.
- **Landed S3+S4 — Phase 5 (`97f6254`, gate green)**: durability advances
  at verified cluster supermajority root — the overlay buffers multiple
  unsealed per-slot write-sets (the unrooted RAM layer), commits promote
  without sealing, and `apply_cluster_roots` seals/flushes in order,
  publishes `Rooted` + account updates at root cadence, and verifies
  every confirmed entry in the applied range against the canonical hash
  (a mismatch or off-chain root is fatal with durability held; the
  seal-side assert guards design test 15). The shutdown root drain keeps
  the gossip listener alive until the applied root reaches the frontier
  (840 s default, `BM_ROOT_DRAIN_TIMEOUT_SECS`), then authorizes the
  checkpoint; timeouts publish nothing and leave the store dirty.
  Checkpoints carry `applied_root_v1`; resumes refuse stores without it.
  New metric `bm_replay_overlay_unsealed_slots`.
- **Hosts**: A1's S1 leg (`e75af1a`) bootstrap-retried (first window
  tripped the snapshot watchdog at 88 KB/s), reached tip, and hit the 6th
  deterministic blocker-3 ALT fatal at `444290923` (quarantine
  preserved; 206 cluster-confirmed publications on the leg; no sibling
  freezes — died at tip entry). A1 pulled to `97f6254`, gate green,
  fresh-snapshot rotation launched (`bm-20260904T172007Z.log`). P1
  remains down pending faster snapshot peers; A1 carries the rotations
  (deviation recorded).

## 2026-09-04 (session 9 — the parity plan + S1)

Plan report: [Agave processed/confirmed parity plan and the switch-proof
assembly](docs/reports/2026-09-04-phase45-plan-and-switch-assembly.md).
Operator decisions recorded: F1 confirmed as the post-09-05 ingress
(blocker 7 closed); blocker 3 + oracle starvation are fixed after
Phases 4-5 land and before the acceptance soak; the one-shot latch
removal is the plan's final explicit-gate step; epoch boundaries in the
unrooted confirmed chain keep the speculation refusal + loud evidence.
- **Landed S1 — switch-proof assembly + threshold parity (`d529d7f`,
  gate green)**: vendored `UnfrozenGossipVerifiedVoteHashes` verbatim
  (with its upstream test) and re-homed agave's
  `make_check_switch_threshold_decision` + `SwitchForkDecision` over the
  vendored HSF and latest-votes maps (the bank-coupled
  lockout-interval loop approximated by the replayed latest-frozen-vote
  map — deviations recorded in the vendored header and DEPENDENCIES.md).
  The shadow selector carries the vendored latest-votes pair — replayed
  and verified gossip votes both enter it hash-exactly (gossip parks by
  exact `(slot, hash)` until a matching freeze), never subtree weights —
  fed by a new vote-listener → feed channel carrying the full verified
  stream. `ShadowTower::select` now runs agave's
  `select_vote_and_reset_fork` order (switch decision first; duplicate-slot
  slot-keyed collisions refused conservatively; shallow 4/5-depth
  threshold failures are log-only; no ancestry descent; `set_root` clears
  a last vote at/below the fresh root). New metric
  `bm_replay_shadow_switch_proof_total`. Evidence-only — nothing consumes
  the selection; the 52% latch is untouched. Ten shadow tests including
  proof-assembled / insufficient-proof / collision / gossip-parking
  coverage; the upstream lockout expiry semantics verified empirically
  (count-1 lockout spans exactly slots +1..+2, free at +3).

## 2026-09-04 (session 8, morning)

Findings report: [Blocker-3 account-view-hole analysis, deferred]
(docs/reports/2026-09-04-alt-view-hole-findings.md). No code changed.
- **Overnight outcome**: both hosts halted at the SAME slot `444008486`
  (A1 `ce6960c` after 3h03m at tip; P1 `ebf4c41` mid-catch-up) — the
  3rd/4th deterministic blocker-3 reproductions; twin ~230 MB artifacts
  preserved on both hosts; both stores terminal.
- **Blocker-3 root-cause shape established** (then deferred by operator
  decision): the missing-ALT fatal is the tail of an `AccountNotFound`
  cascade on a fee payer that EXISTS on mainnet (RPC-verified) — bm's
  account view loses live on-chain accounts. Pre-scratch 2026-08-31
  evidence exonerates the Phase-2 line; tombstone baselines are normal.
- **Oracle starvation signature corrected**: the fresh A1 leg starved
  too (~3h onset, pending 6,903 identical on both hosts) — not
  resume-only; working hypothesis ties it to the same view hole.
- **Operator direction**: finish speculative replay first (sibling-fed
  shadow HSF, Tower votable filter, topology-aware eviction; latch
  removal stays an explicit gate); all hosts authorized meanwhile.

## 2026-09-04 (session 8, continuation — the selection stack)

Full report: [Speculative-replay selection stack completed]
(docs/reports/2026-09-04-spec-replay-selection-stack.md).
- **Landed the Phase-3 shadow selection stack** (`8845ff4`): sibling-fed
  shadow HSF (frozen ObserverBanks as duplicate-slot versions), the
  ShadowTower votable filter over HSF best (vendored selection leaves,
  hash-exact branch identity, conservative counted switch refusal), and
  topology-aware ObserverForks eviction (protected tips spare their
  ancestries). Two live-regression fixes followed from the first canary
  legs: shadow-tower reroot lockstep (`a0bc17a` — the vendored
  is_locked_out assert fired on a stale tower root) and freeze-time
  selection (`a955412` — post-root selection could never vote).
- **A1 soaks the completed stack** (`a955412`, checkpoint-resume): at
  tip, zero mismatch, and the tower's first live window — 2,142
  selections with zero vetoes, `shadow_processed_slot` holding a ~31-slot
  lead over the latch frontier: the Phase-3 `processed` semantic running
  as evidence. P1 is down pending faster snapshot peers (its store
  cleaned for the next fresh start).
- Remaining before any latch decision: the design's Phases 4-5 over
  observer banks (confirmed chain + root application); publication and
  the one-shot latch removal ride on that contract.

## 2026-09-03 (session 7)

Full night report: [Phase 2 speculative execution landed]
(docs/reports/2026-09-03-phase2-speculative-execution.md).
- **Landed the Phase 2 speculative-execution core** — canonical replay now
  executes every slot over a private CoW `SpeculativeScratch`, promoted to
  the overlay only after oracle reconciliation (`16f1c2f`); the feed's
  Wait state executes sibling observer banks speculatively with exact
  snapshot/restore and a frozen-hash evidence trail (`ce6960c`); actual
  executed costs feed a second tracker with the drop-vs-halt split
  (speculative dies over-budget, canonical evidence-mode) and the 8 GiB
  delta-union + branch-depth retention instrumentation landed
  (`e2743f4`). Gate green at every commit; the deterministic
  boundary replay-restart test passes byte-identically on the scratch
  path.
- **Landed the program-cache reroot at commit** (`870a459`, the session-6
  follow-up): committed deployments answer `extract` via the
  `≤ latest_root_slot` fast path — structural defense beyond the
  seeded-edge fix; orphan-fork deployments prune.
- **Landed scratch net-delta deletes + observer retention metrics**
  (`b121f9e`): the promote path can no longer drop deletes;
  `bm_replay_observer_*` and `bm_replay_speculative_*` catalogs live.
- **A1 rotated onto the full stack** (`e2743f4`, checkpoint-resume after
  its clean 8.5 h `2ae1b4d` stop): at tip, 99k+ matched, zero
  mismatch/drop, zero ERROR lines — the overnight Phase 2 soak. **P1
  canaried the scratch core** (`16f1c2f`, fresh snapshot): 93.5k+ matched
  zero-mismatch through full fresh catch-up; rotates to the stack head
  after tip (rotation-order deviation recorded in the report: the
  speculation path only activates at tip).
- Recorded next: per-era `CostTrackerLimits` feed (P0-3),
  `epoch_boundary_preparation` reroot at the epoch swap, P1 rotation.
- **Addendum — Phase 3 groundwork landed and A1 rotated to the line head
  (`540a7f1`)**: the shadow HSF selector runs the vendored pinned-Agave
  fork choice alongside the latch, fed only successfully replayed votes,
  with per-slot differential metrics (`b8ac28c`; nothing consumes it; the
  Tower votable filter is the recorded next slice before any `processed`
  publication, and latch removal stays an explicit operator gate); both
  cost trackers now apply the archived per-era limits (`540a7f1`).
  Live at tip: shadow tracks the frontier degenerate-agree (expected
  pre-sibling-insertion), zero actual-cost rejections (mainnet fits the
  real budget; the estimate rejections are an overcount artifact).
- **Close-out — three incidents recorded** ([full
  signatures](docs/reports/2026-09-03-phase2-speculative-execution.md)):
  (1) **resume-leg oracle starvation** — every checkpoint-resumed leg on
  tonight's code starves the oracle after a short restored-tally tail
  (fresh legs reconcile ~100%; starved legs' `vote_scan_ms` collapses
  6x) — no resume rotations until fixed; (2) **blocker 3 reproduced at a
  fixed slot** — both hosts' replaying legs halted fatally at slot
  443969459 on the same missing-ALT transaction, quarantine artifacts on
  both hosts, both stores terminal; (3) **A1 tmpfs exhaustion** from
  leaked test stores + a 22 GB stale incident log — cleaned, sweep fix
  landed (`ebf4c41`). Overnight: A1 soaks `ce6960c` fresh at tip; P1
  canaries the line head `ebf4c41` fresh.

## 2026-09-03 (session 6)

Full night report: [Phase 2 slices and the ancestry wedge]
(docs/reports/2026-09-03-phase2-slices-and-ancestry-wedge.md).
- **A1 `1fcef18` Phase-1 soak acceptance window completed** — 3h24m
  continuously at tip (22:04Z→01:28Z clean stop), 140,864 matched, zero
  mismatch/drop, clean checkpoint; the recorded Phase-1 remainder
  (head-sharing + the A1 soak) closed.
- **Landed window multi-take + head-sharing versions (`9f61f8a`)** —
  chained-merkle-root head-identity verification, per-set-root sibling
  routing (multi-set conflicting versions stay one sibling), sibling
  completion signals under a complete primary, head-aware P0-7
  promotion, `take_slot_version`/`completed_versions`.
- **Landed exact `ForkAncestry` (`a8f878c`) + the regression fix
  (`2ae1b4d`)** — replacing `SingleForkGraph`'s pure slot ordering with
  observed completion edges fork-wedged both host runs mid-slot: the
  spool seed and the heal path bypassed the edge wiring, so programs
  deployed inside a resume spool answered `Unknown` and spun
  `assign_program` forever (P1 wedged at 443831063, A1 at 443850449;
  both SIGINT stops timed out; no escalation per policy). The operator
  cleared the processes; fresh `--fresh-snapshot` relaunches on
  `2ae1b4d` re-ran the exact repro shape with ZERO errors and are now
  soaking at tip (A1 soak / P1 canary).
- **Landed observer-bank groundwork (`9e9dc32`)** — `SpeculativeScratch`
  CoW account view over the shared overlay (no W2/durable pollution),
  `ObserverBank` identity + branch-scalar snapshot + typed dead-class
  ledger, and the bounded `ObserverForks` registry LIVE in the feed
  (every completed conflicting version flows in; retention exercised on
  real traffic). Execution integration is the next Phase-2 slice.
- **Landed per-slot block-cost admission (`1c7db41`)** — pinned
  `solana-cost-model` consumed directly (per DEPENDENCIES.md's
  resolution): per-slot `CostTracker`, estimated `calculate_cost` per
  sanitized tx, upstream `try_add` first-offender semantics; evidence
  mode (warn + `bm_replay_cost_admission_rejected_total`) on the
  single-fork runtime, fatal/dead-bank deferred to actual-cost parity.
- **Vendored the Tower processing-selection leaves (`6b8384e`)** —
  `is_recent`/`has_voted`/`is_locked_out`, `check_vote_stake_thresholds`
  (+ helpers), the switch kernel, `is_valid_switching_proof_vote`, GCA/
  descendant helpers; `VOTE_THRESHOLD_SIZE` re-declared without the
  solana-runtime dependency. Bank-coupled Tower + switch-proof assembly
  remain documented cut sites.
- Recorded next: observer-bank execution integration (replay over a
  scratch, per-bank bank-hash machinery, scheduler over `ObserverForks`),
  program-cache `reroot` at commit (structural defense beyond the
  seeded-edge fix), spool-seed ancestry regression test.

## 2026-09-03 (session 5)

- **Landed the Phase 2 state-split groundwork (`1fcef18`)** — the nine
  mutable-per-slot fields on `ReplayDriver` (capitalization, block height,
  reward status, processor slot view, sysvars, bank-hash/LT-hash state,
  vote-timestamp cost, blockhash queue, write-set stash) moved verbatim
  into a grouped `BranchLocalState` with unchanged synchronization
  primitives — a behavior-neutral regrouping that observer banks will hold
  per branch. Gate green.
- **Rotated A1 onto the branch head** — clean-stopped the healthy
  `6b4e5dd` soak (checkpoint verified), gated `1fcef18`, resumed from
  `443806000` at ~6 slots/s with zero mismatch; P1's `baabdd5` canary
  (24k+ slots, `bankhash_mismatched=0`, `buffered_slots_dropped=0`,
  heavy repair/completion exercise of the new intake slices) served as the
  pre-rotation evidence window and continues running.
- **sahil index-generation OOM is deterministic, not cache-dependent** —
  leg-5 OOM'd twice more at the same ~91-92% band (417k/456k, then
  429k/469k) despite `--accounts-index-limit 25GB` and a clear-cache
  restart; the transient index BUILD (not the capped resident index)
  outgrows 64 GB. Switched the script to `--accounts-index-limit minimal`
  (maximum disk-backed index; poller performance irrelevant) and
  relaunched — if that also OOMs, remaining paths need operator-side
  action (passwordless sudo is unavailable for a swapfile, or a larger
  host).

Chronological trail of landed work and validation events, newest first. Deep
evidence lives in the per-event reports under `docs/reports/`; this file is the
at-a-glance index. Going forward each new entry is **date + one line + link**.
The narrative entries below were moved **verbatim** from
`PROGRESS.md` ("Recent" + "Landed") on 2026-07-13 when PROGRESS.md became the
compact live-status page.

Links into `bm-infra` use `main` temporarily until its initial infrastructure
commit can be pinned.

## 2026-09-02 (session 4)

- **Recorded the observer-bank execution decisions and opened the phase 2-6
  work line** — operator accepted design review gates 3-5 (drop-vs-halt
  taxonomy; retention caps 8,192 banks / 512 depth / 8 GiB delta-union /
  15-min drain timeout, tunable on A1 evidence; root-cadence subscriptions),
  authorized phases 2-6 with P1-canary→A1-rotation per landing, one-shot
  52%-latch removal at Phase 3, and full P1/A1/sahil authorization; sahil
  leg-5 restarted fresh by the operator (`./run-agave.sh`,
  `--accounts-index-limit 25GB`, no cgroup caps; repeat-OOM fallback is
  clear-cache + restart). Recorded in `STATUS.md` and the design doc's gate
  list (open gates: 1, 2, 6).
- **Vendored `tower_vote_state` verbatim** (`core/src/consensus/
  tower_vote_state.rs` from pinned `3e51643`) into `bm-parity` with all 7
  upstream tests passing unmodified; `solana-vote-program` moved from dev to
  regular dependency (no lockfile identity change); `DEPENDENCIES.md` updated
  with the cut and the cost_tracker scoping (needs block_cost_limits +
  transaction_cost → usage_cost → cost_model; solana-metrics already pinned).
- **Fixed a gate break from `9f95cc4`** — the stream crate's doc comment
  started a line with `>2/3`, tripping new clippy `doc_lazy_continuation`
  lints; reflowed. Gate green: 410 tests workspace-wide (first run had 3
  transient DNS failures in entrypoint-resolution tests; clean re-run
  passed).
- **Moved repair exclusion off the 52% latch onto duplicate-confirmed
  popularity evidence** (Phase 1 remainder slice) — `ForkChoice` gained
  `duplicate_confirmed_chain_from_root()`/`duplicate_confirmed_child()`
  (live `stake_voted_subtree >= (total_stake * DUPLICATE_THRESHOLD)` per
  upstream `repair/repair_weight.rs:754-830`; `>=` vs the latch's strict
  `>`; out-of-catalog epochs saturate to never-popular so no-stake-evidence
  slots stay repairable), and repair now snapshots that popularity chain
  instead of the latch chain for provably-skipped gap exclusion and probe
  anchoring. Repair exclusion now tracks the live cluster view through
  harvest outages that stall the latch and survives the Phase 3 latch
  removal. bm-shred 71 tests green (3 new: live-vs-latch divergence, exact
  52/100 `>=` boundary, dead-child/gap stepping); full gate green.
- **Resolved `cost_tracker` vendoring as direct consumption** —
  `solana-cost-model` (git-pinned to the same `3e51643` fork) already
  exposes `cost_tracker`/`transaction_cost` behind `agave-unstable-api`,
  now declared explicitly on the workspace entry instead of inherited via
  feature unification (lockfile unchanged); Phase 2 wires per-bank
  `CostTracker::try_add` admission from the crate directly. Recorded in
  `lib/parity/DEPENDENCIES.md`.
- **Relaunched sahil leg-5** after its first attempt died tmux-and-all (log
  lost with the pane; script logs to stdout): relaunched in tmux `observer`
  with `PATH` fixed for the non-interactive shell (`~/.cargo/bin`) and
  output teed to `~/observer/leg5.log`; bootstrap healthy, snapshot fetch
  under way.
- **Landed sibling FEC recovery** (Phase 1 remainder, P0-10): sibling
  versions now carry their own per-erasure-set `FecBatch` state — data and
  coding shreds of a conflicting version buffer into that version's set,
  learn `num_data` from its coding headers/DATA_COMPLETE flag, and trigger
  the same unlocked Reed-Solomon decode as the primary when the set becomes
  recoverable. A holed conflicting version completes from its own coding
  and can rescue a stalled primary through the existing P0-7 promotion;
  recovered shreds are root-validated against the version tag (a foreign-
  root reconstruction is skipped loudly); coding-byte retention accounting
  releases when buffers resolve. 2 new window tests (recovery-completes-
  promotes-serves; sub-recoverable sibling coding is inert and the primary
  recovers only from its own pieces). bm-shred 73 tests, full gate green.

## 2026-09-02 (session 3)

- **Reconciled handoff documentation with live state** — corrected the false
  present-tense `fda733e` byte-identity claim in `STATUS.md` (it held only for
  the original `v0.1` baseline; `main @ 1c1bb4a` and the active line diverged
  by the Agave 4.2.1 migration — the schema-v10 clean-checkpoint-reuse
  contract is the durable invariant), marked Phase 0 executed and the
  SIMD-0392 live epoch-1027 crossing complete, clarified the A1
  checkpoint-resume/spent-store sequence, and recorded the current serving
  semantics (cluster `confirmed`/`finalized` distinct from the transitional
  52% `ConfirmedGate`; `processed` still names the committed frontier),
  including matching RPC/stream crate doc comments (`df8a7c4`/`2d2e1c6`
  behavior) and the observer-bank design doc's phase/gate state. Read-only
  host snapshot recorded: P1 (checkout `a15dc93`, docs-only past `21f4570`;
  running process launched 12:04Z resuming `443663999` — binaries embed no
  git revision, legs are identified by launch log and checkpoint) catching up
  at `443701777`, 75,322 matched, zero mismatch/drop/fatal; A1 `6b4e5dd`
  soak at tip `443716834`, 13,719 matched, zero mismatch/drop/fatal, 10.43M
  decode- vs 1.78M repair-inserted.

## 2026-09-02 (session 2)

- **Diagnosed the twin overnight clean halts as the epoch-1027 SIMD-0392
  activation** (feature `BY4Jh…` = `relax_post_exec_min_balance_check`,
  boundary slot `443664000`): both P1 (`a5f7f59`, 37,619 matched) and A1
  (`db3ae38`, 44,807 matched, ~4h at tip) exited zero with reusable
  checkpoints at `443663999` and no boundary mutation →
  [report](docs/reports/2026-09-02-epoch-1027-simd-0392-clean-halt.md).
- **Accepted the epoch-1027 crossing live on P1** — checkpoint resume at
  `443663999`, SIMD-0392 activated at the boundary, 1,151,634 stake reward
  items over 375 partitions computed and distributed with zero mismatch,
  drop, or fatal through and beyond the distribution window.
- **Fixed an oracle-checkpoint version break (`6b4e5dd`)** — `df8a7c4`
  changed the checkpoint-embedded `SlotConfirm` layout while the version
  stayed 2, making `db3ae38`-era checkpoints undecodable (hit live resuming
  A1; store went dirty → fresh relaunch). v3 now names the current layout;
  the bump discipline is documented on the constant.
- **Landed the SIMD-0392 partitioned-reward delegation adjustment
  (`21f4570`)** — verbatim ports of `delegation_may_need_adjustment`,
  the `redeem_stake_rewards` adjustment branch (saturating/uncapped at
  calculation; adjustment-only items with unadvanced credits), and the
  distribution-time `adjust_delegation_for_rent` cap (current lamports,
  activated rent, immediate deactivation at zero); begin/restore share the
  exact selection including the missing-vote branch; the fail-closed reward
  guard now names `custom_commission_collector` (inflation side unported);
  the integrated boundary fixture swaps its CCC gate for SIMD-0392 with an
  over-delegated validator + orphan adjustment-only stake and proves the
  Active-rewards restart reproduces the adjusted item set (35 suites, gate
  green).

## 2026-09-02

- **Landed the cluster `confirmed` commitment (agave optimistic-confirmation
  parity)** — `SlotConfirm` latches both agave thresholds from one
  distinct-voter tally (52% duplicate + >2/3 supermajority, truncated
  VoteStakeTracker crossing); the new `CommitmentTracker`
  (lib/replay/commitment.rs) tallies exact-`(slot, bank hash)` votes from
  successfully replayed votes and verified gossip votes, publishes
  slot-keyed only once bm holds the committed slot (catch-up crossings
  immediate, tip crossings pending until the commit flushes ascending).
  Gossip vote verification now retains the attested bank hash. RPC/stream
  `confirmed` resolves to the cluster-confirmed tip (52% ConfirmedGate
  remains a separate transitional phase). Live on the P1 canary mid-catch-up:
  `bm_replay_cluster_confirmed_total` climbing, lag 0, RPC serving
  `getSlot(confirmed)` (`df8a7c4`).
- **Validated the cluster commitments at the node tier (40-minute matched
  window, P1 vs public mainnet RPC)** — processed containment 2025/2025,
  confirmed 2023/2025 with immediate reconvergence, time-aligned lead
  median +1 slot (p95 +4) for confirmed; finalized 3-7 slots behind, never
  ahead; plus an algorithm-tier differential tying `SlotConfirm`'s
  two-threshold crossings to the vendored `VoteStakeTracker` →
  [report](docs/reports/2026-09-02-cluster-commitments-landed.md).
- **Landed the cluster `finalized` commitment (supermajority-root
  aggregation)** — agave `get_highest_super_majority_root` semantics:
  vote-account Tower roots (gossip-carried) weighted by delegated stake,
  descending-root cumulative >2/3 crossing, clamped to bm's committed
  frontier. RPC/stream `finalized` resolves to it; gauges
  `bm_replay_cluster_finalized_{tip,lag_slots}` (`2d2e1c6`).
- **Fixed and canary-accepted blocker 4 (zero-subtree-stake stall)** —
  root cause: single-shot completions evicted at the 8,192-slot feed-map
  cap lost fork-choice edges; the fix sizes the map to the window span
  (1<<19) and re-links in-window holes from authoritative window state. The
  P1 canary (`db3ae38`) reproduced the burst conditions live: two transient
  post-tip lag excursions (peak ≈ 2,307 slots) self-healed (14,350 heals,
  `buffered_slots_dropped=0`), tip held 4h44m+ with
  `bankhash_matched=77,647 / mismatched=0`, no wedge-class stall →
  [report](docs/reports/2026-09-02-blocker4-fix-p1-canary-acceptance.md).
- **Rolled the Phase 1 soak to A1 (64-GB class)** — operator set the
  support envelope at the 64-GB machine class (A1 + sahil-class Agave;
  32-GB P1 thrashes on long soaks). The healthy `a8f18b4` A1 soak was
  clean-stopped through `make stop` (exit 0, verified checkpoint), the
  Phase 0 parity-run worktree detached, and the checkout moved to
  `db3ae38` for a fresh-snapshot soak under the 8-GiB read-cache profile.

## 2026-09-01

- **Classified blocker 4's zero-subtree-stake stall at the mechanism
  level** — the wedged P1 fresh-snapshot run was caught live, its vote
  trail captured, and its dead-run window decoded byte-level: P1's window
  held the cluster's exact majority versions (three spilled slots match
  finalized RPC blocks on parent/tx-count/signature), the cluster
  confirmed the wedge slot 53 minutes before P1's backfilled frontier
  arrived (gossip votes structurally unavailable; in-block chain cut by a
  gap at the exact child), and the designed harvest heal failed to lift
  the subtree for 14 h — the remaining repro target. The run's 09:14Z
  death was a session build triggering the OOM killer (lesson recorded);
  F1's A1 feed fix was verified live (`bm_decode_inserted_total`
  0→climbing on the unmodified soak) →
  [report](docs/reports/2026-09-01-blocker4-stall-evidence.md).

- **Landed the Phase 1 block-identity core on the 52%-gate runtime** —
  per-FEC-set merkle-root identity through parse/window/completion
  (`SlotComplete` carries the completed version's set-0 root), bounded
  sibling retention replacing the first-wins drop (4 versions / 8 MiB per
  slot, counted evictions; coding shreds can no longer pollute a primary
  Reed-Solomon set), promotion of a completed sibling over a stalled
  primary (the P0-7 poisoned-boundary strand fix), and the root-aware
  feed policy: a differing set-0 root is sibling evidence
  (`bm_replay_sibling_completions_total`), never a halt;
  one-version-two-parents corruption still halts. Window sibling
  observability (`bm_shred_sibling_*`). Gate green, 378 tests; commits
  `4f877da`→`c97debd`; recorded remainder (repair exclusion off the
  latch, sibling FEC recovery, head-sharing versions) and the soak
  rollout are open (commits `4900277`→`c97debd`) →
  [design](docs/design/agave-observer-bank-parity.md).
- **Closed the Phase 0 remainder: classified the A1 corpus, exposed the
  F1 misdirection, and validated the matched-window harness** —
  direction-/variant-aware `bm-parity-decode` (`--host-ip`) re-decoded
  the four A1 legs: zero data-shred identities with >1 chained merkle
  root (all 12.65M digest conflicts are same-block transport
  re-serialization — 181k many-version identities vs 116 two-version in
  `seg`; the only genuine duplicate-slot evidence is the cluster's own
  447k DuplicateShred proofs over 36 slots), the true inbound vote
  corpus is 2.38M records, and `misdirected_shreds`=20.7M with live
  `bm_decode_inserted_total=0` proves **F1 delivers A1's feed to the
  gossip port and the A1 soak replays entirely off repair**. Observer
  leg-4 (Yellowstone removed per operator) OOM-died at the same ~91% of
  accounts-index generation as leg-2 — kernel `oom_kill 2`, no cgroup
  limit — a fresh-snapshot observer restart does not fit a 64-GB host
  (operator host decision pending). A 33-minute matched window against
  the public mainnet RPC ran the node-tier harness end to end: bm
  replayed every reference-observed slot, 6,327 transitions, zero
  discontinuities, gate lag median 7 slots (3-19). New tools:
  `bm-parity-trace`, `lib/parity::conflict`; classified samples in
  `lib/parity/fixtures/captured/` →
  [report](docs/reports/2026-09-01-phase0-classification-and-node-tier.md).

## 2026-08-31

- **Carved the Phase 0 captures and stood up the node-tier trace tools** —
  `lib/carve` (bm-carve CLI) streams the 2026-08-31 pcaps with bounded
  memory and classifies shred/repair/gossip streams; two parser bugs were
  found against the live captures (SLL2 protocol offset/order, IP/UDP
  network-order fields) and fixed. Results: P1's F1 stream is single-peer
  at ~24 ppm duplicates (no conflicting versions possible), while A1's
  live-soak capture holds ~1,500-peer turbine shreds with ~55% duplicate
  payloads, a 3,000-peer repair corpus, and 2,100-peer gossip traffic
  carrying full vote transactions. `lib/parity::trace` normalizes the sahil
  observer poller ndjson and `bank frozen` logs and diffs transition
  sequences. Observer profile on `sahil`: leader-schedule absence proven
  (vacuous propagation precondition), no tower persisted on clean
  `--no-voting` exit; leg-2 file-logged restart collecting traces →
  [report](docs/reports/2026-08-31-phase0-capture-and-harness.md).
- **Stood up the Phase 0 algorithm-tier differential harness (`lib/parity`)** —
  vendored the pinned-Agave (`3e51643`) consensus modules
  `tree_diff`, `vote_stake_tracker`, and
  `latest_validator_votes_for_frozen_banks` verbatim (their six upstream
  unit tests pass unmodified) plus a documented core-only cut of
  `HeaviestSubtreeForkChoice` (Bank/Tower-coupled items cut with inline
  markers; pure methods re-homed; upstream test module excluded with the
  rationale recorded). Five shared fixtures (descendant-vote confirmation,
  sibling-fork defection latch, lower-slot tiebreak, subtract-on-change,
  duplicate-slot versions) drive both the vendored modules and bm's
  `fork_choice`/`vote_tally` ports with identical inputs, asserting
  per-step subtree-weight equality and pinning bm's documented divergences
  (52% latch, slot-only identity). `VersionedEpochStakes` is a parity-local
  mirror because the upstream constructor is feature-gated behind
  `dev-context-only-utils` (lockfile side effects); all compile-level
  findings recorded for open gate 6 in `lib/parity/DEPENDENCIES.md`. Test
  surface only — nothing wired into the runtime. Full local gate passed
  (check, Clippy `-D warnings`, release tests) →
  [design](docs/design/agave-observer-bank-parity.md).
- **Executed the Phase 0 time-boxed fixture-capture window (passive interface
  captures on P1 and A1)** — operator-approved one-hour budget, executed
  within it. Four raw pcap legs per host under
  `/home/bm/phase0-capture/20260831T1450Z/` on each host (manifests record
  windows, filters, revisions, and the A1 live-bm context incl. metrics
  snapshots `t0/t1/t2`): P1 captured the F1 Jito fanout on `udp/8001` with bm
  stopped; A1 captured `udp/8001 + udp/9001 + udp/8002` (shreds, repair,
  gossip) passively alongside its healthy `a8f18b4` soak (zero bank-hash
  mismatches throughout). Effective coverage ~13:49Z→13:04Z plus
  ~13:12Z→13:34Z true UTC per host (~37 min combined), all files
  header-verified. No repo code changed (tcpdump used instead of capture
  hooks); operational note: Debian tcpdump's privsep chroot breaks `-G`
  rotation to absolute paths — `-Z root` is required. The capture also
  surfaced a fresh instance of the missing-ALT fatal: the P1 `22e48a4`
  run halted at `bank_slot=443139151` (11:23:54Z) — a fresh-snapshot
  reproduction of blocker 3; quarantine artifact, log, and store metadata
  preserved on P1 (`/home/bm/fatal-evidence/20260831-alt-slot443139151/`),
  terminal store cleared by operator decision, and P1 relaunched as a clean
  soak on `22e48a4` (tmux `bm-soak`).
- **Revised the tentative Agave observer-bank parity design to revision 2**
  — applied a three-agent audit (bm-code verification, pinned-Agave
  verification at `3e51643`, adversarial grill) and recorded the operator
  decisions: rooted-only durable delta with a RAM confirmed chain replacing
  the optimistic confirmed commit (resolves the missing-rooted-state and
  unsatisfiable-shutdown holes), block-identity/window work sequenced first
  on the current 52%-gate runtime, and slot-keyed confirmed visibility
  matching pinned Agave (the stricter exact-hash freeze gate was dropped).
  Added specs revision 1 lacked: retention caps with eviction and re-fetch,
  drop-vs-halt taxonomy, gossip-fed root aggregation for the shutdown drain,
  epoch-stake handling under boundary stalls, bank-hash-oracle fate,
  subscription cadence, repair exclusion replacement, and a two-tier Phase 0
  differential oracle with fixture capture time-boxed by the 2026-09-05
  ingress deadline. Documentation only; implementation remains gated →
  [design](docs/design/agave-observer-bank-parity.md).
- **Replaced the active D1-only host model with P1 tests and A1 soaks** — added
  evidence-backed P1/A1 machine summaries and a shared standing procedure,
  moved the common firewall source to `ops/hosts`, retired D1 to historical
  context, removed A1's obsolete snapshot-provider Makefile entry, and recorded
  the bounded P1/A1 bm plus Agave/Yellowstone memory-pressure sample. The sample
  found continuous reclaim on 32-GB-class P1 versus mostly reclaim-free
  64-GB-class A1 while preserving the observer-bank proposal's controlled-
  comparison caveat. Local `make gate` passed 351 tests plus formatting,
  locked checks, Clippy, doc-tests, and the release build →
  [procedure](docs/development/hosts.md),
  [evidence](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).
- **Recorded a tentative Agave processed/confirmed observer-bank design** — the
  proposal removes bm's historical custom 52% replay gate from the target
  architecture, keeps processed forks RAM-only, ports the minimum pinned-Agave
  HSF/Tower and exact-hash >2/3 confirmation state machines, and preserves the
  single-version delta through an optimistic confirmed-commit plus terminal
  root-violation contract. It is documentation only and remains unapproved for
  implementation → [design](docs/design/agave-observer-bank-parity.md).
- **Wired account subscriptions over the Yellowstone stream plugin** —
  `Subscribe` now serves `accounts` filters instead of refusing them with
  "no source in bm yet". The driver stashes each slot's net CHANGED write-set
  at freeze (`mix_slot_delta` returns the consumed delta it previously
  dropped — a move, zero added hot-path cost; byte-unchanged accounts
  excluded by the same rule the accounts-lt-hash fold applies), the feed's
  commit publish converts it once and broadcasts it on a new dedicated
  bounded accounts hub (64-batch backlog, independent eviction so a slow
  account consumer cannot squeeze slot-event delivery), and the plugin
  compiles pubkey/owner/memcmp(bytes/base58/base64)/datasize/lamports
  filters once per subscription and delivers net per-slot updates tagged
  with every matching filter name. Documented deviations: net per-slot state
  (not per-transaction), no `txn_signature` (`nonempty_txn_signature`
  matches nothing), bridge-assigned global monotone `write_version`,
  `is_startup: false`, sysvar/reward writes included;
  `token_account_state`/`cuckoo_accounts_filter` still fail closed. The
  no-plugin default pays nothing (the publish is gated on live subscribers);
  `base64` is pinned `=0.22.1`, already locked via bm-rpc (no new lockfile
  nodes beyond bm-stream's dependency edge). Local gate: fmt/clippy/test
  green for bm-bridge, bm-replay, bm-stream →
  [account_batch](lib/bridge/src/account_batch.rs),
  [account_filters](fanout/stream/src/account_filters.rs),
  [service](fanout/stream/src/service.rs).
- **Served Agave's `base64+zstd` account encoding** — solana-cli 4.x clients
  request `base64+zstd` by default for `getAccountInfo`, so after the
  positional-params fix `solana account` advanced to
  `-32602 unsupported encoding "base64+zstd"`. The method now accepts
  `base64` and `base64+zstd`: the zstd form mirrors the pinned Agave
  `encode_ui_account` (level-0 stream, base64 frame, plain-base64 fallback on
  compression failure) with `space` kept at the uncompressed length; every
  other encoding stays `-32602`. Absent encoding still means base64 — a
  documented deviation from Agave's legacy base58 `Binary` default. `zstd`
  is pinned `=0.13.3`, already locked via the Agave stack (no new lockfile
  nodes). Local gate: fmt/clippy/test green for bm-plugin-rpc →
  [methods](fanout/rpc/src/methods.rs).
- **Accepted Agave's positional wire form for address/hash RPC params** —
  `getAccountInfo`/`getBalance`/`isBlockhashValid` parsed only the named form
  (`[{"pubkey": ...}]`), but solana-cli and Agave clients send
  `["<base58>", {...config}]`, so `solana account` against the plugin answered
  `-32602 missing required param pubkey`. Param extraction now accepts the
  positional string + config form alongside both named forms, the
  `getAccountInfo` encoding guard reads the config in whichever position it
  arrives, and missing/invalid positional values still answer `-32602`. Local
  gate: fmt/clippy/test green for bm-plugin-rpc →
  [methods](fanout/rpc/src/methods.rs).
- **Restored a checkpoint-safe stop path with `make stop`** — ported the
  proven D1 `d1-stop` (`69fca45`) into the local operator Makefile after a
  terminal Ctrl+C on `make run` again tore down the `cargo | tee` pipeline
  without publishing a checkpoint (`31d0018` had dropped the stop wrapper).
  `make run` now records `[bm] exited status=` in the tee'd log; `make stop`
  matches this checkout's exact `/proc/<pid>/exe` binary, sends one direct
  `SIGINT`, waits up to `STOP_TIMEOUT` (900 s default) without escalation,
  and verifies exit zero plus `state.bin`, `meta/resume_checkpoint`, no
  `delta/dirty`, and no `state.bin.tmp` under `LEDGER_DIR/extracted/db` →
  [Makefile](Makefile).
- **Enabled the API plugins by default in `make run` and opened their ports in
  the D1 firewall source** — the operator Makefile now passes
  `--rpc-bind`/`--stream-bind` on `0.0.0.0:8100/:8101` (overridable via
  `RPC_BIND`/`STREAM_BIND`), and the host firewall source accepts TCP 8100/8101
  from any source. CLI bare-flag loopback defaults are unchanged; applying the
  ruleset on D1 remains a separately approved firewall action →
  [Makefile](Makefile), [nftables.conf](ops/hosts/nftables.conf).
- **Grafana dashboard v17 lands the metrics-audit fixes** — a full audit
  verified all 173 emitted metrics are cataloged, described, and type-consistent
  with the dashboard referencing them verbatim; v17 then fixes the always-empty
  blocking-gap expression (panel 1030), windows the prefetch-faults stat to
  `increase()[1h]` so accepted historical faults no longer latch it red (1062),
  aligns the frontier-stall red threshold with `STALL_WEDGE_TIMEOUT=180s`
  (1009), adds the missing repair-series fallback to slot completion rate
  (1031), moves six scale-mixing series to right axes (parent-stall and
  flush-error flags, extract accounts/s, overlay hot-accounts, fork-choice
  gate flag, fidelity oldest-age), and surfaces 15 previously dashboard-absent
  metrics including two new panels (repair target selection mix, unknown-epoch
  harvested votes). Dashboard v16 was never changelogged; no Rust changes →
  [dashboard](ops/grafana/bm-dashboard.json).

## 2026-08-30

- **Corrected audit-flagged doc claims (no behavior change)** — the bridge
  hub's eviction comment no longer claims agave `EvictingSender`
  backlog-drop semantics (agave drops the oldest message and keeps the
  subscriber; the hub evicts the subscriber and preserves buffered events —
  deliberately stricter); `bm-stream`'s build-dependency note no longer
  claims a protoc-less vendored fallback (host `protoc`/`PROTOC` is
  required, with the pinned agave `storage-proto` pattern named as the
  explicit-dependency option); and the account-read recency prose in
  `lib/bridge`, `bin/bm`, and `bm-plugin-rpc` now states the flush lag
  honestly: the overlay's seal→flush backlog, normally about a slot but
  multiple slots under burst, monitored by `bm_overlay_flush_backlog`.
  Local gate: fmt/clippy/test green across the workspace.
- **Surfaced bridge account store errors to RPC clients** — audit follow-up:
  `AccountReader::get` previously collapsed store read failures into `None`,
  so `getAccountInfo`/`getBalance` answered a failing store read as a
  nonexistent account (`null`/`0`). The trait now returns
  `Result<Option<BridgeAccount>, AccountReadError>` (absence stays a valid
  committed state; `AccountReadError::Store` carries the failure text), the
  mmap-store reader in `bin/bm` logs and propagates it, and both account
  methods answer `-32603` with "account store read failed: ..." while
  absence keeps serving `null`/`0`. No-reader fail-closed behavior is
  unchanged. Local gate: fmt/clippy/test green across the workspace →
  [accounts](lib/bridge/src/accounts.rs), [methods](fanout/rpc/src/methods.rs).
- **Aligned bridge blockhash validity with the replay window** — the audit of
  `1ce5a18`/`0b6f002` found two query-surface divergences from replay's check
  stage (replay unaffected): the view ring held 150 hashes where the driver's
  validity window is `MAX_PROCESSING_AGE + 1 = 151` (`age <=
  MAX_PROCESSING_AGE`), so `isBlockhashValid` false-negatived the oldest
  still-valid hash one slot early; and startup seeding pushed only the
  frontier hash, so after a clean reopen every pre-restart hash answered
  invalid for ~150 slots while replay still accepted it.
  `BLOCKHASH_RING_CAPACITY` is now 151, the driver exposes
  `recent_blockhash_window()` (newest-first, up to 151 hashes), and
  `BridgeView::seed_blockhash_window` seeds the full ring at startup,
  deriving per-entry `slot`/`last_valid_block_height` positionally from the
  driver's one-blockhash-per-finalized-slot invariant (`height +
  MAX_PROCESSING_AGE` at registration age 0, matching the live commit path).
  Local gate: fmt/clippy/test green across the workspace →
  [view](lib/bridge/src/view.rs), [driver](lib/replay/src/driver.rs).
- **Wired the bridge into the replayer substrate and spawned the API plugins**
  — `fork_choice::add_vote/insert` now return slots whose 52% latch fired
  (published as `ConfirmedGate` after the gate lock is released, from both the
  feed's harvest paths and the gossip vote listener; the view's confirmed tip
  advances monotonically via `fetch_max`), the feed publishes
  `WindowComplete` on completion dequeue, `Committed`+`Rooted` plus every view
  write (slots, height, capitalization, blockhash ring with agave
  `height + MAX_PROCESSING_AGE` validity) at the commit sequence, `bin/bm`
  seeds the view from the driver at startup, installs a committed-account
  reader over the mmap store (single-writer/many-reader; reads lag the
  frontier by the flush pipeline), and spawns both plugins behind opt-in
  `--rpc-bind`/`--stream-bind` flags (bare flags default to loopback
  `:8100`/`:8101`). `bm-plugin-rpc` grew the bridge-backed method table
  (`getSlot`/`getBlockHeight`/`getLatestBlockhash`/`isBlockhashValid`/
  `getAccountInfo`/`getBalance`); documented deviations: `confirmed` names
  bm's 52% gate, processed == finalized (single irreversible commit), account
  reads are flush-lagged. Cargo.lock additions are workspace-internal edges
  only. Local gate: fmt/check/clippy/test green across the workspace
  (326 tests) → [bridge](lib/bridge/src/lib.rs), [feed](lib/replay/src/feed.rs).
- **Landed the `bm-bridge` surface and connected `bm-stream` to it** —
  `lib/bridge` is now the sync-only event bus (bm-neutral slot phases,
  bounded per-subscriber channels with evict-on-overflow, never blocking the
  replay path) plus a lock-free query view (committed/confirmed/root slots,
  block height, capitalization, bounded recent-blockhash ring);
  `fanout/stream` takes `Arc<Bridge>`: `Subscribe` serves slots-only filters
  via a crossbeam→tokio forwarder (`interslot_updates` selects all phases vs
  confirmed-gate/rooted), `GetSlot`/`GetBlockHeight`/`GetLatestBlockhash`/
  `IsBlockhashValid`/`Ping`/`GetVersion` read the view, and everything
  without a source (deshred, replay-info, non-slot filters, `from_slot`)
  fails closed; no `lib/replay` observer hooks or `bin/bm` wiring yet, so
  production subscriptions stay quiet → [bridge](lib/bridge/src/lib.rs).
- **Scaffolded the two bm-bridge API plugins** — `fanout/rpc` (`bm-plugin-rpc`,
  JSON-RPC 2.0 over axum HTTP: `getHealth`/`getVersion` stubs) and
  `fanout/stream` (`bm-stream`, the Yellowstone `geyser.Geyser` gRPC contract
  — bidirectional `Subscribe`/`SubscribeDeshred` subscription streams plus the
  unary `SubscribeReplayInfo`, `Ping`, `GetLatestBlockhash`, `GetBlockHeight`,
  `GetSlot`, `IsBlockhashValid`, and `GetVersion` methods, with every RPC
  refusing until the bridge lands; the geyser proto plus a vendored
  `solana-storage.proto` copied from the pinned agave rev are compiled by the
  build script). Both run
  tokio on a private per-plugin OS thread with a bounded-grace Drop-shutdown;
  dependency pins resolve to existing Cargo.lock entries (the only lock
  additions are the new workspace members; axum runs without its `json`
  feature to avoid a new `serde_path_to_error` node). Also gave the empty
  `lib/bridge` a minimal manifest so the workspace parses again, and added
  `fanout/*` to workspace members. Local gate: build + smoke tests + clippy
  clean for both plugins,   `cargo check -p bm` green.

## 2026-08-28

- **The operator Makefile is local-only** — every D1 target and variable was
  removed in favor of `make run`, which launches the release build with
  overridable launch knobs (`BM_FLAGS`: fresh-snapshot, jito ingress, binds,
  halved 2026-08-16 resource envelope, CLI-default state dirs) plus
  `  EXTRA_FLAGS` passthrough, alongside the existing local gate →
  [operator Makefile](Makefile).
- **`make run` tees bm output to a per-run log file** — each launch writes
  `~/.blockmachine/logs/bm-<UTC stamp>.log` while keeping console output,
  and propagates bm's exit status through the pipe →
  [operator Makefile](Makefile).

## 2026-08-23

- **Reduced the live branch model to `main` and `v0.1-fanout`** — rebased the
  new fanout line onto the promoted baseline, retired every other local and
  remote branch plus its linked worktree, and preserved all unmerged committed
  history at `archive/pre-v0.1-fanout-legacy` and
  `archive/wip-frontier-terminal`; the existing `archive/wip-mod` and
  `archive/wip-wire` references remain available → [status](STATUS.md#branches).
- **Preserved the terminal frontier experiment notes before retirement** — the
  three outstanding documentation edits were committed at `87e9123` and tagged
  `archive/wip-frontier-terminal`; they remain historical evidence and are not
  integrated into `main` → [status](STATUS.md#branches).
- **Agave 4.2.1 selected for `main` under an explicit early-promotion override**
  — the fresh D1 leg ran exact replay for about 19 hours 46 minutes, direct
  `SIGINT` published a reusable checkpoint, candidate `69fca45` reopened it and
  added 238 exact matches, and the corrected operator path published a second
  clean checkpoint; the 48-hour target, two accepted startup-handoff prefetch
  faults, and remaining correctness blockers are recorded as waived/open rather
  than passed → [terminal report](docs/reports/2026-08-23-d1-agave-421-clean-resume-override.md).
- **D1 stop now signals bm instead of the tmux logging pipeline** — `make
  d1-stop` selects the exact run binary, sends direct `SIGINT`, waits without
  escalation, validates exit zero, and verifies the clean checkpoint; the
  resumed D1 leg passed the corrected path → [operator Makefile](Makefile).

## 2026-08-22

- **Heavy Solana dependency logs are quiet by default** — tracing now keeps
  `solana_metrics` datapoints and cluster-info chatter at WARN while preserving
  explicit `RUST_LOG` overrides and bm's Prometheus metrics →
  [runtime](bin/bm/src/main.rs).
- **D1 snapshot defaults now fall back when A1 is unavailable** — A1 remains the
  preferred pinned peer, but the operator launch flags no longer force
  `--snapshot-peer-only`, allowing normal gossip discovery after an A1 failure
  → [operator Makefile](Makefile).
- **D1 tmux targets now use the session name tmux creates** — dots in a run name
  are normalized to underscores, preventing attach/stop targets from parsing a
  version suffix as a pane selector → [operator Makefile](Makefile).
- **D1 commands now reuse one SSH connection** — the operator Makefile shares a
  ten-minute OpenSSH control socket across rsync and remote command legs, removing
  repeated high-latency handshakes → [operator Makefile](Makefile).
- **D1 sync now bootstraps a missing run directory** — `d1-sync` creates the
  remote `src` path before rsync, so a clean host no longer fails before transfer
  → [operator Makefile](Makefile).
- **Local release gate passed after documentation consolidation** — `make gate`
  completed formatting, all-target checks, Clippy with denied warnings, workspace
  tests, and the release build → [gate](Makefile).
- **Consolidated D1 resource documentation** — folded A1 and F1 into the
  [`bm-eu-d1` summary](docs/machines/bm-eu-d1.md) as default-if-available external
  `bm-infra` resources, not development hosts.
- **Separated project tracking, agent policy, and change history** — renamed the
  live project tracker from `PROGRESS.md` to [`STATUS.md`](STATUS.md), organized
  it around targets, urgent blockers, known problems, and milestone gates, and
  moved remote-machine usage and approval rules into [`CLAUDE.md`](CLAUDE.md).

## 2026-08-21

- **D1 current-mainnet diagnostic exact-matched 2,884 slots before an erroneous
  RSS stop** — gossip bootstrap, bank-hash self-check, replay, ALT lifecycle,
  repair, and F1 ingress were live with zero mismatches; the run was stopped at
  24.39 GiB under a mistaken 24 GiB ceiling, which the operator corrected: there
  is no RSS ceiling →
  [terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md).
- **Classified the supported D1 stop path as a checkpoint blocker** —
  `make d1-stop` interrupted the tmux `bm | tee` pipeline instead of signaling bm
  alone, so shutdown evidence and `state.bin` were not published and the dirty
  marker remained. The terminal store must not be reopened; the wrapper fix and
  clean-stop proof are tracked in [`STATUS.md`](STATUS.md#blockers-urgent).

## 2026-08-19

- **D1 A1-peer bootstrap completed, then replay fail-closed on active slot-time
  reduction** — the pinned A1 path streamed and indexed the current full plus
  incremental snapshot, but `reduce_slot_time_to_350ms` was active at epoch
  1019 / slot `440208000`; bm correctly refused replay because historical
  slot-parameter parity is not implemented →
  [terminal report](docs/reports/2026-08-19-d1-slot-time-guard-halt.md)
- **D1 A1-peer diagnostic stopped on disk projection** — pinned A1 discovery
  and live F1 ingress validated on the Agave 4.2.1 base (`snapshot-peer @
  201923a`, binary `98dd013b…`); the run hit the recorded disk stop condition
  during the streaming extract: a fresh mainnet extract needs ~550–600 GiB and
  cannot coexist with the retained 526-GiB dirty 2026-08-16 store on the
  1007-GiB disk; future D1 fresh bootstraps are blocked pending an operator
  disk decision →
  [terminal report](docs/reports/2026-08-19-d1-a1-peer-diagnostic-stopped.md)

## 2026-08-16

- **Promoted host-observed failures into the ordered fix queue** — recurrent ALT
  failure, zero-stake confirmation stall, 32-GiB stall OOM, and the invalid
  completed-slot entry stream now block another unattended run ahead of
  audit-only risks; observed verification, supervision, epoch, and durability
  work follows, and the authoritative P0 dispositions now live under the
  restored register anchor →
  [priority + status](STATUS.md#blockers-urgent).
- **Passed A1's network-only snapshot transfer acceptance from both clean
  consumers** — serialized bounded reads of the same immutable 109.8-GB full
  projected 703 seconds from P1 and 571 seconds from D1 against bm's 1,800-second
  ceiling; the current incremental completed from both hosts, while bm's own
  qualifier, extraction/index/open, sustained production, and restart reuse
  remain open → [evidence](https://github.com/BlockMachineHQ/bm-infra/blob/main/docs/reports/2026-08-16-a1-p1-d1-transfer-acceptance.md),
  [status](STATUS.md).
- **Completed A1 metrics synchronization and initial local provider-health
  proof** — corrective closure `mn8sqy8...` recursively resolves Agave's nested
  bootstrap archive, all 11 extended series reached Grafana, local and advertised
  slots agree, retention and incremental-base invariants pass, and activation
  preserved Agave's PID and zero restart count →
  [dashboard](https://keenrocket2582.grafana.net/d/bm-a1-snapshot-provider),
  [status](STATUS.md).
- **Added dedicated A1 snapshot-provider observability** — the textfile
  collector now separates RPC availability from catch-up health and exports
  advertised/local snapshots, slots behind, retention, base alignment,
  non-final work, and filesystem runway; the matching repository dashboard has
  24 fail-closed acceptance and host-pressure panels →
  [artifact](https://github.com/BlockMachineHQ/bm-infra/blob/main/ops/grafana/a1-snapshot-provider-dashboard.json),
  [status](STATUS.md).
- **D1 terminated on a recurrent missing/inactive-ALT fatal** — exact
  `d47a663` exited status 1 after slot `439693171`, retained its dirty marker,
  and correctly refused checkpoint publication; `23354 computed = 21746 matched
  + 1 explicitly aged out + 1607 pending`, zero reconciled mismatches. The same
  fatal family appeared on historical main, but the isolated post-snapshot cases
  were never closed and current logging conflates physical absence with
  inactivity → [terminal report](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md),
  [status](STATUS.md).
- **Measured the temporary D1 replay path** — through slot `439676972`, exact
  accounting `7166 computed = 7165 matched + 1 pending` with zero reconciled
  mismatches/age-outs; aligned Grafana samples reject repair locking and tie rate
  swings to execute wall, workload, and conflict-DAG width, while recording the
  remaining Agave differences and missing compute/account/scheduler telemetry →
  [report](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md),
  [status](STATUS.md).
- **Started a disposable unattended v0.1 D1 bootstrap probe** — exact
  `d47a663` artifact `73062144...1706a79`, 8-GiB read cache,
  4-GiB/4096-slot shred ring, no timeout/watchdog/restart; the selected gossip
  peer sustained about 160 MB/s through the first 18% while F1 Jito ingress and
  metrics remained live → [status](STATUS.md).
- **Created the non-destructive `v0.1` integration line** — reconstructed the
  complete epoch implementation, schema-v9 tombstone/modification-slot fixes,
  early signal handling, and schema-v10 clean-shutdown-only persistence without
  importing the intervening experimental history; the runtime product tree
  matches historical `fda733e`, and targeted schema-v10 suites pass.
- **Declared the final P1/F1/D1/A1 platform** — pinned P1 bm, sole F1 Jito/Alloy,
  manual D1 policy, and stock Agave 4.2.1 A1 snapshot provider evaluate under the
  committed flake; A1 provider readiness and the unattended 48-hour P1 soak
  remain acceptance gates → [status](STATUS.md),
  [infrastructure history](https://github.com/BlockMachineHQ/bm-infra/blob/main/docs/reports/README.md).

## 2026-07-22

- **`wip-epoch` Phase 8 LANDED — full deterministic transition fixture + current-truth docs** — the production N→N+1→restart→N+2 fixture now seeds eight pending gates and covers generic/builtin/rent/inflation/core-BPF/SIMD-0232/VAT/stake-minimum transitions, live V4+BLS VAT admission, a 0.5-SOL delegation excluded from both fresh and reconstructed ACTIVE reward plans, invalid custom-collector fee burn, and a double-registered future hard fork across post-fork restart; this exposed and fixed the final stale restore refusal by sharing `minimum_reward_delegation` between fresh + restart reward calculation; migration/epoch docs and P0-6 status now reflect the full candidate; 262 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33 (9d/9e remain)

- **`wip-epoch` Phase 7 LANDED — one Alpenglow feature refusal + structural preflight** — removed the obsolete `unported_boundary_transition` classifier, transition-class vector, duplicate active-Alpenglow check, and per-gate prepare assertion; because the boundary `FeatureSet` already includes pending activations, one post-activation Alpenglow check now covers pending + active forms while every Tower-era feature proceeds; structural unavailability still clean-halts, publication/integrity still fails fatal, and the feature-gated-precompile rebase guard remains; clean-halt log names structural state/Alpenglow explicitly; 262 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 6 LANDED — hard-fork persistence, LastRestartSlot, and hash mixing** — the manifest now preserves exact `(slot, registration_count)` HardForks instead of refusing future entries; pristine and resume seeds reconstruct the static set, every bank ports agave's write-on-change LastRestartSlot update, and `bank_hash` appends the fork-count SHA-256 stage exactly when `(parent_slot, slot]` crosses registrations; a double-registered future slot-70 fixture proves the sysvar transition and post-fork restart identity, with focused registration-count/hash tests; 265 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 5 LANDED — SIMD-0357 VAT filtering + conditional burn** — agave's `clone_and_filter_for_vat` is ported verbatim (V4 BLS key, nonzero stake, post-activation-rent balance, top 2000, all cutoff ties dropped); one pre-burn selected snapshot feeds rewards, generated epoch artifacts, leader schedules, epoch total stake, and fork-choice weights while the live cache remains full; `maybe_burn_vat_from_staked_accounts` transfers 1.6 SOL/account to the incinerator only under the original `alpenglow && vat` condition and only when a new leader-schedule epoch is inserted; VAT boundary/startup refusals removed; focused admission/tie tests + the seven-gate live-V4/BLS integrated boundary/restart fixture pass; 263 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 4 LANDED — reward filter + SIMD-0232 fee path** — `filter_stake_delegations` parity (calculation.rs:393-411/stake_utils.rs:20-27) gates both the reward points denominator and the reward pass, replacing the fatal `stake_minimum_delegation_for_rewards` assert; the SIMD-0232 `custom_commission_collector` path is ported verbatim (`fees::deposit_to_collector` + `check_collector_account`, fee_distribution.rs:116-257): the driver resolves the slot leader's `block_revenue_collector` from the leader-schedule epoch-stakes vote accounts (lazy per-epoch map, pre-v4 leader-identity fallback), all leaders maps now carry `SlotLeader` (identity + vote address), and the CCC boundary gate + construction assert are removed; the boundary fixture seeds a pending CCC gate and crosses both the manifest and generated epochs through the 0232 deposit path; 261 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 3 LANDED — core-BPF migration machinery** — verbatim port of agave `bank/builtins/core_bpf_migration` (target/source/synthesis checks in `lib/replay/src/core_bpf_migration.rs`; the driver's `migrate_builtin_to_core_bpf` / `upgrade_core_bpf_program` / `upgrade_loader_v2_program_with_loader_v3_program` incl. `directly_invoke_loader_v3_deploy` — the REAL `deploy_program` ELF validation merged into the global program cache), applied generically over BUILTINS/STATELESS migration configs (slashing enshrinement with verified-build-hash) plus p-token and stake-v5; agave's warn/error-and-continue failure semantics reproduced as the documented log-and-continue exception with `bm_replay_core_bpf_migration_failed_total`; migration classes removed from the refusal set; the boundary fixture drives a pending stake-v5 upgrade through the real deploy (agave's `noop_aligned.so`), asserting the ProgramData slot+ELF rewrite and buffer deletion byte-identical across restarts; 260 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 2 LANDED — rent gates, builtin enables, inflation handlers** — the non-migration side-effect classes of `compute_and_apply_new_feature_activations` are ported and removed from the refusal set: SIMD-0194 + 5× SIMD-0437 rent gates (`rent_after_activations` verbatim rent_collector.rs:50-58/bank.rs:5612-5650 + the boundary `update_rent` sysvar write), the generic BUILTINS `enable_feature_id` loop (`add_builtin_account` bank.rs:5996-6036 with squatter burn + capitalization delta; processor half = the boundary `register_builtins` rebuild), and pico/full inflation handlers (bank.rs:5652-5661; running inflation moved into the epoch context and persisted per checkpoint as `replay_inflation_v1`, legacy manifest fallback exact by construction); the integrated boundary test seeds one pending gate per ported class (generic / zk-token / rent-696 / pico) and proves all transitions + the section restore byte-identical across two restarts; 256 locked tests, clippy `-D warnings`, both release builds → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 1 LANDED — generic feature-activation write + per-class boundary preflight** — `prepare_slot` now applies agave's `activated_at = Some(boundary_slot)` gate-account write (bank.rs:5592-5603) as the first boundary action (process_new_epoch ordering, bank.rs:1749-1751), staged into the boundary slot's lattice fold; `advance_epoch`'s blanket pending-feature refusal is replaced by `features::unported_boundary_transition` (generic-write-only activations cross — incl. the 2026-07-20 halt's `discard_unexpected_data_complete_shreds`; rent/inflation/builtin/core-BPF/reward-filter/SIMD-0232/VAT classes + Alpenglow still clean-halt); builtin/precompile guard tests pin the classification, and `boundary_test.rs` seeds a real pending gate (crossed + stamped + restart-deterministic); 252 locked tests, clippy `-D warnings`, both release builds; 9a/9b attended-host runbook added → [plan + status](docs/design/epoch-boundary-replay.md), Backlog #32

- **Planned the `wip-epoch` full feature-gate-support line and created its worktree** — full phased plan (agave 4.1.2 `file:line`-cited) to remove every epoch-boundary feature exit gate: full E3 (generic `activated_at` write for all pending features, rent gates, builtin enables, inflation handlers, core-BPF/p-token/stake-v5 migration machinery), SIMD-0232 custom commission, VAT filter+burn, `filter_stake_delegations`, hard-fork/LastRestartSlot; Alpenglow stays the sole documented fail-closed exception and structural integrity gates remain; time-critical first deliverable = generic write + the preserved-`434159999`-store 1004→1005 live crossing (back up the store first — mismatch poisons); branch `wip-epoch` from `wip` at this plan change-set (docs base `141ae43`, code `72d5fec`), worktree `/Users/aniket/Projects/BlockMachine/wip-epoch` → [plan](docs/design/epoch-boundary-replay.md), Backlog #32–33

## 2026-07-20

- **The `wip @ 509a5b1` promotion soak ended in a clean fail-closed halt at the 1004→1005 boundary — NOT a crossing** — 28h37m timer-free run: catch-up + tip hold with `239,523` reconciled slots `mismatched=0` over `433919942..=434159999`, then the P0-6 preflight refused the pending `discard_unexpected_data_complete_shreds` activation at `434160000` and clean-halted (`BM_RC=0`, resumable checkpoint at `434159999`); surfaced that the generic `activated_at` boundary account write (agave bank.rs:5592-5603) is unported → [report](docs/reports/2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md), backlog #32

## 2026-07-19

- **Launched the fresh `wip @ 509a5b1` cold epoch-crossing soak on `ssh snapshot`** — cleaned the host (wiped the 522G `m55-acc56a4` store, old bins, stale logs, and all legacy script harnesses; kept jito proxy + repo), rebuilt bm fresh (binary sha256 `5245d600…0fb387`), and started a timer-free wiped Jito-ingress cold run in tmux `wip-soak` (no watchdog/self-kill/auto-restart) to ride catch-up into the next crossing; promotion candidate for `wip → main` after a clean boundary → [status](STATUS.md)
- **Retired the `wip-core` branch (local + `origin`)** — it was a full ancestor of `wip-spec-replay` (which carries its 4.1.1 docs head), so deletion lost no work; its open stabilization gates (fresh cold start, catch-up, tip hold, repair-only recovery, clean resume, fault-injection matrix, CI) now live in the current status tracker → [status](STATUS.md)
- **Archived the unmerged core-hardening reference** —
  `archive/core-hardening @ e6cfb84` preserves the complete three-commit H0/H1a/H1b
  line, including H1a's six regression-tested malformed-state fixes and the
  explicitly unvalidated H1b follow-on; the former local and origin
  `wip-safe-core-hardening` refs are retired with no history rewrite or integration
  claim → [status](STATUS.md)
- **Consolidated the Yellowstone/processed-replayer prototype stack into archived
  attempt 1** — `archive/spec-replayer-attempt-1 @ f30f71d` preserves the
  confirmed-stream milestone `c2934cd` and all 19 descendant processed-replay and
  StakesCache experiment commits; the two former local and origin `wip` refs are
  retired with no rebase, squash, integration, or validation claim →
  [audit §6](docs/reports/2026-07-13-full-implementation-audit.md#6-branch-matrix-and-salvage)
- **Consolidated local bm and Agave worktrees onto their current baselines** —
  preserved `wip-safe-core-hardening @ e6cfb84` locally and on `origin`, retired
  its worktree plus the integrated dependency-upgrade worktree, removed all three
  clean version-specific Agave worktrees, and made the sole Agave checkout
  `bm-4.1.2-shred-exports @ 31086c97` tracking `bm-fork` →
  historical migration notes at `docs/design/agave-4.1-migration.md`
- **Promoted the locally verified Agave 4.1.2 dependency baseline into `wip` by
  fast-forward** — code milestone `72d5fec` advances the full Agave stack and
  compatible direct dependencies without bm source changes; all recorded local
  gates pass, while host soak and live bank-hash evidence remain open →
  historical migration notes at `docs/design/agave-4.1-migration.md`

## 2026-07-18

- **Opened and locally verified the isolated `wip-deps-upgrade` Agave 4.1.2
  experiment** — published `BlockMachineHQ/agave` branch
  `bm-4.1.2-shred-exports` at `31086c97` (upstream `v4.1.2` plus the unchanged
  25-line recovery export), advanced compatible direct dependencies, and passed
  249 locked tests, all-target check, clippy `-D warnings`, duplicate-tree audit,
  and both allocator release builds with no bm source changes; no host soak or
  live fidelity claim; historical migration notes were recorded at
  `docs/design/agave-4.1-migration.md`

## 2026-07-17

- **Removed the unrequested hard-coded 24 h process watchdog and launched a
  timer-free fresh host run** — the active artifact is runtime-code-identical to
  this shutdown-only change on `wip` base `135c0e4`; all 24 `bm` tests pass, the
  release binary contains no runtime-watchdog shutdown path, and the first tip
  sample has zero reconciled mismatches, drops, or prefetch faults →
  [status](STATUS.md)

## 2026-07-15

- **Guarded epoch candidate promoted into `wip` by fast-forward under an
  explicit early-integration override** — code milestone `3bc4625` carries
  deterministic N→N+1→restart→N+2 coverage and all review/parity fixes, but no
  boundary hash has matched live, the running host artifact predates item 28,
  and P0-6 remains open. The promotion corrects branch/test/soak documentation,
  records five-epoch startup retention as non-blocking Backlog #31, retires the
  merged epoch feature branch, and leaves `main`, `wip-core`, and the separate
  dirty `wip-safe-core-hardening` worktree untouched →
  [promotion record](docs/reports/2026-07-15-epoch-wip-integration-promotion.md)
- **Item 28 landed on `wip-core-epoch` (`3bc4625`)** — integrated
  deterministic N→N+1→restart→N+2 boundary test: synthetic 32-slot epochs
  over a fabricated real base + v2 stake-capture sidecar, both legs driven
  through the production `init_replay` / `attach_epoch_source` / feed
  `replay_slot` seams; byte-identical bank hashes straight-through vs
  restarted (rewards-Active + mid-epoch restarts), generated epoch-3/4
  artifacts published, epoch 3 restored across both restart legs, and epoch 4
  left durable for a future restart. Closes the deterministic gap gating the
  attended phase-D boundary window (`bin/bm/src/boundary_test.rs`)
- **WSS confirmed-lag smoke on the running pre-boundary soak** — exact
  per-slot join of bm's `slot replayed` log timestamps against a mainnet
  node's `optimisticConfirmation` stream: median **+0.203 s** (p90 +0.324 s)
  behind mainnet confirmed with 100 % slot coverage; the executor is 74 %
  idle (~4× headroom), so the tail is the 52 % confirmation gate plus one
  slot's execution, by design →
  [report](docs/reports/2026-07-15-wss-confirmed-lag-smoke.md)
- **Full 1:1 agave-4.1.1 replay parity audit + nine fixes landed on
  `wip-core-epoch` (`36cfeed`)** — 24-row published compatibility matrix from
  a 30-item working inventory: all
  mainnet-reachable paths MATCH or GUARDED; fixed the unknown-epoch harvested
  vote feed-thread panic (agave zero-stake parity + counter), feed-thread
  supervision (`bm_fatal{reason="feed_dead"}`, closing the false-clean rc=0
  watchdog exit), the zero-points reward-set divergence, the E2b warp-edge
  tier keying, four missing agave asserts, a silent corrupt-snapshot
  fall-through, construction-time active-feature refusal, and future-hard-fork
  + non-5000-fee manifest refusals →
  [compat report](docs/reports/2026-07-15-replay-agave-parity-compat.md)
- **Phase 9 review follow-ups (M1–M5 + capability marker) landed on
  `wip-core-epoch`** — layered on `d03b5f3`: invalid manifest vote accounts
  warn+drop at the manifest-parse boundary (agave
  `deserialize_accounts_hash_map` parity; positive-stake frozen drops refuse
  loud), every stake-cache member removal records an exception candidate
  (remove-then-owner-transition restart divergence closed, regression-tested),
  a forward checkpoint on a sidecar store missing `replay_stakes_v1` is
  refused, live generated epoch state and checkpoint refs are pruned to agave's
  `MAX_LEADER_SCHEDULE_STAKES = 5` window (startup/restored raw-map normalization
  is the later Backlog #31 follow-up),
  the SVM stake context is keyed by agave's unconditional `epoch + 1`
  (bank.rs:5277-5284), and `stake-capture.capable` makes a lost sidecar a hard
  error instead of a silent intra-epoch downgrade. 246 workspace tests,
  `-D warnings` clippy, and the release build pass; the integrated
  N→N+1→restart→N+2 boundary test remains open
  ([status](STATUS.md)).

- **Epoch-candidate review fixes landed on `wip-core-epoch`** — a review of
  `8aa7459` against Agave 4.1.1 fixed eight labeled findings in six grouped
  implementation changes before any live boundary
  attempt: in-place stake-state writes in partitioned reward distribution
  (200-byte account length preserved — was a guaranteed lattice-hash
  divergence), zero-stake vote accounts no longer panic driver construction,
  v1 oracle checkpoints warm-resume via the legacy full-map fingerprint, hard
  boundary publication failures are fatal (`epoch_advance`/
  `epoch_advance_panic`) instead of clean rc=0 halts, the stake-capture
  sidecar is v2 (count + blake3 checksum, durable rename), and epoch-artifact
  publication is crash-durable with unique cleaned temporaries. 241 locked
  workspace tests, `-D warnings` clippy, and the release build pass; remaining
  open findings are tracked as Backlog Phase 9 (items 23–28) in
  [STATUS.md](STATUS.md).

- **`wip` fast-forwarded into `main` under an explicit operator override** —
  `main` moved from `18b732d` (4.0.0-beta.7) to the then-current `wip` head
  (code `d0717ec`, 4.1.1). At that override, gates #3 and #4 had partial
  evidence, #6 and #7 passed, and #9's reporting format was exercised; #1, #2,
  #5, #8, and #10 remained open. Recorded as an override, not a gate pass;
  `main` is not a fully-gated
  baseline until those close ([status](STATUS.md)).

- **Cold fresh-download + 8 h-cap tip-hold soak passed on `wip-core` (artifact
  `e4ffaf36…`)** — wiped-disk zero-RPC cold start streamed a ~117 GB mainnet
  snapshot, built the base index (`bank_slot=432886663`, epoch 1002), caught up
  from a 397-slot backlog, and held the tip for ~7 h at lag 1 / ~2.47 slots/s.
  Whole-run `mismatched=0`, `prefetch_faults=0`, `drops=0`, zero fatal;
  `timeout --signal=INT 8h` clean-stopped at `432949369` (`rc=124`, no dirty
  marker); exact accounting `62,697 = 62,680 + 16 + 1`. Upgrades the same binary's
  prior warm-resume-only evidence; advances the `main` matrix on cold start
  (trusted not verified, P0-5), multi-hour hold, and reporting only. `wip`
  fast-forwarded to match
  ([report](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md)).

- **Guarded multi-epoch implementation candidate `8aa7459` assembled on
  `wip-core-epoch`** — deterministic tests cover shared epoch stake consumers,
  extraction-time stake restoration, sparse crossed-epoch cache checkpoints,
  active reward reconstruction, `StakeHistory`, and durable N+2 artifacts.
  Unsupported transitions fail closed; no boundary hash had matched live, so
  P0-6 remained open ([status](STATUS.md)).

## 2026-07-14

- **Local-only `wip-safe-core-hardening` H1a landed at `2b0a492` and remains
  separate** — six regression-tested fail-loud fixes cover malformed base
  locators, executable bytes, short append-vec tails, append-vec filenames,
  extract cleanup errors, and unreadable archive directories. The branch and
  its later uncommitted follow-on work are not included in `wip`
  ([status](STATUS.md)).

- **Safe-core cleanup promoted through `wip-core` into `wip` by fast-forward** —
  source `b862741` carries implementation/host artifact `d0717ec`: retired
  prep/BSP/tx-DAG paths and selectors plus `bm-wire` are removed; harvest/DAG
  workers keep inline fallbacks, completion disconnects and required-state
  invariants fail loud, and jemalloc remains selected. All 192 workspace tests,
  locked check, `-D warnings` clippy, and both allocator-feature release builds
  pass. The host artifact replayed 2,520 mismatch-free slots,
  clean-checkpointed, strictly reopened that checkpoint, and clean-exited again
  with zero drops/faults; `main` remains unchanged
  ([report](docs/reports/2026-07-14-safe-core-cleanup-soak.md)).

- **Obsolete no-RPC and replay-seal source branches retired after promotion** —
  the selected work already lives on `wip`; the superseded branches and their
  dedicated worktrees were removed without archive tags, while both Yellowstone
  reference branches remain ([status](STATUS.md)).

- **Replay-seal candidate promoted through `wip-core` into `wip` by fast-forward**
  — promotion base `5b526e4` carries tested implementation `36bcc0d`: T0/T1, bounded
  harvest+DAG workers, T4 config parity, prune-safe vote re-harvest,
  completed-slot immutability, and default jemalloc. Prep deletion and allocator
  A/B remain follow-ups; `main` is unchanged
  ([status](STATUS.md)).

- **Final jemalloc prep-16 host check supports removing cross-slot prep** — the
  exact-artifact depth-16 window ran 4.637 slots/s at a 71.2% hit rate, but
  carried 18% less summed SVM work than prep-0 and processed 1% less summed SVM
  work per wall second while spending 195 ms/slot in the prep worker. Both paths
  were memory-safe and divergence-free; prep-16 clean-checkpointed with `rc=0`
  ([report](docs/reports/2026-07-14-jemalloc-prep16-final.md)).

- **Grafana dashboard v15 replaces the unreadable dense hero stats with large
  graphs** — nine two-column time-series panels now carry at most six related
  signals, table legends expose last + mean values, and right axes separate mixed
  units across catch-up, replay, spill, repair, pressure, Fidelity, and durability
  ([dashboard](ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v14 expands the hero into a catch-up/replay operator
  console** — grouped panels now expose workload-normalized replay costs,
  bottleneck ratios, spill/window state, repair effectiveness, back-pressure,
  dedicated exact-hash Fidelity, and durability; the stage timeline also includes
  heartbeat-derived runtime lanes such as repair
  ([dashboard](ops/grafana/bm-dashboard.json)).

- **Agave-parity jemalloc made the default bm process allocator** —
  `tikv-jemallocator 0.6.0` interposes linked native allocations, startup logs
  the effective allocator, and `--no-default-features` retains a reproducible
  system-allocator control. Both configurations pass `bm` check, 14/14 tests,
  release build, and startup/link smoke. Exact commit `36bcc0d` launched a
  Nuremberg/Jito catch-up soak with exact hash accounting and zero
  mismatches/fatal/drops/faults; this is launch evidence, not an allocator-benefit
  claim ([status](STATUS.md)).

- **Replay-seal worker split selected harvest+DAG on and prep off** — exact
  `656b90a` with an 8-GiB host override sustained 4.230 slots/s on the combined
  worker path versus inline 3.868/3.760; changing block shape limits attribution,
  but alternative entries/s and transactions/s rates remained +6.2%/+8.1%. All
  three runs had exact vote/hash accounting, zero mismatches/fatal/drops/faults,
  and clean exits. Prep depth now defaults to zero; the portable cache default
  stays 4 GiB ([report](docs/reports/2026-07-14-replay-seal-hd8-ab.md)).

- **Corrected replay-seal candidate `656b90a` passed the bounded host A-B-A** —
  default T3 sustained 4.117 slots/s versus inline 4.175/4.156, with exact
  one-for-one computed/matched deltas, zero reconciled mismatches/fatal/drops/
  faults, repair-gap recovery, and clean `rc=0` checkpoints. T3 removed
  ~14.5 ms/slot of feed work and cleared 1.5x the observed cluster rate, but net
  uplift and sustained 5 slots/s were not demonstrated; a 113 s deep-burst
  shutdown keeps the known latency gate open
  ([report](docs/reports/2026-07-14-replay-seal-completed-slot-ab.md)).

- **Replay-seal completed-slot immutability correction locally verified** — the
  corrected candidate `656b90a` ports Agave's two data `last_index` admission
  guards plus data/code index bounds before storage/FEC mutation, compares exact
  completion in `u64`, and ignores post-completion coding/recovery so T3's peeked
  entries stay stable through consume for admitted shreds. Resident,
  recovered-LAST, malformed-overshoot/index, and spilled
  regressions pass with workspace all-target check, release build, `bm` 14/14,
  `bm-replay` 82/82, and `bm-shred` 42/42; host A/B remains pending
  ([corrected audit](docs/reports/2026-07-14-replay-seal-core-rebase-audit.md)).

- **Replay-seal candidate rebased onto `wip@6d92601`, prune/relink liveness fixed,
  and locally verified** — tested code `57a62d0` retains harvest dedup only for
  slots surviving the new fork-choice root, so repaired disconnected slots
  re-apply votes instead of remaining at zero subtree stake. Changed-file
  rustfmt, workspace all-target check, `bm` 14/14, `bm-replay` 82/82, and
  `bm-shred` 35/35 passed; host A/B remains pending
  ([audit](docs/reports/2026-07-14-replay-seal-core-rebase-audit.md)).

- **`wip-core` fast-forwarded into `wip` as an explicit early-integration override** — the one-hour `vote-soak` sample was healthy, but open validation gates remain blocking for `main` ([status](STATUS.md)).

- **Repository-wide documentation truth sweep** — centralized volatile status in
  `PROGRESS.md`, aligned tip/frontier/oracle semantics, qualified P0-1/P0-2 and
  storage/egress claims, and reconciled current branch/throughput/history facts
  across the stable [README](README.md), [operations reference](CLAUDE.md),
  and design/reference docs.

- **Grafana dashboard v13 makes the oracle hero predictive** — cumulative
  age-outs moved to Fidelity, while the hero now warns on oldest-pending age as
  it approaches the 8192-slot retention bound
  ([dashboard](ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v12 classifies oracle age-outs as coverage gaps** — the
  cumulative counter remains visible, but nonzero values are now yellow and
  explicitly nonfatal rather than a permanent red health state
  ([dashboard](ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v11 reconciled with the current metric surface** — the
  single-instance hero now exposes fatal state, executed / latest-exact-match /
  durable frontiers, rollback exposure, bounded oracle coverage, and verified
  gossip-vote flow; stale durability/confirmation wording and misleading PromQL
  derivations were corrected ([dashboard](ops/grafana/bm-dashboard.json)).

- **Seal-throughput T-line advanced to `wip-replay-seal@6e8a23c`** — T1 cut
  finalize wall ~3.3×, T2's per-tx scheduler was rejected on a ~5–6% ceiling
  gap, and T3 stateless prep + T4 `limit_to_load_programs=false` are now
  implemented/local-green at `d03bc0d`; host A/B waits for the single Jito
  loopback after `vote-soak`
  ([implementation design](https://github.com/BlockMachineHQ/prototype/blob/6e8a23c/docs/design/replay-seal-throughput.md),
  [host A/B evidence](https://github.com/BlockMachineHQ/prototype/blob/50d8d86/docs/design/replay-seal-throughput.md#host-ab-2026-07-14-t0-verdict--t1-validation)).

- **Verified gossip votes supplement the `wip-core` fork-choice gate** —
  `b5ea3ca` landed the independent 100 ms sanitized/sigverified listener + idle
  gate recheck and passed its launch smoke; P0-2 remains open because raw
  descendant-block harvest votes still weight the gate
  ([report](docs/reports/2026-07-14-verified-gossip-vote-smoke.md),
  [design](docs/design/vote-driven-fork-choice.md)).

- **T3 static cross-slot prep + bounded harvest/DAG workers and T4 config parity
  implemented on `wip-replay-seal`; host A/B pending** — prep uses Agave's
  static→dynamic RuntimeTransaction boundary (no predicted ALT/SlotHashes state),
  exact ALT/locks remain after `prepare_slot`, selected predecoded slots are
  consumed before seal, and `limit_to_load_programs=false` now matches Agave
  replay. Local gate: `cargo check -p bm`, 81 replay tests, focused window test
  (`docs/design/replay-seal-throughput.md`).

- **T-line host A/B: T1 confirmed, T2 NO-GO; `seal-soak` now runs `wip-replay-seal`
  (`e884be4`) on the host** — live swap on the warm store (core soak clean-stopped
  rc=0 @ `432717879`, seal build clean-resumed, ~295-slot gap caught up in ~280 s,
  `mismatched=0` with oracle state carried over). T1: finalize 22–25 → 7.4 ms/slot
  (~3.3× down, byte-identity oracle-proven). T0: tx-DAG ceiling only ~5–6% above
  the entry-DAG ceiling (3.53 vs 3.32 at tip) → the per-tx scheduler port is not
  justified; T3 prep pipeline promoted (~30 ms/slot stateless prep + the new
  `harvest_votes` catch-up-scaling finding, 9.5 → 24–27 ms/slot when buffered
  deep). Numbers: `docs/design/replay-seal-throughput.md` "Host A/B (2026-07-14)".

- **Seal-throughput T-line opened (`wip-replay-seal`, rebased onto `wip-core`) — T0+T1
  landed** — a fresh 224-slot live sample (execute wall 84% of a ~250 ms timed
  wall; realized 2.49× of a 3.40× entry-DAG ceiling; finalize 23.7 ms serial) plus
  an agave-4.1.1 re-audit reordered the throughput work: T0 adds the
  tx-granularity DAG ceiling (`critical_path_txdag_ns`, sizes the per-tx scheduler
  port before building it) and itemizes the previously-untimed feed residue
  (harvest/locks/oracle/checkpoint-seal/housekeeping); T1 parallelizes the freeze
  lattice fold in agave's exact `fold_chunks(128)`+`reduce(mix_in)` shape
  (`calculate_delta_lt_hash`, accounts_lt_hash.rs:102-197). Suite green; host A/B
  pending (`docs/design/replay-seal-throughput.md`).

- **Zero-RPC bootstrap merged into `wip-core` (fast-forward from `wip-core-norpc`
  @ `ee9b2b2`)** — the exact combined build (Phase-2 crash/oracle containment +
  the manifest-hook zero-RPC bootstrap, `142d1ff0…74bc39`) PASSED the basic
  integration soak on the host: zero-RPC cold network fetch, mid-stream manifest
  leader map, catch-up to `lag=0` pacing the cluster with `frontier_stall≈0`,
  `mismatched=0`, clean Ctrl+C (`rc=0`, checkpoint persisted, no dirty marker) at
  slot `432714812`, and warm resume with restored oracle state and no divergence
  ([report](docs/reports/2026-07-14-core-norpc-integration-soak.md)). The full `wip-core`
  promotion matrix (multi-hour hold, repair-only, fault matrix, CI) remains.

- **Phase 2 + zero-RPC integration rebased on `wip-core-norpc`** — code head
  `a5bd616` combines `wip-core@8f851fb` with the three `wip-norpc` commits. The
  prior `e4a7b33` cold run reached `lag=0` with 8,833 reconciled matches and zero
  mismatches but exited `rc=1` on duplicate-identity detection; the later
  Phase-2 Jito run confirmation-stalled at `432690360`. Neither was promotion
  evidence for the combined build. The integration gate also serialized three
  test-only global-epoch reclamation cases after the default parallel suite
  exposed a nondeterministic extra-segment assertion; production delta behavior
  is unchanged.

- **Backlog Phase 2 implemented; host fault smoke passed** — executed / exact-oracle /
  durable frontiers; pending-oracle checkpointing + successful-execution vote filter;
  transactional schema-v8 store with lifecycle/open-store locks, dirty/poison
  fail-closed markers, periodic COW generations, bounded flush backpressure, and
  persisted base jump sidecars. Full workspace tests + release build are green;
  host runs proved 512-slot-distance generations,
  bounded rollback, 3.17–4.22s sidecar reopen, oracle-state restore, clean restart,
  and literal SIGKILL recovery with `mismatched=0`. A continuing Jito sample
  exercised 1,725 promotions / zero prefetch faults and explicitly counted three
  unreconciled age-outs; its ~0.3 slots/s catch-up margin is throughput evidence,
  not a completed catch-up gate (`ccc328b`,
  [report](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md)).

## 2026-07-13

- **Snapshot progress terminal-sample fix on `wip-norpc`** — successful full
  and incremental stream consumption now publishes `bm_download_pct=100`
  immediately, instead of leaving a stale sub-100 value through base indexing
  when EOF fell between the reader's two-second samples.

- **`lib/rpc` + `shred-probe` + `fork-probe` deleted** (`wip-norpc`, follow-up
  to the zero-RPC bootstrap) — the probes were snapshot-free and RPC was their
  only leader/stake source; `bm` makes no JSON-RPC calls and has no direct
  JSON-RPC client crate. The workspace `serde_json` pin (only lib/rpc used it)
  went with them.
  The retired plan is summarized in
  [`docs/archive/reception-probe.md`](docs/archive/reception-probe.md); full details
  remain in Git history.

- **Zero-RPC bootstrap landed on `wip-norpc`** — the spool leader schedule is
  now built from the bank manifest captured MID-STREAM (new hook in
  `unpack_archive`; the manifest sits before the accounts section, so it lands
  minutes into the download) and installed as whole epochs N + N+1 (no refresh
  machinery); the live tip comes from the gossip vote-tip proxy, spawned at
  manifest capture with the manifest's frozen stakes and ADOPTED by phase 5 at
  hand-off. The RPC tip tracker + `getSlot`/`getSlotLeaders` bootstrap
  (~6k HTTPS calls to the public RPC per fresh bootstrap, a rate-limit +
  availability hazard) are gone from `bm`; `--rpc-peers`/`--rpc-quorum`/
  `--leader-refresh-interval`/`--tip-poll-interval` removed. The spool now
  starts at manifest capture; the ~minute of earlier slots joins the existing
  post-hand-off repair gap. `lib/rpc` + the probe binaries are deleted in the
  follow-up commit.

- **Fatal-path metrics truthfulness landed** (Backlog Phase 1 #5 — Phase 1
  complete) — `bm_bankhash_mismatched_total` is emitted AT reconciliation time
  (not only at the 10 s cadence, where a fatal halt could scrape as 0), a new
  `bm_fatal{reason}` gauge is set the moment the feed declares a fatal halt
  (bank_hash_mismatch / svm_panic / ambiguous_parent / …), and the feed
  force-flushes all periodic counters on every exit path (fatal, epoch halt,
  external exit, channel disconnect). `bm-metrics::Collector` is now public
  for deterministic cross-crate metric tests.
- **Checkpoints without `running_state` are now rejected** (Backlog Phase 1 #3,
  P0-6) — store schema bumped v6→v7 (`running_state` mandatory; a pre-v7
  `state.bin` fails at open → rebuild), and the resume path refuses a
  missing/empty/corrupt blob instead of silently reseeding snapshot-slot
  capitalization/block-height from the manifest. One-time operator note: v7
  triggers a re-extract on the remote host's existing store.
- **Proactive epoch halt landed** (Backlog Phase 1 #2, P0-6 containment) — the
  feed now stops CLEANLY **before** any unsupported boundary attempt: a
  select-time guard refuses to take/prepare a beyond-support slot, a
  top-of-loop guard halts the moment `frontier+1` crosses the boundary (no
  180 s stall, no empty-buffer deadlock — the P0-6C edge), and the wedge
  branch's `advance_epoch` attempt is removed (E0–E2 machinery stays parked
  for `wip-epoch`). No boundary bank hash can be computed on the core line;
  exit zero with an explicit reason (promotion gate 8).
- **P0-8 `--shreds-dir` delete guard landed** (Backlog Phase 1 #1) —
  `ShredWindow::open` now only ever deletes a dedicated `window/` child it
  created (proven by an ownership marker); filesystem-root/`$HOME` paths and
  unmarked non-empty `window/` dirs are refused at startup. One-time operator
  note: a pre-guard `<shreds_dir>/segments` layout is left in place (stale) —
  delete it manually.
- **Docs restructure** — PROGRESS.md rewritten as the single volatile status
  owner (branch table / NOW / living backlog / gates / known-broken / capability
  matrix); history moved here; CLAUDE.md trimmed to stable operational
  knowledge + session protocol.
- **Repo-wide documentation truth pass** (`97fa368`, `df5a155`, `b141d26`) —
  every fidelity/durability claim qualified against the
  [full implementation audit](docs/reports/2026-07-13-full-implementation-audit.md)
  (`aaf7c17`); code comments corrected with no behavior changes; `wip`
  fast-forwarded to match.
- **`wip-core` stabilization plan defined** (`7d7c576`,
  [core-before-epoch plan](docs/reports/2026-07-13-core-before-epoch-plan.md)).

## Entries moved verbatim from PROGRESS.md "Recent" (2026-07-13)

- [x] **2026-07-13 strategy reset — `wip-core` first.** Work now branches from `wip`
      into `wip-core` to harden plain confirmed replay before any new epoch or
      Yellowstone implementation. `wip-core` includes snapshot/extract, mmap base +
      bounded delta, Jito/turbine ingest, repair, resident shred ring, fork choice,
      SVM replay, bank-hash oracle, W1/W2/W4/S1/S2/S3/S5/D1, and the 2026-07-09
      cleanup/optimization batches. It explicitly excludes new epoch-boundary work,
      Yellowstone transport, processed speculation, and transaction-meta streaming.
      After `wip-core` soaks cleanly, branch `wip-epoch` or `wip-yellowstone` from it.
- [x] **1000→1001 epoch-boundary RCA recorded.** The first boundary-bank-hash
      validation reached slot `432432000` and halted with a bank-hash mismatch because
      BM missed Agave's `StakeHistory` sysvar write. Agave writes a new StakeHistory
      entry at every epoch boundary (`Bank::update_stake_history`, fed by
      `Stakes::calculate_activated_stake` / `activate_epoch`); BM only reads
      StakeHistory for reward math and never stores it. Ruled out for that run:
      feature activations (none at the slot), E2b commission-snapshot provenance, and
      later stake-reward distribution writes. Collateral findings: next-epoch shreds
      waited for the 180 s wedge branch before sigverify extension, and the diverged
      boundary slot could be persisted as a clean checkpoint. These are `wip-epoch`
      and robustness tasks, not `wip-core` scope except for safe halt/checkpoint
      handling before promotion.
- [x] **D1 — parent capture at load LANDED** (`6e3a901`, 2026-07-09):
      `StoreCallback::inspect_account` is a verbatim port of agave
      `inspect_account_for_accounts_lt_hash` (`accounts_lt_hash.rs:284`) — each
      writable loaded account's pre-slot state is captured first-seen-wins during
      SVM loading, and commit reads the lattice parent from the capture instead of
      a per-write `store.get` (~13% of all store reads deleted; one bankhash-lock
      acquisition per SVM entry; a capture miss is a fail-loud panic). Salvaged
      from the retired `wip-replay-optimize` line — its D2 (single-owner commit)
      was **rejected** (agave commits on handlers; it would grow the feed-dispatch
      residual) and its D3/S4 findings folded into `wip-replay-execute-path.md`.
- [x] **2026-07-09 cleanup/contention audit + hot-path batches** (`wip`,
      `docs/reports/2026-07-09-cleanup-audit.md`): overlay incremental eviction
      index (no O(hot) scan under the write lock), RS-recovery outside the window
      mutex + the agave `consumed` completion counter, bounded repair→decode
      hand-off (decode is the single window inserter), Zone-H promotions off the
      feed thread, `apply_writes` bankhash-lock batching, plus dead-code removal
      and stale-docs corrections.
- [x] **Epoch-boundary line E0–E2 PROMOTED to `wip`** (rebased onto 4.1.1 as
      `wip-replay-epoch-41`, fast-forwarded, lineage branches deleted): swappable
      per-epoch `EpochContext`, cross-boundary ingest + `advance_epoch`,
      partitioned epoch rewards; a **live 998→999 crossing replayed with
      `mismatched=0`** (`docs/reports/2026-07-08-epoch-boundary-live-soak.md`) —
      NOTE (audit §5): that run validated **E1 only**; it halted before computing
      any epoch-999 bank hash, and no boundary hash has ever matched.
      **E2b (`delay_commission_updates`) PORTED** (`a429527`). The later 1000→1001
      attempt reached a real boundary hash and exposed the missing `StakeHistory`
      write, so epoch completion continues on a future `wip-epoch` branch.
- [x] **Replay execute-path line S1+S2+S3+S5+F3 LANDED + soaked** (`wip`, 2026-07-06,
      `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`). **S1** — verify-overlap +
      PoH entry-hash chain + `verify_ticks` (cumulative tick-height, handles skipped
      slots): the 125 ms/slot serial `sanitize_verify` prefix collapsed to ~10–40 ms
      and the previously-absent PoH/tick 1:1 gaps are closed. **S2** — commit on the
      handler threads, off the feed critical path. **S3/S5/F3** — read-cache 4 GiB
      default, `feed_dispatch_ns` instrument, fail-loud protocol defaults. **~19 h /
      170 k-slot live-mainnet soak held `lag=0` at the tip, `mismatched=0`**; transient
      spikes absorbed with bounded ~70-slot wobbles (vs the prior 7.8 k excursion). The
      soak also caught + fixed a real `verify_ticks` skipped-slot false-halt. Residual
      serial cost = the ~10–13% feed-dispatch loop → the **S4** target (deferred
      behind `wip-core`).
- [x] **Frontier-anchored resident shred ring LANDED + validated** (`70fbede`,
      2026-07-05, `docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`).
      ~19 h Jito soak on `wip`: the ring killed the 2026-07-04 death-spiral — under a
      **7,858-slot lag excursion** (heavy-traffic parity margin) it never spilled
      (`window_bytes=0`) and never faulted (`prefetch_faults=0`), resident set bounded
      to ~2 slots, `take_slot` ~2 ms. Mid-soak the **Jito proxy crashed** (external
      glibc heap abort, 19:36 UTC, no supervision); **repair-only** then pulled ~103k
      slots forward, absorbed the lag peak, and drove replay back to `lag=0` at the
      confirmed tip — `mismatched=0` across **170,989** slots. The lag itself is the
      execute-path parity margin (W3–W5), not a ring or fidelity issue.
- [x] **24 h bounded-delta soak PASSED; shred-window liveness defect found → since fixed**
      (2026-07-04, `docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md`).
      Jito soak on `wip`: the bounded slab/free-list delta held over ~24 h / 112 k
      slots — capacity plateaued 5.27 GB, **98.8% slot reuse**, `read_retries=0`, no
      SIGBUS, **`mismatched=0`** throughout (primary goal MET). A *separate*,
      pre-existing shred-window defect surfaced: with zero replay margin over cluster
      pace, a transient opened a gap and replay fell to **~102 k slots behind** in a
      self-reinforcing collapse — O(N) `repair_targets`/gauge scans under the single
      window `Mutex` (every 100 ms) + page-cache eviction once the 27–37 GB window
      exceeded the 31 GiB box. **Not a fidelity divergence.** Clean Ctrl+C exit
      (checkpoint persisted, resumable). Fix designed:
      `docs/design/frontier-anchored-shred-ring.md`.
- [x] **Jito cold-start reaches + HOLDS `lag=0`** (2026-06-29,
      `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`). Fresh wipe
      → Jito bootstrap: discovery `429756373` → freshest incremental `429758077`
      (+1704, near tip), store ready, self-check **PASSED**, spool seed 2147 slots,
      hand-off warn silent. From a ~2147-slot hand-off gap replay closed to
      **`replay_lag_slots = 0` in ~11 min** and **held it continuously** (replay
      ~2.5 slots/s pacing cluster ~2.4, `gate_waiting=true`), `mismatched=0`
      throughout (2144 → 2638 matched). Resources: ~4.3/12 cores, ~7 GiB real RAM
      (25 GB RSS is mmap base), no swap. **First time the Jito path closed the gap
      and held it.** Further execute-throughput headroom is the W3–W5 target.
- [x] **Streaming extract validated end-to-end** (turbine cold-start, 2026-06-29) —
      ~40 min wipe→caught-up: ~470 GB decoded fully overlapped under the download,
      base merge 92 s, freshest incremental `429750161` (+3209 vs discovery),
      replay reconciled to `lag=0`, `mismatched=0`. The freshest-incremental change
      diverges from agave (re-resolve at download time, no disk-cached full to
      re-download) — justified as bootstrap infra, not protocol logic.
- [x] **Dashboard: clamp "slots behind" at 0** (`5e3007d`) — `live_tip −
      current_slot` reads slightly negative when replay's committed frontier runs a
      few slots ahead of the (5 s-sampled, gossip-vote) tip-proxy gauge; both panels
      now `clamp_min(…, 0)`. (`bm_tip_slot` is a ~2%-stake voted-frontier estimate,
      NOT a commitment level — the confirmed frontier is `forkchoice_confirmed_tip`.)
- [x] **Stall diagnostic** (`feed.rs`, commit `b0ea05f`) — a paused replay
      frontier now self-classifies: child-block-missing (repair) vs
      child-on-disk-but-descendant-votes-not-yet-harvested (confirmation). The
      periodic feed line carries `forkchoice_confirmed_tip` + `gate_waiting`.
- [x] **First Jito-ingress cold-start, end-to-end** (2026-06-27,
      `docs/reports/2026-06-27-jito-ingress-catchup.md`). From a fully wiped state:
      clean bootstrap, **5469 slots `mismatched=0`**, and — unlike 2026-06-20 — **no
      hard stall** (repair took over from the spool seed cleanly, the frontier
      advanced past it). Established that the catch-up *plumbing* is solved;
      execute-throughput headroom (then ~2.0× of a 2.5–4× DAG ceiling) → W3/W4/W5.
- [x] **Catch-up throughput lifted ~5×** (`631dc2b`, host A/B on `ssh snapshot`, 12
      cores). Phase 0 found account loads were **87% of SVM execute time** (the old
      "not load-bound" read was wrong). The W2 read cache (88% hit) cut that to
      ~22% and lifted replay **~0.8 → ~3.45 slots/s** — above the ~2.5/s tip in a
      lighter-traffic region, so the gap closes *there* (`catchup_eta` finite). On 12
      saturated cores the cache also frees CPU for repair (`buffered_slots` 1 →
      ~240). `mismatched=0` throughout. This resolves the prior W6b finding —
      catch-up was load-bound, not (only) repair-bound.

## Landed-capability narratives moved verbatim from PROGRESS.md (2026-07-13)

Validation narratives formerly summarized in PROGRESS.md's "Landed capabilities"
table. Current state lives in `STATUS.md`.

- [x] **Snapshot acquisition** — discover / fetch / unpack into the mmap
      `AccountsStore` base; see the mmap-store item below.
- [x] **mmap account store** — replaced the rocksdb-of-accounts store + the
      `scatter → sort → SST → ingest` unpack with an immutable mmap'd snapshot
      append-vec **base** (per-shard sorted pubkey→location index + jump table) +
      a mmap **delta** (now the bounded slab — next item). Bootstrap lands
      append-vecs verbatim + scatters locator rows
      only (no data copy) → base index (no SST, no `bulk_load`); the `.tar.zst` is
      deleted post-extract (account data written once). Goal: cut
      time-to-first-replay + remove rocksdb. Durability is **Ctrl+C-only** (atomic
      `state.bin`). rocksdb is now only a transitive `solana-ledger` dep;
      `store-lt-check` deleted. `docs/design/bm-accounts-store.md`. **Host-validated
      2026-06-29** — multiple cold starts, `mismatched=0`; the `kill -9` →
      PRISTINE-open fallback (`clean_segments` wipes the orphan delta, reverts to the
      immutable base) verified working *at the time*. **As-built caveat (audit
      P0-4):** with the current bounded slab delta (below), the delta is no longer
      append-only — slot reuse + segment unlink invalidate any `state.bin` older
      than the live mmap state, and `commit_slot` is not failure-atomic, so after an
      unclean exit the prior `state.bin` must be treated as unsafe (pristine open /
      re-extract is the only safe fallback). Known cost: cold-cache reopen reads the
      ~54 GB index (~3.9 min) — parked (lazy mmap-resident index).
- [x] **Bounded slab/free-list delta** (branch `wip-storage`) — replaced the
      append-only mmap delta (which grew unbounded → a 419 GB SIGBUS) with
      class-homogeneous mmap'd slab segments + a sharded free-list index. An
      overwrite recycles a slot (free-list first) so delta capacity plateaus toward
      the live set instead of growing without bound; reader safety is epoch-guarded
      (crossbeam-epoch) + an optimistic `Loc`/generation re-check; a statvfs +
      `fallocate` disk-runway guard fails loud before an mmap store can SIGBUS.
      `docs/design/bounded-slab-delta.md`. **Host-validated 2026-07-03** — a fresh
      Jito cold-start reached and held `replay_lag_slots = 0` at the tip, ~20 min
      wipe→live, `mismatched=0` across 12 k+ consecutive slots.
- [x] **Base-index jump-table account-loss fix** (branch `wip-storage`) — the base
      index jump table silently dropped accounts whose 8-byte pubkey prefix spans a
      jump-block boundary → a deterministic bank-hash divergence; the `narrow` fix is
      host-validated through the previously-divergent slot with `mismatched=0`.
      `docs/reports/2026-07-03-base-index-jump-table-account-loss.md`.
- [x] **Catch-up ETA metric semantics** — `bm_catchup_eta_seconds` now reads `0`
      anywhere inside the caught-up band (`lag <= CAUGHT_UP_LAG_SLOTS`), not only at
      `lag == 0`; `+Inf` is reserved for genuinely falling behind. Fixes the dashboard
      flashing "∞ years" when a caught-up node hits one cluster-faster interval. The
      "Replay slots/s" panel now colors on keeping cluster pace (green ≥ 2.4), not on
      closing a cold-start gap (was green ≥ 3.0).
- [x] **Streaming extract + freshest-incremental re-resolve** (branch
      `wip-streaming-extract`) — the snapshot download is piped STRAIGHT into the
      extract pipeline (`unpack_archive(impl Read)`), so the compressed archive
      never lands on disk and decode/land/scatter overlap the download (~470 GB
      decoded under a ~92 MB/s download → download-bound, ~20 min saved vs serial).
      After the full extracts, `discover::resolve_latest_incremental` re-HEADs peers
      for the **freshest** incremental (`base_slot == full.slot`) and streams that —
      dodging the discovery-incremental 404 (the moving target rolls away ~17 min
      later) AND landing replay near tip (+1.7–3.2 k slots of head-start). A rolled
      base is a typed `BaseRolled` hard-error (re-run). `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`.
- [x] **Leader schedule** from the manifest's frozen epoch stakes (matches the
      cluster; shreds sigverify).
- [x] **TVU substrate** — receive → prefilter → sigverify → FEC decode →
      shred window (turbine), verbatim agave ports (prefilter reproduces the
      reachable subset — see `lib/shred/src/prefilter.rs` header + audit §3.4).
- [x] **Incremental lattice bank hash** — per-slot bank hash from the accounts
      lattice + fees + real active `FeatureSet`, byte-identical to agave (beta.7
      then 4.1.1).
- [x] **Free vote oracle** — cluster-attested vs computed bank hash reconciled
      from replayed votes, no external RPC. Mismatch = fatal halt. (Coverage is
      not total — audit P0-1.)
- [x] **Fidelity validated** — 8398 consecutive matched slots, `mismatched=0`
      (2026-06-20 soak); re-validated 2026-06-27 over Jito on snapshot `429227083`.
- [x] **Vote-driven confirmation-gated fork choice** — slot-keyed
      `HeaviestSubtreeForkChoice` minus Tower; commit gate is a 52%
      `stake_voted_subtree` latch (replaces the exact-slot `(slot,hash)` tally
      that wedged mainnet). `lib/shred/src/fork_choice.rs`. (Counts raw
      execution-unverified votes — audit P0-2.)
- [x] **Resumable replay** — restart resumes from a lattice checkpoint in ~9 s
      (warm cache; clean-exit checkpoints only — audit P0-4).
- [x] **Dependency-level parallel replay** — per-slot conflict schedule lifts
      execute parallelism ~2× → ~3.5×.
- [x] **W1 — lattice once at freeze** (`driver.rs::mix_slot_delta`) — verbatim
      `calculate_delta_lt_hash` port; O(distinct accounts) not O(writes). `mismatched=0`.
- [x] **W2 — base read cache** (`lib/replay/src/read_cache.rs`) — agave
      `ReadOnlyAccountsCache` port (sharded, byte-budget, sampled-LRU evictor),
      invalidate-on-write. **88% hit; load fraction 87% → 22%; replay ~0.8 → ~3.45
      slots/s, above the 2.5/s tip.** `--read-cache-bytes`.
- [x] **W4 — continuous-dataflow unified scheduler** (`a96553d`, default-on;
      `lib/replay/src/scheduler.rs`) — a faithful port of agave's
      `unified-scheduler-logic` Fifo path at bm's entry granularity; replaced the
      level-barrier (BSP) executor. `REPLAY_SCHEDULER=bsp` keeps the old path for
      A/B. Byte-faithful (`mismatched=0`). **UNDER-delivered its target:** a live
      180,059-slot soak measures realized parallelism **2.40× of a 3.03× DAG
      ceiling** (0.79 realized), because commit was still serial on the feed thread
      (~51% of the realized-vs-ceiling gap) — since addressed by S2.
- [x] **Phase 0 throughput instrumentation** — `load_fraction`, `dag_ceiling`
      (true-DAG critical path), overlay hot/base + cache hit/miss/evict counters.
- [x] **Repair decoupling** — pool-scaled per-tick budget, request redundancy,
      probe-first discovery (steady-state only; bootstrap-phase repair was
      removed — `docs/design/continuous-spool-to-tip.md`).
- [x] **Jito ShredStream ingress** — `--ingress jito --jito-bind 127.0.0.1:8001`.
- [x] **fork-probe** — snapshot-free, replay-free fork-choice diagnostic.
- [x] **Metrics** — tokio-free Prometheus pull endpoint (`bm-metrics`).
- [x] **Branch consolidation** — fork choice + Jito ingress + fork-probe folded
      into `wip` (fast-forward), pushed to origin.
- [x] **agave 4.1.1 migration LANDED on `wip`** — builds clean, unit tests pass
      (`bm-replay` 58/58, window/FEC 11/11), ~20.5 h Jito cold-start soak held
      `lag=0` with `mismatched=0` across 178 k slots
      (`docs/reports/2026-07-09-agave-4.1-jito-soak.md`); whole stack built from
      the `BlockMachineHQ/agave` fork (`bm-4.1-shred-exports @ d0c32ce4`) via
      `[patch.crates-io]` — `docs/design/agave-4.1-migration.md`.
