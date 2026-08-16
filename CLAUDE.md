# BlockMachine — `bm` substrate prototype

A Rust workspace prototype that downloads a Solana snapshot into a persistent
mmap'd `AccountsStore` (an immutable snapshot append-vec **base** + a bounded
slab/free-list **delta**, replacing the old rocksdb store — see
`docs/design/bm-accounts-store.md` and `docs/design/bounded-slab-delta.md`),
builds the leader schedule from the manifest's frozen epoch stakes, ingests shreds
(gossip → receive → prefilter → sigverify → FEC decode → bounded RAM-only
frontier cache), pulls the
chain forward with UDP **repair**, and **replays** the resulting blocks through
`solana-svm` — all in one process.

The replay binary is `bm`. The failed standalone `bm-snap` cache experiment is
retired; snapshot discovery, fast-source qualification, the transfer watchdog,
and archive parsing remain in `lib/snapshot` on bm's direct bootstrap path. (The
retired snapshot-free diagnostics `shred-probe` and `fork-probe`
were deleted with `lib/rpc` on the zero-RPC line — their design/results survive
in `docs/design/reception-probe.md`.)

This is **not a validator**: no voting, no turbine retransmit, no RocksDB
account or shred blockstore (rocksdb remains only as a transitive
`solana-ledger` dependency), no snapshot production. It IS a
**confirmation-gated linear replayer**: vote-driven fork
choice (a slot-keyed `HeaviestSubtreeForkChoice` minus Tower,
`lib/shred/src/fork_choice.rs`) commits the child released as canonical by bm's
52% duplicate-confirmation latch, not Solana's ~2/3 `confirmed` level. This is a
bm-internal duplicate-confirmed classification: a verified gossip-vote stream
supplements the gate, but raw, execution-unverified descendant-block votes remain
a catch-up input, so canonical-chain verification P0-2 is still open. The per-slot
bank hash IS the incremental accounts lattice hash (+ fee distribution + the real
active `FeatureSet`), cross-checked
for free by the vote oracle; a reconciled mismatch is a fatal halt — but oracle
coverage is not total: execution/seal precedes exact reconciliation, and hashes
still unreconciled after the explicit 8192-slot retention bound are dropped with
an explicit counter (not silently, P0-1). Pending hashes/tallies survive a clean
restart; a mismatch blocks the shutdown checkpoint and the dirty store is replaced
from a fresh network snapshot.
A snapshot **manifest is mandatory** (frozen
epoch stakes + bank-hash seed) — no fallback mode. Bootstrap is a **pure-pipe
streaming extract** (the `.tar.zst` never lands on disk; decode/land/scatter
overlap the download) with a freshest-incremental re-resolve. There is no gRPC
server or wire/protobuf crate on the core baseline (serving is a later
`wip-yellowstone` product branch over the `seal_slot` tap — seal intentionally
precedes exact reconciliation, so a
verified product must gate each slot on its exact oracle match (or maintain a
separate contiguous verified frontier); the highest-exact-match gauge is not a
release watermark. Do not mix serving into core replay work).

## Session protocol

1. **Start at [`PROGRESS.md`](PROGRESS.md)** — the single owner of current
   state: branch table, NOW, the living backlog, acceptance/promotion gates,
   the known-broken register (10 original audit P0 findings), and the landed-capability
   matrix. This file is the stable how-it-works / how-to-operate reference and
   deliberately carries **no** current status, soak results, throughput
   numbers, or per-branch state.
2. **Facts live once; cross-link, never copy.** Status → `PROGRESS.md`.
   Mechanisms/operations → this file. Evidence → `docs/reports/` (immutable;
   corrections are prepend-only banners). History →
   `docs/reports/changelog.md`. Gaps + rationale → the
   [2026-07-13 audit](docs/reports/2026-07-13-full-implementation-audit.md)
   (the authoritative gap register every fidelity/durability claim in this
   repo is qualified against). Feature plans → `docs/design/`.
3. **Update in the same commit.** Any land / soak / decision updates
   PROGRESS.md (NOW, backlog checkboxes, branch table, last-updated) and
   prepends a one-line changelog entry, in the same change-set.
4. **Ephemeral todos don't survive the session.** Anything that must outlive
   the session is written into PROGRESS.md NOW/Backlog before it ends.
5. **Qualified fidelity language.** "`mismatched=0`" always means *among
   oracle-reconciled slots on that build* (P0-1); cite commit, hardware,
   ingress, and slot range.

## Branch structure

Core-first branch model; promotion flows left→right as work hardens. Current
per-branch commits + state live in the **PROGRESS.md branch table**.

- **`main`** — normally the tested + soaked baseline. As of 2026-07-15 it
  contains an explicit early-promotion override and is not fully gated; the open
  matrix in PROGRESS.md remains the bar for restoring trustworthy-baseline status.
- **`wip`** — **the integration baseline.** Not automatically the next promotion
  candidate. The open stabilization work (fresh cold start, catch-up, tip hold,
  repair-only recovery, clean resume, the fault-injection matrix, and CI) is
  tracked by the **wip→main promotion gates in PROGRESS.md**. Tower-era epoch
  boundaries are implemented and manifest-seeded N→N+1 is live-proven; the
  generated/restored N+1→N+2 acceptance and 32-GiB memory envelope remain open
  and must fail closed, not be silently treated as success.
- **`wip-fast`** — temporary throughput-first cut from `wip`. It removes periodic
  crash generations in favor of one controlled-shutdown checkpoint; current
  implementation and validation state live in PROGRESS.md.
- **`wip-frontier`** — local F0-F4 successor candidate from `wip-fast`: bounded
  RAM-only shred cache plus coherent FEC/readiness/repair integration. F5 host
  acceptance and the exact current status live in PROGRESS.md.
- **`wip-next`** — active post-experiment design line from the F1/D1 operations
  descendant of `wip-frontier`; it carries new decisions while the experiment
  branches remain preserved inputs.

`main` and `wip` remain the maintained baselines; new design work lands on
`wip-next`. The retired modularization experiment is preserved as tag
`archive/wip-mod`.

The whole agave 4.1.2 stack builds from the `BlockMachineHQ/agave` fork via
`[patch.crates-io]`; the `wip-frontier` protocol toolkit is pinned at
`f64e58c039` — mechanism + runbook in
"Verify before changing" and `docs/design/agave-4.1-migration.md`. Replay is
bit-faithful **within** an epoch. The former `wip-epoch @ a6d0682` code is
integrated in `wip`: it exact-matched live 1004→1005 and clean-reopened, then a
fresh baseline exact-reconciled manifest-seeded 1006→1007 before OOMing.
Memory-envelope fixes land on `wip`; generated/restored 1007→1008 remains
the P0-6 acceptance target. Missing preflight state and the documented
Alpenglow transition halt before block take; integrity/publication and
reward-reconstruction failures are fatal (PROGRESS.md Known-broken P0-6,
`docs/design/epoch-boundary-replay.md`).

## Build & run

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST is effectively mandatory (a real public ip:port).
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to
mainnet-beta. Flags are in `bin/bm/src/cli.rs`, grouped as **Gossip** / **Snapshot**
/ **TVU** / **Spool** / **Observability**. Reuse is implicit: if `<ledger_dir>/extracted/db/` holds a populated
store, `bm` skips gossip + download + unpack and reopens it directly.

**`--gossip-host` defaults to `0.0.0.0:0`**, which makes the self-advertised
ContactInfo lack a gossip addr → phase 5 errors. Pass a real public `ip:port`
(env `GOSSIP_HOST`).

## Fleet hosts

The current Nuremberg Netcup topology is:

- `bm-eu-p1` (`159.195.75.212`, user `bm`) — production, declarative NixOS.
- `bm-eu-f1` (`159.195.49.63`, user `bm`) — regional Jito fanout and centralized
  bm-metrics scraper, declarative NixOS.
- `bm-eu-a1` (`152.53.162.73`, user `bm`) — installed, start-gated non-voting
  Agave 4.2.1 snapshot provider, declarative NixOS.
- `bm-eu-d1` (`152.53.86.48`, user `bm`) — development, manual Debian.

The repository-root flake declares P1, F1, and A1. Every install and activation
uses an exact Git revision and committed `flake.lock`, never a moving branch.
P1 normally runs bm and local node telemetry but is intentionally gated off while
A1 provider acceptance remains open. F1 runs the sole Jito proxy and centralized
Alloy scraper.
A1 runs only stock, source-pinned Agave plus node-exporter; its initial closure
kept Agave outside the boot target with manual starts refused. Start authorization
is a separate declarative change, never an ad hoc systemd override.

D1 deliberately has no NixOS output, repository-managed bm service, local Jito
proxy, or access to P1's Solana identity. It builds an exact tracked source set
under `~/prototype`, runs bm in an attended tmux session, and uses an independent
persistent identity so P1 and D1 may run concurrently. D1's manually installed
Alloy has been removed; F1 owns fleet application scraping. Send Ctrl-C and wait
for bm's final checkpoint before rebooting or terminating D1. The complete runbook
is [`docs/development/nixos-hosts.md`](docs/development/nixos-hosts.md).

bm continuously expands its CRDS-derived snapshot inventory. Parallel short
probes only shortlist sources; finalists qualify over serial sustained windows,
and bm rejects a conservative projected archive transfer over 30 minutes. Active
transfer permits two slow windows but has a 35-minute total ceiling under the
default policy. Reaching bm's 30-minute seek deadline fails instead of relaxing
that standard. After the full archive, bm re-resolves and qualifies the freshest
compatible incremental within the remaining seek bound. Repeatable
`--snapshot-peer` URLs remain available as source-neutral additions, but the fleet
configures none by default and discovers gossip RPC peers directly.

P1 and D1 are 32-GiB-class machines. The portable 4-GiB read-cache default remains in
force; do not restore the historical host-specific 8-GiB override. Current `wip`
has not passed the 32-GiB memory-envelope gate, so provisioning or operating
either host does not close that gate. Historical reports retain their original
host names, paths, and topology as evidence.

### Jito ShredStream ingress (the `--ingress jito` path)

A Jito proxy managed as a separate F1 systemd service forwards raw mainnet
shreds to P1 bm at **`159.195.75.212:8001`**, D1 at
**`152.53.86.48:8001`**, and A1's stock-Agave TVU receive socket at
**`152.53.162.73:8002`**. F1 packages the public BlockMachine hardened fork at
`7b897c2` with its exact submodule and Rust toolchain; sops-nix gives it the
approved Solana identity.

- P1 uses `bm --ingress jito --jito-bind 159.195.75.212:8001`; only F1 may
  reach that UDP port.
- **Because the proxy uses `8001`, gossip must use a different public port**:
  `GOSSIP_HOST=<host-public-ip>:8002`.
- D1 has no local proxy; its bm binds `--jito-bind 152.53.86.48:8001`, and its
  firewall accepts that port only from F1.
- A1 does not expose public turbine ingress: its firewall accepts TVU UDP 8002
  only from F1, while all other Agave dynamic ports remain private.

Jito has announced ShredStream shutdown for 2026-09-05. The F1 unit is a
transitional ingress and must not be described as available after that date.

## Observability

`bm` exposes a Prometheus pull endpoint at `--metrics-bind` (env `BM_METRICS_BIND`,
default `0.0.0.0:9100`, path `/metrics`), served by the `bm-metrics` crate — a
hand-rolled `metrics`-facade `Recorder` over an atomic registry + a blocking
std-only HTTP responder (no hyper/tokio). The replay feed aggregates stats and
flushes `counter!`/`gauge!` at its periodic-log cadence; shred-pipeline stages
increment **pre-registered** handles per event (a plain atomic add — no per-event
registry lookups). Cumulative counters increment the per-interval delta, so
rate/throughput are PromQL-derived (`rate(bm_replay_slots_total)`).

The gossip-native **tip proxy** independently drains vote txs from the in-process
CRDS table through its own cursor every 100 ms, stake-weights recent voters by
frozen epoch stakes, and publishes a conservative monotone tip estimate — no RPC.
It starts when the manifest enables the bootstrap spool and is adopted, still
running, by phase 5.

A separate phase-5 **verified vote listener** has its own CRDS cursor and 100 ms
sleep/drain cadence. For each legacy `Transaction` it requires successful
sanitization, an exact required-signature count of 1 or 2, exactly one instruction
targeting the vote program, full transaction signature verification, an available
frozen context for the vote slot's epoch, and that context's authorized voter as
a signer. Only then can a vote
inside `(root, root+128]` enter `ForkChoice`; unsupported-epoch and out-of-window
votes are dropped and counted. Raw descendant-block harvest remains an
execution-unverified catch-up source, so this listener only partially mitigates
P0-2. The feed also rechecks the asynchronous gate every 100 ms while its
completion channel is idle.

Metric families (prefix `bm_`): **bootstrap** (`phase` 0-9 coarse scalar +
`stage_active{stage}` per-lane flags so concurrent stages — spool/gossip overlap
extract→base-index→store-open — show as parallel rows not one linearized value;
`download_pct`, `extract_bytes_total`/`extract_appendvecs_total`/`extract_accounts_total`
streaming-extract throughput, `base_accounts_kept`/`base_appendvecs`/`base_mmap_ms`,
`bank_slot`, `spool_seed_slots`); **ingest** (`ingest_live_tip_slot` = highest raw
shred slot seen, `prefilter_*`/`sigverify_*`/`decode_*` counters, silent channel-drop
`*_dropped_total`, channel-depth gauges, `*_heartbeat_total`);
**shred frontier cache** (`shred_memory_bytes`/`_limit_bytes`, payload/FEC/
metadata/decode-workspace accounting, slots/FEC-sets/shreds/conflicted-slots,
evictions/capacity-drops/conflicts/structural-rejections, authoritative
ready-candidates/readiness-revision/stale-token/wakeup-coalescing, and retained
`shred_window_recovered_total` plus incomplete/complete/span gauges);
**repair** (`repair_*` effectiveness); **fork choice** (`forkchoice_confirmed_tip`/
`_heaviest_tip`/`_tracked_slots`/`_threshold_stake`/`_heaviest_child_subtree_stake`/
`_unknown_epoch_votes_total` (votes credited zero stake — slot's epoch not in the
catalog, agave-parity drop),
`replay_gate_waiting`,
`replay_frontier_stall_seconds`); **replay**
(`replay_executed_frontier`, `_buffered_slots`, `_parent_stall`, `_lag_slots`,
`_harvest_window_buffered`, `_first_gap_above_frontier`, `_slots_per_sec`,
`_slots_total`, `_completed_seen_total`, catch-up `catchup_*`
gauges; throughput `_svm_load_ns_total` + `_critical_path_dag_ns_total` →
`load_fraction`/entry-DAG ceiling, `_execute_svm_ns_total / _execute_ns_total` →
realized parallelism, `_feed_dispatch_ns_total` → the residual feed-thread-serial
fraction after handler-side commit, and retained `_prepare_slot_ns_total`,
`_dag_calc_ns_total`, and `_harvest_votes_ns_total` timings); **tip proxy**
(`tip_slot`, `tip_recent_voters`,
`tip_support_voters`, `tip_support_stake_fraction`,
`tip_slots_per_sec`); **verified vote listener** (`votelistener_{drained,
sigverify_failed,parse_failed,unauthorized,unsupported_epoch,applied,
out_of_window,heartbeat}_total`); replay frontiers
(`replay_executed_frontier`, `_oracle_reconciled_frontier` = highest exact-match
slot, NOT contiguous coverage); **bank hash**
(`bankhash_computed_total`, `_reconciled_total`, `_matched_total`, `_mismatched_total`
must stay 0 — emitted AT reconciliation time so a fatal mismatch is scrapeable
on the terminal state, `_computed_unreconciled_total`, `_oldest_unreconciled_slot`,
`_cluster_only_total`, `_pending`, `_cluster_disagreements_total`);
**fatal flag** (`bm_fatal{reason}`
set to 1 the moment the feed declares a fatal halt; the feed also force-flushes
all counters on every exit path); **overlay** (`overlay_hot_accounts`,
`_flush_backlog`, `_slots_committed_total`, read-path `_get_hot/_get_base_total` +
`_base_cache_hit/_miss/_evicts/_seed_total` (`_seed` = flushed accounts handed to the
read cache during the warm hand-off), delta tier `_delta_segments` +
`_delta_alive_bytes` + `_delta_capacity_bytes` + bounded-delta health
`_delta_occupied_slot_bytes`/`_delta_allocations_total`/
`_delta_reused_allocations_total` + `flush_commit_ns_total`
+ `bm_store_disk_available_bytes` + WS1 `bm_replay_vote_timestamp_ns_total`).

Do not treat these slot gauges as one synchronized ladder. `bm_ingest_live_tip_slot`
is the raw received-shred edge; `bm_tip_slot` is the gossip-vote proxy;
`bm_forkchoice_{confirmed,heaviest}_tip` describe gate state; and the replay
frontiers describe execution and the highest exact-match slot. The
oracle-reconciled gauge can advance over pending or explicitly aged-out gaps; it
is not a contiguous verification frontier.
`bm_replay_lag_slots` is measured against `bm_tip_slot`. Their producers flush at
different cadences, so subtracting asynchronously scraped gauges does not yield an
aligned latency measurement. The 100 ms polling and idle-recheck cadence removes
avoidable sampler/wakeup delay, not intrinsic vote propagation or confirmation
depth.

Deliberately **out of scope**: account-state verification and any external-RPC
definition of tip/lag/ETA. `bm` makes **zero RPC calls** — the spool bootstrap
builds its leader schedule from the manifest captured mid-stream and takes its
live tip from the gossip vote-tip proxy.

## Workspace layout

```
bin/
  bm/                  Single substrate binary, thread-based (no tokio). See "Runtime phases".
    src/main.rs          Five lifecycle phases; bootstrap extract/index/open, gossip, tip, and spool lanes overlap.
    src/cli.rs           CliArgs (clap): Gossip/Snapshot/TVU/Spool/Observability. Defaults ~/.blockmachine/{snapshots,ledger}, repair ON.
    src/leaders.rs       build_from_epoch_stakes: vote-keyed LeaderSchedule from the manifest's frozen stakes.
    src/tip.rs           Gossip-vote tip proxy (no RPC): independently drains CRDS through its own cursor every
                         100 ms, anchors the spool prefilter from manifest capture, and is adopted by phase 5.
    src/vote_listener.rs Phase-5 async listener with its own CRDS cursor: 100 ms drain, legacy-transaction sanitize,
                         exact 1-2 required signatures, one vote instruction, full sigverify, frozen-context +
                         authorized-signer + `(root, root+128]` gates → ForkChoice; rejects are counted.
    src/metrics.rs       bm-binary metric names + the coarse bm_phase gauge.
                       (The snapshot-free shred-probe / fork-probe diagnostics were deleted with lib/rpc —
                       zero-RPC line; the old store-lt-check rocksdb-layout diagnostic was retired earlier.)
lib/
  gossip/              Thin wrapper around solana_gossip ClusterInfo + GossipService.
  metrics/             Metrics backend for the `metrics` facade (NO tokio): atomic-registry Recorder + std-only
                       /metrics HTTP responder. NOT metrics-exporter-prometheus (it drags in hyper+tokio).
  snapshot/            Snapshot discover → fetch → unpack into the bm-store base. bm is the only consumer.
    src/fetch.rs         Peer-ranked single-source HTTP download, STREAMED straight into extract (no archive on
                         disk) via fetch_and_unpack — decode/land/scatter overlap the download. WatchdogReader
                         enforces the kbps floor mid-stream; on stall/decode failure the partial extract is wiped
                         and the next-fastest peer retried from byte 0 (RPC peers don't honour Range, same-path
                         peers serve different files, and nothing lands to resume from anyway).
    src/av.rs/merge.rs   av.rs: LAND each append-vec verbatim to <db>/accounts/<slot>.<id> + scatter 72-byte slim
                         Rows (pubkey → av_id, offset, slot — NO account-data copy) across 256 shards by pubkey[0].
                         merge.rs: per-shard sort+dedup (max-slot wins) → write the base .idx shard index (no SST).
    src/manifest.rs      extract_manifest_blob: pull the snapshot manifest out of the tar → persisted <db>/manifest.bin;
                         preserves HardForks (slot + registration count) for LastRestartSlot + bank-hash mixing.
                         NOTE: the download + manifest are TRUSTED, not cryptographically verified (audit P0-5).
    src/discover.rs      Gossip-peer snapshot discovery (parallel probe pools) → ranked (full, incremental) candidates.
    src/unpack.rs        Shared tar-walk extract pipeline (streaming AND local-archive paths feed it).
                         Mid-stream manifest hook: the full's bank manifest (early in the tar) is handed
                         to main the moment it's captured, so the spool bootstraps while the download runs.
                         NOTE: discards the snapshot status cache, so replay starts without duplicate-tx
                         protection (audit P0-3).
  store/               Persistent mmap account store: immutable snapshot append-vec base + bounded slab/free-list delta.
                       NO rocksdb. Public API (open/get/bank_slot/commit_slot/checkpoint) preserved across the swap.
    src/base.rs          Immutable base: AVs mmap'd at open + 256 sorted .idx shard files (48-byte IndexEntry) +
                         checksummed sparse .jump sidecars (avoid the cold reopen's full index stride-scan); reads
                         bisect a shard then slice the mmap. Lock-free.
    src/appendvec.rs     agave append-vec record parser (StoredMeta + AccountMeta + data, 136-byte overhead).
    src/delta.rs         Bounded slab/free-list delta: class-homogeneous mmap'd segments (single-writer/many-reader),
                         sharded RwLock index (Live | Tomb). A reader holds its shard read lock through the owned record
                         copy, so the writer can recycle the old slot immediately after repointing; drained segments
                         unlink (Arc-guarded). The disk-runway guard (statvfs + Linux fallocate) fails loud before mmap
                         can SIGBUS; free-lists rebuild on clean restore and are not serialized.
    src/store.rs         Facade: get = delta→base; one ordered canonical writer; inner store flock plus an outer
                         snapshot-lifecycle lock. Schema v10 streams one checksummed fixed-header state file only after
                         controlled shutdown has stopped replay and drained slot writes; a tiny sentinel prevents a lost
                         state file from looking pristine. Read-only startup leaves a clean checkpoint reusable; the first
                         canonical mutation fsyncs dirty before changing delta state. Dirty, mismatched, interrupted, or
                         old-schema stores are never resumed and force a fresh network snapshot.
    src/encode.rs        Lean bm delta record (64-byte header incl. modification slot + data, NO legacy AccountHash / write_version).
  shred/               TVU substrate + repair + bounded RAM-only frontier cache. bm_shred::spawn(...) → (ShredStage, Receiver<WindowWake>).
    src/socket.rs        bind_tvu: multi-bind UDP (SO_REUSEPORT, one socket per receiver thread).
    src/receiver.rs      solana_streamer receiver bridge: 1 ms coalesce → bounded EvictingSender (drop-oldest).
    src/prefilter.rs     Port of agave ShredFetchStage::modify_packets. agave 4.1 sealed should_discard_shred behind
                         a Bank-coupled ShredFilterContext (+ pub(super) ShredFetchStats fields), so bm reproduces the
                         reachable subset (version + (root,max_slot] slot window) via public layout getters; the deferred
                         structural checks are non-hash and covered downstream (docs/design/agave-4.1-migration.md).
    src/sigverify.rs     Rayon pool + LRU cache + shared SlotPubkeys; solana_ledger::sigverify_shreds per batch.
    src/decode.rs        The SINGLE cache inserter and sole WindowWake sender: turbine-verified packets +
                          repair-verified generation-bearing envelopes (bounded repair->decode hand-off) → ShredWindow admission.
                          Repair generations are revalidated immediately before admission; stale responses drop.
                          An unexpected sender disconnect while replay runs is fatal; full stage supervision remains P0-9.
    src/window.rs        ShredWindow — hard-capacity RAM-only frontier cache
                          (docs/design/bounded-frontier-shred-cache.md). It keeps one coherent MR/CMR FEC candidate,
                          derives readiness authoritatively from generation-checked state, uses bounded leases for
                          take/harvest, and evicts farthest noncritical FEC/slot state without writing replay shreds
                          to disk. Observed valid identity conflicts revoke readiness and fail closed if selected.
                          The 2-GiB/1,024-slot defaults are experimental pending host A/B.
    src/repair.rs        UDP repair (single bmRepair thread). repair_targets = 52%-latch-chain-first (via fork
                          choice; P0-2 caveat). Budget SCALES with the verified-peer pool; each missing shred fanned to
                          REQUEST_REDUNDANCY peers (first wins). Repair consumes the revisioned eviction journal,
                          invalidates matching generation-tagged requests/cooldowns, resets local belief on journal
                          overrun, and forwards verified responses to decode over a bounded channel. Urgent fill and
                          persistent widening discovery have separate quotas. Bounded orphan ancestry remains
                          deferred/open because the legacy response seam accepts shred payloads only. Single
                         ::steady_state config, coexists with replay. (No bootstrap-phase repair: the [S, tip]
                         interior is un-repairable during the download — docs/design/continuous-spool-to-tip.md.)
    src/fork_choice.rs   ForkChoice — slot-keyed HeaviestSubtreeForkChoice minus Tower. Commit GATE is a monotone
                         latch: a child confirms once its stake_voted_subtree crosses 52% (child's OR any
                         descendant's). A prior exact-slot (slot,hash) 52% tally WEDGED mainnet (newest votes
                         spread across adjacent slots) — see docs/design/vote-driven-fork-choice.md. Shared
                         Arc<Mutex<>> between the feed and repair (here to avoid a dep cycle).
    src/vote_tally.rs    threshold_stake (52% DUPLICATE_THRESHOLD) + SlotConfirm (agave VoteStakeTracker), shared
                         by fork_choice's gate AND bm_replay::oracle. Cutoff defined once here. NOTE: the two
                         consumers feed it differently-verified votes — fork choice gets a verified gossip
                         supplement but still counts raw, execution-unverified descendant-block harvest votes
                         (audit P0-2); the oracle counts only successfully executed replay votes.
  replay/              SVM replay over the snapshot store. Drives solana-svm directly (no litesvm). See "Replay fidelity".
    src/overlay.rs       OverlayStore — hot in-memory write buffer over the mmap base+delta + a bmReplayFlush worker.
                         get() reads hot-then-W2-cache-then-base; stage_commit queues a slot (zero-lamport write =
                         delete) and invalidates the read cache for each written pubkey.
    src/read_cache.rs    W2 base read cache — agave ReadOnlyAccountsCache port (sharded map + byte budget +
                         background sampled-LRU evictor). Keyed by pubkey, invalidated on write, re-seeded when
                         each successful flush removes the account from the hot map (the warm hand-off).
                         Serves Arc-clones, not re-deserializes. --read-cache-bytes (0 disables). 88% hit on mainnet.
    src/driver.rs        ReplayDriver — a solana-svm TransactionBatchProcessor (real active FeatureSet, NOT
                         all_enabled). execute_entry → load_and_execute; commit_group stages to overlay in entry
                         order + records each account's net post-state (the pre-slot parent comes from D1's
                         load-time capture — no commit-path store.get; non-SVM sysvar/fee/reward writes keep a
                         store.get fallback). mix_slot_delta folds the accounts-delta
                         lattice ONCE at freeze (W1, agave calculate_delta_lt_hash). prepare_slot synthesizes
                         sysvars (incl. write-on-change LastRestartSlot) + advances the processor's (slot,epoch)
                         via new_from (bpf-loader slot assert).
    src/sysvars.rs       SlotSysvars — per-slot Clock/SlotHashes/recent_blockhashes, mirroring agave prepare_for_block_execution.
    src/feed.rs          spawn_feed — consumes SlotComplete, buffers (slot→parent), commits ONLY the fork-choice
                          child released by the 52% latch. A bounded worker parses raw, execution-unverified
                          descendant votes (P0-2) and wakes the feed, whose 100 ms idle tick also observes the verified
                          gossip supplement; a bounded stats worker moves entry-DAG measurement off-wall. Both workers
                          retain automatic inline fallbacks on spawn failure, saturation, or disconnect. Cross-slot prep
                          and its selector are retired. A slot failure or unexpected live completion disconnect is FATAL.
                          replay_slot prepares/sanitizes the selected slot and executes only through the dataflow
                          scheduler. S1 (landed): spawns sig-verify + PoH
                         entry-hash chain (EntrySlice::verify) + verify_ticks (cumulative tick-height, handles
                         cluster-skipped slots) to OVERLAP execute, joined before freeze — fatal on failure.
                         After root advance, harvest dedup is retained only for slots still tracked by fork choice;
                         a disconnected slot pruned with its vote weight is re-harvested after repair relinks it.
    src/scheduler.rs     Scheduler — W4 continuous-dataflow executor, a faithful port of agave unified-scheduler-logic
                          (Fifo path) at entry granularity. It is the only executor. An entry-task runs the instant its last
                          conflicting predecessor commits (no level barriers). (On the wip-replay line, S2 moved commit
                          onto the handler threads — off the feed critical path; it was serial on the feed pre-S2.)
                          The residual feed-serial cost is bm_replay_feed_dispatch_ns_total.
    src/locks.rs         Account-lock conflict detection (ports agave try_lock_accounts to entry granularity; disjoint
                          writable sets → parallel, conflicting tasks commit in FIFO order). Feeds the dataflow scheduler;
                          critical_path_dag_ns remains the entry-DAG ceiling measurement. BSP levels and tx-DAG
                          measurement are retired.
    src/callback.rs      StoreCallback — TransactionProcessingCallback loading accounts from the overlay; also
                         precompile is_precompile/process_precompile gating. D1: inspect_account captures each
                         writable loaded account's pre-slot state first-seen-wins (verbatim agave
                         inspect_account_for_accounts_lt_hash, accounts_lt_hash.rs:284) — the lattice parent,
                         harvested into EntryExec so commit needs no parent store.get.
    src/alt.rs           StoreAddressLoader — resolves v0 ALT accounts; a missing ALT yields LookupTableAccountNotFound.
    src/bankhash.rs      Bank-hash byte-identical to agave 4.1.2: accounts lattice hash + hard-fork registration-count
                         mix when `(parent_slot, slot]` crosses a fork. One 2 KiB accumulator seeded from the manifest.
    src/fees.rs          Per-slot fee distribution + incinerator: legacy leader credit + 50% burn and the SIMD-0232
                         custom collector path (`deposit_to_collector` + exact owner/reserved/rent validation).
    src/features.rs      active_feature_set — reconstructs the real FeatureSet at the replay slot (not all_enabled).
    src/timestamp.rs     Stake-weighted timestamp estimate, ported verbatim from agave; feeds Clock.unix_timestamp.
    src/rewards.rs       E2 partitioned epoch rewards: points/redeem/commission split (incl. E2b delayed commission),
                         hash_rewards_into_partitions — verbatim agave reward math, driven by driver.rs advance_epoch.
    src/oracle.rs        Vote oracle — FREE bank-hash verification from replayed vote txs (no RPC). Stake-weighted
                         per (slot,hash); reconciles once a hash crosses 52% (mirrors VoteStakeTracker, not
                         first-vote-wins). Pending state is checkpointed; a mismatch is FATAL and blocks persistence.
    src/metrics.rs       Replay-pipeline metric names (feed frontier, vote oracle, overlay write path).
```

## Runtime phases (`bin/bm/src/main.rs`)

These are five lifecycle phases, not a straight-line worker pipeline. During
network bootstrap, extraction/index/store-open overlap the live gossip, tip-proxy,
and spool lanes; `stage_active{stage}` exposes that concurrency.

The `bm_phase` gauge tracks these (0 Idle → 9 Replay; the enum in
`lib/metrics/src/lib.rs` adds sub-phases — Extract/BaseIndex/StoreOpen/InitReplay/Handoff).

1. **Snapshot acquisition.** Probe `<ledger_dir>/extracted/db/`; if `bank_slot != 0`,
   reuse the store. Else if a local `snapshot-*.tar.zst` pair exists, unpack it.
   Else (network fetch): `GossipTable::connect`, `wait_for_peers`, `discover`, then
   **parallel bootstrap** — `fetch_and_unpack` runs on its own thread, STREAMING
   the download straight into extract (no compressed archive on disk;
   decode/land/scatter overlap the download). The bank manifest is captured
   inline AND handed mid-stream to main (it sits before the accounts section in
   the tar, so it lands minutes in); main then keeps gossip ALIVE and
   `start_spool`s — the manifest's frozen epoch stakes supply the initial
   sigverify leader schedule (normally whole epochs N + N+1; phase 5 can later
   install generated N+2+ schedules) and the gossip
   vote-tip proxy independently drains CRDS every 100 ms and anchors the
   prefilter at its conservative monotone tip estimate (zero RPC; slots
   broadcast before the manifest lands join the post-hand-off repair gap; no
   bootstrap-phase repair — the `[S, tip]` interior is un-repairable during the
   download, see `docs/design/continuous-spool-to-tip.md`). End:
   `Arc<AccountsStore>`.
2. **Leader schedule.** Deserialize Clock + EpochSchedule; `build_leader_schedule`
   combines manifest-frozen contexts with restored generated epoch artifacts → a
   `SlotPubkeys` map (empty → fail fast). The manifest is MANDATORY and must stay
   alongside the store.
3. **Replay driver.** `OverlayStore::spawn` + `ReplayDriver::new` + `refresh_sysvar_cache`.
   Seed is RESUME (persisted checkpoint), PRISTINE (fresh manifest seed), or fail-fast.
4. **Hand-off / re-connect.** Spool path: retire the spool window slider,
   harvest the spool **seed** for the feed, hand the warm gossip + shred stage +
   window + the RUNNING gossip tip proxy to phase 5.
   Reuse/local-archive path: re-join gossip and `bm_shred::spawn`.
5. **Replay + steady-state repair.** `set_root(bank_slot)`; the feed then owns the
   forward prefilter window, tracking the live tip (`max_slot = tip + margin`) so
   turbine keeps spooling across `[frontier, tip]` and replay drains it from below
   (`docs/design/continuous-spool-to-tip.md`). Adopt the spool's tip proxy (or
   start one cold on the reuse path) + shared **fork
   choice** + `spawn_feed`. A separate asynchronous vote listener starts with its
   own CRDS cursor and applies only sanitized, fully signature-verified votes
   whose slot has a frozen catalog context and whose authorized voter signed,
   in `(root, root+128]`; rejected
   votes are counted. Because it can release the 52% gate between slot
   completions, an idle feed rechecks the gate every 100 ms. Raw descendant-block
   harvest remains the execution-unverified catch-up source (P0-2). If `--repair`,
   a `RepairConfig::steady_state` repair coexists. Block on ctrl-c or a
   replay/fatal halt; there is no automatic runtime watchdog, and none may be
    added without explicit operator authorization. On every controlled exit the
    feed stops between slots and returns typed checkpoint authorization only after
    queueing one resume checkpoint behind all sealed slot writes. Main publishes
    `state.bin` only with that authorization and a clean worker drain; fatal feed
    exits never authorize publication. Clean restart resumes that final slot. A
    crash, interrupted shutdown, bank-hash mismatch, or old schema forces a fresh
    network snapshot; `--fresh-snapshot` provides the same explicit operator path.
    There is no WAL or crash recovery.

## Replay fidelity

Replay executes each slot against synthesized per-slot sysvars (Clock / SlotHashes
/ recent_blockhashes) + the real frozen `epoch_total_stake` + the real active
`FeatureSet` reconstructed from the store's feature-gate accounts (not
`SVMFeatureSet::all_enabled`). `Clock.unix_timestamp` is the stake-weighted vote
estimate; the processor's effective-slot advances per-slot via `new_from`. The
**incremental lattice bank-hash** mixes each slot's modified accounts + fee
distribution + incinerator burn into a 2 KiB accumulator seeded from the manifest's
frozen `accounts_lt_hash`, including agave 4.1.2's hard-fork count mix. The `oracle`
cross-checks computed hashes for free against the hashes carried in replayed votes
and **halts on the first reconciled mismatch** (see Fidelity discipline).

bm independently verifies each block: the PoH entry-hash chain + tick structure
(`verify_ticks`, cumulative tick-height) alongside tx signatures, overlapping
execute (agave `confirm_slot_entries` parity — the S1 line).

**Known 1:1 gaps** are indexed in PROGRESS.md (Known-broken + Backlog), ranked
in the audit. Load-bearing for day-to-day replay work: exact oracle coverage is
explicitly bounded at 8192 slots (P0-1); fork choice has a verified gossip-vote
supplement but still counts raw, execution-unverified descendant votes (P0-2); the
status cache is absent — no `AlreadyProcessed`/lock/v1/cost checks (P0-3);
`limit_to_load_programs=false` is landed and host-exercised on `wip`;
block cost limits remain unported (F2 — unblocked in 4.1.1, non-hash). On
integrated `wip`, SVM callbacks use the real leader-schedule epoch stakes and
the epoch boundary is **guarded and N→N+1 live-proven**: the feed preflights the
selected produced child and crosses only when durable stake/cache/artifact state
and all supported Tower-era inputs are present. It writes `StakeHistory`, rotates all
stake consumers, generates N+2+, and reconstructs active rewards after restart.
Missing preflight state and the documented Alpenglow transition clean-halt
before the block is taken; publication,
integrity, and reward-reconstruction failures are fatal. Live 1004→1005 and
manifest-seeded 1006→1007 exact-matched on code now integrated in `wip`; P0-6
remains open for an exact post-`wip-oom` clean restart and
generated/restored-stakes 1007→1008 boundary. See
`docs/design/epoch-boundary-replay.md` and
PROGRESS.md P0-6.

The four agave-parity fixes that got the first slots bit-identical (each a real
divergence the oracle caught) — institutional knowledge, do not regress:

- **Blockhash-validity window** is the manifest's 151-entry `blockhash_queue`
  (`age <= MAX_PROCESSING_AGE`), NOT the deprecated 150-entry `recent_blockhashes`
  sysvar (which drops the oldest valid hash).
- **Precompiles must be recognized + verified in the SVM callback** (`callback.rs`);
  an empty `InvokeContextCallback` turns every Ed25519/Secp256k1/Secp256r1 tx into
  a fees-only failure.
- **SVM `TransactionProcessingConfig`** uses Agave replay's
  `limit_to_load_programs=false`; `true` is the banking/scheduler path.
- **Builtin gating uses the full agave `FeatureSet`** (not `SVMFeatureSet`), so
  feature-gated builtins (e.g. `ZkTokenProof`) register exactly as on-cluster.

Replay follows **vote-driven confirmation-gated fork choice**: it commits a child
of the frontier only once bm's vote inputs cross the 52% `DUPLICATE_THRESHOLD`
latch. This is bm's duplicate-confirmed selection, not Solana `confirmed`; the
verified gossip supplement does not close P0-2 while raw, execution-unverified
descendant harvest remains. There is no full commitment ladder yet.

## Fidelity discipline (non-negotiable)

Protocol-touching code reproduces pinned agave constants, ordering, layout, side
effects, and failure semantics exactly, feeds only real protocol values, and
fails loud rather than guessing or skipping. The reference's deliberate
warn-and-continue cases are reproduced just as exactly as its aborts.

Current replay behavior is fatal on a reconciled bank-hash mismatch, a slot that
cannot replay, a missing required value such as an ALT, and an SVM panic. The
subsystem mechanisms and current known gaps remain described above and in
`PROGRESS.md`; this section remains as a stable discovery target for existing
links.

## Documentation map

Prose docs live under `docs/`:

- **`docs/architecture/`** — `replay-index.md` (SUPERSEDED — described a retired
  durable-index design; the current cache is `lib/shred/src/window.rs`, see
  `docs/design/bounded-frontier-shred-cache.md`).
- **`docs/design/`** — proposals + reasoning:
  `vote-driven-fork-choice.md` (the landed subtree-weight confirmation gate + why
  the exact-slot 52% tally wedged mainnet), `bm-accounts-store.md` (the landed mmap
  snapshot base + append delta that replaced the rocksdb store + the SST unpack),
   `bounded-slab-delta.md` (the landed slab/free-list delta + its reader-safety proof),
   `agave-parity-throughput.md` (the replay throughput record + the agave-faithful
   path to 5 slots/s — W1–W5 + hardware envelope), `multicore-replay.md`,
   `resumable-replay-checkpoint.md`, `fast-catchup-bootstrap.md` (parallel-bootstrap
   spool), `continuous-spool-to-tip.md` (spool turbine to the tip, no bootstrap
   repair), `bounded-frontier-shred-cache.md` (current RAM-only cache mechanism
   and open F5 acceptance), `frontier-anchored-shred-ring.md` (historical LANDED `70fbede`: RAM-resident
   near-frontier shred ring + disk prefetch-overflow + repair aligned to the working
    set — fixed the 2026-07-04 shred-window death-spiral so replay never starves,
    validated by the 2026-07-05 soak), `wip-replay-execute-path.md` (S1–S5
    execute-path history plus the current retirement of cross-slot prep and BSP),
    `replay-seal-throughput.md` (the 2026-07-14 T-line measurements and the
    current retained dataflow/harvest/DAG runtime; tx-DAG and prep measurements
    are historical and their runtime paths are retired), `agave-4.1-migration.md`
    (the landed 4.1.1 migration + fork runbook),
    `epoch-boundary-replay.md` (the E0–E4 epoch line; the guarded code integrated
    in `wip` now implements `StakeHistory`, shared stake consumers, N+2+
    generation, and restart restoration; 1004→1005 and manifest-seeded
    1006→1007 exact-matched live while post-`wip-oom` generated/restored
    1007→1008 remains; carries the historical 2026-07-22 `wip-epoch` full
    feature-gate-support plan — remove every feature exit gate except the
    documented Alpenglow exception),
   `bm-stream-egress.md` (the
    confirmed-state gRPC egress — its `bm.stream.v1` surface is SUPERSEDED by a future
    `wip-yellowstone` line's Yellowstone-surface design, which inherits the
    tap/transport mechanisms; no wire/protobuf crate remains in the core
    workspace, and the retired `wip-wire` implementation survives at the local
    tag `archive/wip-wire`),
   `reception-probe.md` (the retired `shred-probe` diagnostic — binary deleted
   on the zero-RPC line; the doc keeps the 2026-06-19 reception evidence).
- **`docs/reference/`** — external Solana/agave background (not bm-specific):
  `agave-memory.md`, `poh.md`, `turbine-repair.md`.
- **`docs/reports/`** — immutable evidence (corrections are prepend-only
  banners), indexed newest-first in **`changelog.md`**. Two are load-bearing for
  every session: `2026-07-13-full-implementation-audit.md` (**the authoritative
  baseline gap register**: 10 original confirmed P0 findings, the doc-truth
  ledger, test gaps, backlog seed, and promotion gates; current dispositions live
  in PROGRESS.md) and `2026-07-13-core-before-epoch-plan.md` (the
  `wip-core` stabilization plan + the 1000→1001 boundary `StakeHistory` RCA).
  The current replay-seal rebase/fix evidence is
  `2026-07-14-replay-seal-core-rebase-audit.md`.

Before re-implementing any pipeline stage, **read the agave source first**. The
sole local agave checkout is `/Users/aniket/Projects/Solana/agave` (a full tree,
incl. `unified-scheduler-logic`/`-pool`, `svm`, `accounts-db`, `runtime`) on fork
branch `bm-4.1.2-shred-exports` @ `f64e58c039` (upstream `v4.1.2` plus the
Bank-free shred protocol toolkit), tracking `bm-fork`. The crates bm actually
builds come from that same `BlockMachineHQ/agave` fork branch — see
`docs/design/agave-4.1-migration.md`. (The old standalone pipeline-map documents
`gossip_to_accounts_pipeline.md` / `shred_ingestion_pipeline.md` are no longer on
disk — 2026-07-09 audit; restore them or rely on the source + `docs/reference/`.)

## "Verify before changing" rules

The project-specific constraints below explain the current dependency mechanism:

- Don't add `litesvm` — it pulls a full 3.1.14 stack that reintroduces the dual
  stack the workspace consolidated to `=4.1.2`. `lib/replay` drives
  `solana-svm` directly; extend that.
- Don't add a `solana-*` / `agave-*` crate at a version that duplicates an
  already-resolved version. Run `cargo tree -d` first; the per-crate pin reasoning
  in `Cargo.toml` is source-of-truth. NOTE the SDK crates (solana-pubkey, -account,
  …) are pinned to the versions the `solana-svm 4.1.2` boundary uses, so bm's types
  unify across the SVM boundary — don't bump them independently.
- Don't drop the `[patch.crates-io]` agave-fork block. agave 4.1 sealed the shred
  pipeline behind `Arc<Bank>` (both `should_discard_shred` and FEC `recover` became
  Bank-coupled; internals `pub(super)`). bm has no Bank, so the whole agave 4.1.2
  stack (75 crates) is built from the `BlockMachineHQ/agave` fork branch
  `bm-4.1.2-shred-exports`, which exposes the compact Bank-free parsing,
  FEC-identity/chaining, duplicate-comparison, and validated-recovery toolkit used
  by the RAM-only cache. Rebase that additive fork change forward per 4.1.x and
  bump the `rev` (runbook in `docs/design/agave-4.1-migration.md`).
- Don't bump `rocksdb` off `=0.24.0` — bm-store no longer uses rocksdb (it's the
  mmap base+delta now), but rocksdb still arrives **transitively** via solana-ledger
  4.1.2, and `links = "rocksdb"` forbids a second version. The workspace pin
  stays to hold that single transitive resolution.
- Don't add serving, protobuf codegen, or an async runtime back to the core
  workspace; build the future Yellowstone product surface on its own feature
  branch.
