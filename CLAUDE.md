# BlockMachine — `bm` substrate prototype

A Rust workspace prototype that downloads a Solana snapshot into a persistent
mmap'd `AccountsStore` (an immutable snapshot append-vec **base** + a bounded
slab/free-list **delta**, replacing the old rocksdb store — see
`docs/design/bm-accounts-store.md` and `docs/design/bounded-slab-delta.md`),
builds the leader schedule from the manifest's frozen epoch stakes, ingests shreds
(gossip → receive → prefilter → sigverify → FEC decode → resident shred ring), pulls the
chain forward with UDP **repair**, and **replays** the resulting blocks through
`solana-svm` — all in one process.

The primary binary is `bm`. A second, observe-only binary `shred-probe` is a
snapshot-free TVU shred-reception diagnostic (no replay).

This is **not a validator**: no voting, no turbine retransmit, no RocksDB
blockstore (the in-tree rocksdb is for accounts, not shreds), no snapshot
production. It IS a **confirmed-commitment linear replayer**: vote-driven
confirmation-gated fork choice (a slot-keyed `HeaviestSubtreeForkChoice` minus
Tower, `lib/shred/src/fork_choice.rs`) commits only the cluster-confirmed
canonical chain ("confirmed" = bm's 52% duplicate-confirmation latch, not Solana's
~2/3 `confirmed` level). The incremental lattice bank-hash has **landed** (per-slot
bank hash from the accounts lattice + fee distribution + the real active `FeatureSet`,
cross-checked for free by the vote oracle) and is **validated against mainnet
host runs** with zero bank-hash mismatches **among oracle-reconciled slots** —
coverage is not total: slots can seal before reconciliation and computed-only
hashes are pruned silently (P0-1 in
`docs/reports/2026-07-13-full-implementation-audit.md`, the authoritative gap
register every fidelity/durability claim in this doc is qualified against). A snapshot
**manifest is mandatory** (frozen epoch stakes + bank-hash seed) — no fallback
mode.

Also landed (see `docs/design/agave-parity-throughput.md`): **resumable replay**
(~9 s restart from a lattice checkpoint vs ~17 min re-extract), **dependency-level
parallel replay** (execute parallelism ~2× → ~3.5×, near the ~4× hot-account-chain
ceiling), **repair decoupling** (pool-scaled budget + probe-first discovery +
request redundancy), and **W1+W2 of the agave-parity throughput
plan** — lattice-once-at-freeze (`calculate_delta_lt_hash` port) + a base read
cache (`ReadOnlyAccountsCache` port, `lib/replay/src/read_cache.rs`). The read
cache was decisive: account loads were **87% of SVM execute time**, and an 88%-hit
cache cut that to ~22% and lifted replay **~0.8 → ~3.45 slots/s** (host-measured,
12 cores), all with `mismatched=0`.

At ~3.45 slots/s replay runs **above** the cluster's ~2.5/s production rate and
**closes** a cold-start gap. On 2026-06-29 a fresh **Jito cold-start reached and HELD
`replay_lag_slots = 0`** at the tip (zero mismatches, replay ~2.5 pacing cluster
~2.4) — the first time the Jito path closed the gap
(`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`). The catch-up
**plumbing** is robust: repair takes over from the spool seed cleanly and the
frontier advances past it without the hard stall the 2026-06-20 soak hit. The shred
window is now a **frontier-anchored RAM-resident ring** (landed `70fbede`,
`docs/design/frontier-anchored-shred-ring.md`) that never disk-spills at the
frontier — the 2026-07-05 soak validated it under a 7.8k-slot lag excursion + a
repair-only ~103k-slot catch-up after the Jito proxy crashed mid-run
(`window_bytes=0`, `prefetch_faults=0`, `mismatched=0`; repair-only held the confirmed
tip). The **W4 continuous-dataflow unified scheduler is landed and default-on**
(`a96553d`, `REPLAY_SCHEDULER=bsp` keeps the old level-barrier path for A/B). The
**wip-replay execute-path line (S1+S2+S3+S5+F3) has now LANDED and soaked**
(`docs/design/wip-replay-execute-path.md`, `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`):
**S1** moved sig-verify off the serial prefix and added the previously-absent PoH
entry-hash chain + `verify_ticks` (the 125 ms/slot `sanitize_verify` prefix collapsed
to ~10–40 ms), and **S2** moved commit onto the handler threads (off the feed critical
path). A ~19 h / **170 k-slot live-mainnet soak held `lag=0` at the tip with
`mismatched=0`**, and transient tx spikes were absorbed with bounded ~70-slot wobbles
(vs a prior 7.8 k-slot excursion). **D1 then removed the commit path's parent reads**
(`6e3a901` — implemented + unit-tested, NOT yet separately host-soaked at current
head): each writable account's pre-slot state is captured at SVM
load via the agave `inspect_account` port, deleting the per-write parent `store.get`
(~13% of all store reads) — salvaged from the retired `wip-replay-optimize` line. The
residual serial cost is the **~10–13% feed-dispatch loop**
(`bm_replay_feed_dispatch_ns_total`, S5). **S4 cross-slot pipeline is designed but
deferred**: the next target is `wip-core`, a stabilization branch that soaks the
plain confirmed replay substrate and every landed replay/storage/repair optimization
before more feature work. Epoch-boundary code can now reach and attempt boundary
execution (E0–E2 landed: swappable per-epoch `EpochContext`, cross-boundary shred
ingest + `advance_epoch`, partitioned rewards incl. the E2b prior-epoch commission
snapshot), but the first boundary slot whose bank hash was computed exposed a real
gap: BM missed Agave's `StakeHistory` sysvar write at the 1000→1001 boundary. That
fatal mismatch was correct fail-loud behavior and is `wip-epoch` scope, not
`wip-core` scope.

Bootstrap is a **pure-pipe streaming extract** — the `.tar.zst` never lands on disk
(decode/land/scatter overlap the download, ~20 min off acquisition) — and it
**re-resolves the freshest incremental after the full extracts** (dodges the
discovery-incremental 404 + lands replay near tip; see "Runtime phases" + the
2026-06-29 report). Cold-start-to-live ≈ **~40 min** from a wiped disk. There is no
gRPC server on the core baseline today; the Yellowstone proto types still compile via
`lib/wire`, but nothing serves them from `wip-core`. The serving layer is a later
product branch (`wip-yellowstone` / processed experiments): Yellowstone
`geyser.proto` egress over the `seal_slot` tap + a processed-commitment tip hybrid
(note: seal precedes oracle reconciliation today — audit P0-1 — so the tap is NOT
oracle-verified until that is fixed). Do not mix it into core replay stabilization.

## Branch structure

Core-first branch model, promotion flows left→right as work hardens:

- **`main`** — **tested + soaked.** Only merges that have survived a long host soak
  on `wip` land here. This is the trustworthy baseline.
- **`wip`** — **the integration baseline.** It contains the 4.1.1 replay baseline,
  E0–E2 epoch attempts, S1/S2/D1, and the 2026-07-09 optimization batches. It is not
  automatically the next promotion candidate.
- **`wip-core`** — **the next stabilization target.** Cut from `wip`, excluding new
  epoch implementation and Yellowstone/product code. It must prove fresh cold start,
  catch-up, tip hold, repair-only recovery, clean resume, and all landed plain-replay
  optimizations with `mismatched=0`. The epoch boundary is a known unsupported edge in
  core and must be explicit/safe, not silently treated as success.
- **`wip-<feature>`** — **implementation + design-in-progress** for one feature
  line. After `wip-core` soaks, branch **`wip-epoch`** for `StakeHistory`/E3/E4 or
  **`wip-yellowstone`** for serving. Retired examples: `wip-storage`, `wip-wire`,
  `wip-replay-optimize`. Carries the design doc under `docs/design/` and the code
  until it's ready to merge into `wip`. Deleted once fully merged (or, if
  superseded, once anything worth salvaging has been — `wip-wire`'s unmerged
  lib/stream + seal_slot-tap code survives at the local tag `archive/wip-wire`).

The agave `4.0.0-beta.7` → `4.1.1` migration has **LANDED on `wip`** (host-soaked,
`mismatched=0`). It carries its own agave fork (`BlockMachineHQ/agave` @
`bm-4.1-shred-exports`) to re-expose the FEC `recover` 4.1 sealed behind `Bank`; the
whole 4.1.1 stack builds from that fork via `[patch.crates-io]`. A ~20.5 h Jito
cold-start soak held `lag=0` at the tip with `mismatched=0` across 178 k slots
(`docs/reports/2026-07-09-agave-4.1-jito-soak.md`), so every "byte-identical to agave
4.1.1" claim in this doc is now the running baseline (scope caveat: `mismatched=0`
covers oracle-reconciled slots — audit P0-1). See
`docs/design/agave-4.1-migration.md`. (`main` stays at beta.7 until this `wip` state
soaks further and is promoted.)

On top of that 4.1.1 baseline, the **epoch-boundary line (E0–E2) has LANDED on `wip`**
(the `wip-replay-epoch` line was rebased onto 4.1.1 as `wip-replay-epoch-41`, promoted
by fast-forward, and its lineage branches — `wip-replay-4.1`, `wip-replay-epoch`,
`wip-replay-epoch-41` — deleted). It adds a swappable per-epoch `EpochContext`,
cross-boundary shred ingest + `advance_epoch`, and the partitioned-reward machinery.
Replay stays bit-faithful **within** an epoch; at a boundary needing an unported reward
feature gate it **halts loud** (not diverges). **No epoch-boundary bank hash has ever
matched**: the live 998→999 run validated E1 (cross-boundary ingest) only — it halted
at the then-unported E2b guard before computing any epoch-999 hash — and the 1000→1001
attempt mismatched on the missing `StakeHistory` write (audit P0-6). **E2b
(`delay_commission_updates`, active
at epoch 999+) is PORTED** (`a429527`: the prior-epoch commission snapshot feeding the
reward split, agave `calculation.rs:487-501`) but **not yet soak-validated** across a
999+ boundary; the guard now halts only if the manifest lacks epoch stakes for the
rewarded epoch. The remaining unported reward gate is
`stake_minimum_delegation_for_rewards` (guarded fail-loud in `driver.rs`). The later
1000→1001 boundary attempt was the first boundary slot whose bank hash was computed;
it halted because the `StakeHistory` sysvar write was missing. Treat this as known
`wip-epoch` work. `wip-core` should not claim multi-epoch replay. See
`docs/design/epoch-boundary-replay.md`.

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

## Running on the remote host (`ssh snapshot`)

`bm` runs on a remote box reachable as `ssh snapshot` — a Nuremberg server
(public IP `152.53.86.48`), Debian, **fish** shell. Advertise gossip on port
`8001`, i.e. `GOSSIP_HOST=152.53.86.48:8001`.

**ALWAYS run every remote process inside a named `tmux` session** (never a bare
background job). The operator watches live via `tmux attach -t <name>`, and only
the persistent tmux server's children survive an SSH disconnect — a plain
`nohup`/`setsid` daemon started over SSH gets reaped by systemd-logind
`KillUserProcesses` the moment the launching connection closes. Work around these
quirks, don't fight them:

- **`ssh snapshot '<cmd>'` runs `<cmd>` in fish, not bash.** Wrap every
  bash-syntax command: `ssh snapshot "bash -lc '<cmd>'"`. Bare `$`, `^`,
  `2>&1`, `grep -vE "^$"` etc. break under fish (`Expected a variable name…`).
- **Launch a persistent process with one clean detached session** and nothing
  else in the command:
  `ssh snapshot 'tmux new-session -d -s <name> "bash /tmp/<script>.sh"'`
  (the bare-fish form is fine here — `tmux new-session …` is valid fish).
- **Never put a bash redirect (`> log 2>&1`) in the tmux command string** —
  tmux runs the session command through **fish**, which chokes on it and the
  session dies instantly. Put any redirect *inside* the bash script, or read the
  pane with `tmux capture-pane -pt <name>`.
- **Check state in a SEPARATE ssh connection** (a fresh `ssh snapshot "bash -lc
  '...'"`), never in the launching command — a command that spawns a long-lived
  process can hold the SSH channel open and return no output.
- **`scp` launch scripts** rather than fighting nested ssh→bash→tmux→fish
  quoting: write `/tmp/start-*.sh` locally, `scp` them over, run via tmux.
- **Always run with quiet logs** — a no-consensus replay otherwise spews GBs of
  per-vote WARNs:

  ```sh
  env RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn \
    GOSSIP_HOST=152.53.86.48:8001 cargo run -p bm --release
  ```

### Jito ShredStream ingress (the `--ingress jito` path)

A Jito proxy at `/home/sol/shredstream-proxy/target/release/jito-shredstream-proxy`
forwards raw mainnet shreds to **`127.0.0.1:8001`**. Run it (in its own tmux
session) and point a consumer at the loopback:

- `bm --ingress jito --jito-bind 127.0.0.1:8001` binds that loopback port and
  does **not** advertise TVU; gossip stays up for repair peers + `shred_version`.
- **Because the proxy uses `8001`, gossip must use a different port**:
  `GOSSIP_HOST=152.53.86.48:8002`.
- `bin/fork-probe` consumes the same loopback stream for fast fork-choice R&D.

## Observability

`bm` exposes a Prometheus pull endpoint at `--metrics-bind` (env `BM_METRICS_BIND`,
default `0.0.0.0:9100`, path `/metrics`), served by the `bm-metrics` crate — a
hand-rolled `metrics`-facade `Recorder` over an atomic registry + a blocking
std-only HTTP responder (no hyper/tokio). The replay feed aggregates stats and
flushes `counter!`/`gauge!` at its periodic-log cadence; shred-pipeline stages
increment **pre-registered** handles per event (a plain atomic add — no per-event
registry lookups). Cumulative counters increment the per-interval delta, so
rate/throughput are PromQL-derived (`rate(bm_replay_slots_total)`).

The gossip-native **tip proxy** reads vote txs already in the in-process CRDS
table, stake-weights them by frozen epoch stakes, and emits a monotone frontier
estimate — no RPC, no polling.

Metric families (prefix `bm_`): **bootstrap** (`phase` 0-9 coarse scalar +
`stage_active{stage}` per-lane flags so concurrent stages — spool/gossip overlap
extract→base-index→store-open — show as parallel rows not one linearized value;
`download_pct`, `extract_bytes_total`/`extract_appendvecs_total`/`extract_accounts_total`
streaming-extract throughput, `base_accounts_kept`/`base_appendvecs`/`base_mmap_ms`,
`bank_slot`, `spool_seed_slots`); **ingest** (`prefilter_*`/`sigverify_*`/`decode_*`
counters, silent channel-drop `*_dropped_total`, channel-depth gauges, `*_heartbeat_total`);
**shred window (resident ring)** (`shred_window_bytes` disk-overflow bytes,
`shred_resident_bytes`, `shred_zone_h_resident_slots`,
`shred_promotions_total`/`shred_pending_promotions`, `shred_prefetch_faults_total`
must stay 0, `shred_window_recovered_total`,
`shred_window_incomplete_slots`/`_complete_slots`/`_span_slots`);
**repair** (`repair_*` effectiveness); **fork choice** (`forkchoice_confirmed_tip`/
`_heaviest_tip`/`_tracked_slots`/`_threshold_stake`/`_heaviest_child_subtree_stake`,
`replay_gate_waiting`,
`replay_frontier_stall_seconds`); **replay**
(`replay_current_slot`, `_buffered_slots`, `_parent_stall`, `_lag_slots`,
`_slots_per_sec`, `_slots_total`, `_completed_seen_total`, catch-up `catchup_*`
gauges; throughput `_svm_load_ns_total` + `_critical_path_dag_ns_total` →
`load_fraction`/`dag_ceiling`, + `_feed_dispatch_ns_total` → the residual
feed-thread-serial fraction after S2, the S4 target); **tip proxy** (`tip_slot`, `_support_stake_fraction`,
`tip_slots_per_sec`); **bank hash** (`bankhash_matched_total`, `_mismatched_total`
must stay 0, `_cluster_only_total`, `_pending`, `_cluster_disagreements_total` —
NOTE: a slot computed but never reconciled is counted nowhere, the audit P0-1
coverage gap); **overlay** (`overlay_hot_accounts`,
`_flush_backlog`, `_slots_committed_total`, read-path `_get_hot/_get_base_total` +
`_base_cache_hit/_miss/_evicts/_seed_total` (`_seed` = durable accounts handed to the
read cache on hot-map eviction — the warm hand-off), delta tier `_delta_segments` +
`_delta_alive_bytes` + `_delta_capacity_bytes` + bounded-delta health
`_delta_occupied_slot_bytes`/`_delta_pending_free_bytes`/`_delta_allocations_total`/
`_delta_reused_allocations_total`/`_delta_read_retries_total` + `flush_commit_ns_total`
+ `bm_store_disk_available_bytes` + WS1 `bm_replay_vote_timestamp_ns_total`).

Deliberately **out of scope**: account-state verification and any external-RPC
definition of tip/lag/ETA. The spool-phase `getSlotLeaders` bootstrap is the only
RPC, and it ends at hand-off.

## Workspace layout

```
bin/
  bm/                  Single substrate binary, thread-based (no tokio). See "Runtime phases".
    src/main.rs          The five phases: snapshot → leader schedule → driver → re-connect → ingest+replay+repair.
    src/cli.rs           CliArgs (clap): Gossip/Snapshot/TVU/Spool/Observability. Defaults ~/.blockmachine/{snapshots,ledger}, repair ON.
    src/leaders.rs       build_from_epoch_stakes: vote-keyed LeaderSchedule from the manifest's frozen stakes.
    src/tip.rs           Gossip-vote tip proxy (no RPC) for the replay lag/ETA gauges.
    src/metrics.rs       bm-binary metric names + the coarse bm_phase gauge.
  shred-probe/         Snapshot-free, observe-only TVU reception diagnostic (RPC leader schedule, stops before decode).
  fork-probe/          Snapshot-free, replay-free fork-choice diagnostic; runs the SAME bm_shred::fork_choice gate.
                       Ingests turbine OR the Jito loopback (--ingress jito). Fast fork-choice R&D vs live mainnet.
                       (The old store-lt-check rocksdb-layout diagnostic was retired with the rocksdb store.)

lib/
  gossip/              Thin wrapper around solana_gossip ClusterInfo + GossipService.
  rpc/                 Hand-rolled JSON-RPC (ureq, no tokio): getSlot + getSlotLeaders + reachability probe.
                       The only RPC bm takes, and only at bootstrap. tip_tracker.rs slides the prefilter window.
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
    src/manifest.rs      extract_manifest_blob: pull the snapshot manifest out of the tar → persisted <db>/manifest.bin.
                         NOTE: the download + manifest are TRUSTED, not cryptographically verified (audit P0-5).
    src/discover.rs      Gossip-peer snapshot discovery (parallel probe pools) → ranked (full, incremental) candidates.
    src/unpack.rs        Shared tar-walk extract pipeline (streaming AND local-archive paths feed it).
                         NOTE: discards the snapshot status cache, so replay starts without duplicate-tx
                         protection (audit P0-3).
  store/               Persistent mmap account store: immutable snapshot append-vec base + bounded slab/free-list delta.
                       NO rocksdb. Public API (open/get/bank_slot/commit_slot/checkpoint) preserved across the swap.
    src/base.rs          Immutable base: AVs mmap'd at open + 256 sorted .idx shard files (48-byte IndexEntry) +
                         in-RAM jump table; reads bisect a shard then slice the mmap. Lock-free.
    src/appendvec.rs     agave append-vec record parser (StoredMeta + AccountMeta + data, 136-byte overhead).
    src/delta.rs         Bounded slab/free-list delta: class-homogeneous mmap'd segments (single-writer/many-reader),
                         sharded RwLock index (Live | Tomb). Overwrites recycle a slot (free-list first) so capacity
                         plateaus toward the live set; reader safety is epoch-guarded (crossbeam-epoch) + an optimistic
                         Loc/generation re-check; drained segments unlink (Arc-guarded); disk-runway guard (statvfs +
                         Linux fallocate) fails loud before an mmap store can SIGBUS. snapshot/restore for Ctrl+C
                         persistence (free-lists rebuilt on restore, not serialized).
    src/store.rs         Facade: get = delta→base; commit_slot writes to the delta; persist_on_shutdown msyncs +
                         atomically writes one <db>/state.bin (bank_slot + checkpoint blobs + delta snapshot).
    src/encode.rs        Lean bm delta record (56-byte header + data, NO legacy AccountHash / write_version).
  wire/                Wire-boundary crate (NO tokio): Yellowstone protobuf types only, no runtime client/server.
  shred/               TVU substrate + repair + resident shred ring. bm_shred::spawn(...) → (ShredStage, Receiver<SlotComplete>).
    src/socket.rs        bind_tvu: multi-bind UDP (SO_REUSEPORT, one socket per receiver thread).
    src/receiver.rs      solana_streamer receiver bridge: 1 ms coalesce → bounded EvictingSender (drop-oldest).
    src/prefilter.rs     Port of agave ShredFetchStage::modify_packets. agave 4.1 sealed should_discard_shred behind
                         a Bank-coupled ShredFilterContext (+ pub(super) ShredFetchStats fields), so bm reproduces the
                         reachable subset (version + (root,max_slot] slot window) via public layout getters; the deferred
                         structural checks are non-hash and covered downstream (docs/design/agave-4.1-migration.md).
    src/sigverify.rs     Rayon pool + LRU cache + shared SlotPubkeys; solana_ledger::sigverify_shreds per batch.
    src/decode.rs        The SINGLE window inserter: turbine-verified packets + repair-verified payloads
                         (bounded repair->decode hand-off) → ShredWindow::insert_payload; sends SlotComplete.
    src/window.rs        ShredWindow — frontier-anchored RESIDENT RING (docs/design/frontier-anchored-shred-ring.md,
                         landed 70fbede). RAM working set [frontier, frontier+K] so take_slot never faults, an
                         incremental O(1) window index (no O(N)-under-lock scans), and disk as prefetch-OVERFLOW
                         only for the far-ahead spool lead. FEC: shreds grouped by fec_set_index; >= num_data →
                         solana_ledger::shred::recover (the public wrapper 4.1 removed, re-exposed by the agave fork —
                         docs/design/agave-4.1-migration.md). take_slot → deshred + decode Vec<Entry>; repair_targets
                         returns incomplete slots + frontier probe. This REPLACED the old disk-backed single-Mutex
                         window whose O(N) scans + page-cache eviction death-spiralled when replay lagged
                         (2026-07-04 RCA); the 2026-07-05 soak validated the ring (window_bytes=0, prefetch_faults=0,
                         mismatched=0 under a 7.8k-slot excursion + repair-only ~103k-slot catch-up).
    src/repair.rs        UDP repair (single bmRepair thread). repair_targets = confirmed-chain-first (via fork
                         choice). Budget SCALES with the verified-peer pool; each missing shred fanned to
                         REQUEST_REDUNDANCY peers (first wins). Verified responses are FORWARDED to decode
                         over a bounded channel (repair never touches the window mutex per shred; overflow
                         sheds + re-requests after cooldown — bm_repair_insert_dropped_total). Single
                         ::steady_state config, coexists with replay. (No bootstrap-phase repair: the [S, tip]
                         interior is un-repairable during the download — docs/design/continuous-spool-to-tip.md.)
    src/fork_choice.rs   ForkChoice — slot-keyed HeaviestSubtreeForkChoice minus Tower. Commit GATE is a monotone
                         latch: a child confirms once its stake_voted_subtree crosses 52% (child's OR any
                         descendant's). A prior exact-slot (slot,hash) 52% tally WEDGED mainnet (newest votes
                         spread across adjacent slots) — see docs/design/vote-driven-fork-choice.md. Shared
                         Arc<Mutex<>> between the feed and repair (here to avoid a dep cycle).
    src/vote_tally.rs    threshold_stake (52% DUPLICATE_THRESHOLD) + SlotConfirm (agave VoteStakeTracker), shared
                         by fork_choice's gate AND bm_replay::oracle. Cutoff defined once here. NOTE: the two
                         consumers feed it differently-verified votes — the fork-choice gate counts raw,
                         execution-unverified vote txs (audit P0-2); the oracle counts sig-verified replayed
                         votes (execution status still unchecked).
  replay/              SVM replay over the snapshot store. Drives solana-svm directly (no litesvm). See "Replay fidelity".
    src/overlay.rs       OverlayStore — hot in-memory write buffer over the mmap base+delta + a bmReplayFlush worker.
                         get() reads hot-then-W2-cache-then-base; stage_commit queues a slot (zero-lamport write =
                         delete) and invalidates the read cache for each written pubkey.
    src/read_cache.rs    W2 base read cache — agave ReadOnlyAccountsCache port (sharded map + byte budget +
                         background sampled-LRU evictor). Keyed by pubkey, invalidated on write, re-seeded on
                         hot-map eviction (the warm hand-off: durable == base, so no miss on the way back).
                         Serves Arc-clones, not re-deserializes. --read-cache-bytes (0 disables). 88% hit on mainnet.
    src/driver.rs        ReplayDriver — a solana-svm TransactionBatchProcessor (real active FeatureSet, NOT
                         all_enabled). execute_entry → load_and_execute; commit_group stages to overlay in entry
                         order + records each account's net post-state (the pre-slot parent comes from D1's
                         load-time capture — no commit-path store.get; non-SVM sysvar/fee/reward writes keep a
                         store.get fallback). mix_slot_delta folds the accounts-delta
                         lattice ONCE at freeze (W1, agave calculate_delta_lt_hash). prepare_slot synthesizes
                         sysvars + advances the processor's (slot,epoch) via new_from (bpf-loader slot assert).
    src/sysvars.rs       SlotSysvars — per-slot Clock/SlotHashes/recent_blockhashes, mirroring agave prepare_for_block_execution.
    src/feed.rs          spawn_feed — consumes SlotComplete, buffers (slot→parent), commits ONLY the fork-choice
                         confirmed child of the frontier (harvest_votes peeks descendant blocks; select_next gates
                         on the 52% latch). A slot that fails to replay is FATAL — see Fidelity discipline. replay_slot
                         hash/sanitizes ALL entries (serial prefix) then executes via the dataflow scheduler (default)
                         or the BSP level-barrier path (REPLAY_SCHEDULER=bsp). S1 (landed): spawns sig-verify + PoH
                         entry-hash chain (EntrySlice::verify) + verify_ticks (cumulative tick-height, handles
                         cluster-skipped slots) to OVERLAP execute, joined before freeze — fatal on failure.
    src/scheduler.rs     Scheduler — W4 continuous-dataflow executor, a faithful port of agave unified-scheduler-logic
                         (Fifo path) at entry granularity. Default-on. An entry-task runs the instant its last
                         conflicting predecessor commits (no level barriers). (On the wip-replay line, S2 moved commit
                         onto the handler threads — off the feed critical path; it was serial on the feed pre-S2.)
                         The residual feed-serial cost is bm_replay_feed_dispatch_ns_total (~10-13%, the S4 target).
    src/locks.rs         Account-lock conflict detection (ports agave try_lock_accounts to entry granularity; disjoint
                         writable sets → parallel, commit in order). Feeds BOTH the dataflow scheduler (contexts) and
                         the BSP path (schedule_levels); critical_path_dag_ns is the true-DAG ceiling measurement.
    src/callback.rs      StoreCallback — TransactionProcessingCallback loading accounts from the overlay; also
                         precompile is_precompile/process_precompile gating. D1: inspect_account captures each
                         writable loaded account's pre-slot state first-seen-wins (verbatim agave
                         inspect_account_for_accounts_lt_hash, accounts_lt_hash.rs:284) — the lattice parent,
                         harvested into EntryExec so commit needs no parent store.get.
    src/alt.rs           StoreAddressLoader — resolves v0 ALT accounts; a missing ALT yields LookupTableAccountNotFound.
    src/bankhash.rs      Bank-hash byte-identical to agave 4.1.1: the bank hash IS the accounts lattice hash
                         (no Merkle delta). One 2 KiB accumulator seeded from the manifest's accounts_lt_hash.
    src/fees.rs          Per-slot fee distribution + incinerator, byte-exact to 4.1.1 (leader credit + 50% burn).
                         NOTE: only the pre-SIMD-0232 path is ported — if custom_commission_collector is active in a
                         replayed epoch the deposit target changes and the oracle halts loud (docs/design/agave-4.1-migration.md).
    src/features.rs      active_feature_set — reconstructs the real FeatureSet at the replay slot (not all_enabled).
    src/timestamp.rs     Stake-weighted timestamp estimate, ported verbatim from agave; feeds Clock.unix_timestamp.
    src/rewards.rs       E2 partitioned epoch rewards: points/redeem/commission split (incl. E2b delayed commission),
                         hash_rewards_into_partitions — verbatim agave reward math, driven by driver.rs advance_epoch.
    src/oracle.rs        Vote oracle — FREE bank-hash verification from replayed vote txs (no RPC). Stake-weighted
                         per (slot,hash); reconciles once a hash crosses 52% (mirrors VoteStakeTracker, not
                         first-vote-wins). A reconciled mismatch is FATAL.
    src/metrics.rs       Replay-pipeline metric names (feed frontier, vote oracle, overlay write path).
```

## Runtime phases (`bin/bm/src/main.rs`)

The `bm_phase` gauge tracks these (0 Idle → 9 Replay; the enum in
`lib/metrics/src/lib.rs` adds sub-phases — Extract/BaseIndex/StoreOpen/InitReplay/Handoff).

1. **Snapshot acquisition.** Probe `<ledger_dir>/extracted/db/`; if `bank_slot != 0`,
   reuse the store. Else if a local `snapshot-*.tar.zst` pair exists, unpack it.
   Else (network fetch): `GossipTable::connect`, `wait_for_peers`, `discover`, then
   **parallel bootstrap** — keep gossip ALIVE and `start_spool` (spool the live
   turbine stream + FEC into the warm window *while the download runs*; no
   bootstrap-phase repair — the `[S, tip]` interior is un-repairable during the
   download, see `docs/design/continuous-spool-to-tip.md`), then `fetch_and_unpack` — STREAM the download
   straight into extract (no compressed archive on disk; decode/land/scatter
   overlap the download), capturing the bank manifest inline. End:
   `Arc<AccountsStore>`.
2. **Leader schedule.** Deserialize Clock + EpochSchedule; `build_leader_schedule`
   parses the manifest's frozen epoch stakes → a `SlotPubkeys` map (empty → fail
   fast). The manifest is MANDATORY and must stay alongside the store.
3. **Replay driver.** `OverlayStore::spawn` + `ReplayDriver::new` + `refresh_sysvar_cache`.
   Seed is RESUME (persisted checkpoint), PRISTINE (fresh manifest seed), or fail-fast.
4. **Hand-off / re-connect.** Spool path: retire the tip tracker, harvest the spool
   **seed** for the feed, hand the warm gossip + shred stage + window to phase 5.
   Reuse/local-archive path: re-join gossip and `bm_shred::spawn`.
5. **Replay + steady-state repair.** `set_root(bank_slot)`; the feed then owns the
   forward prefilter window, tracking the live tip (`max_slot = tip + margin`) so
   turbine keeps spooling across `[frontier, tip]` and replay drains it from below
   (`docs/design/continuous-spool-to-tip.md`). Start the tip proxy + shared **fork
   choice** + `spawn_feed`. If `--repair`, a
   `RepairConfig::steady_state` repair coexists. Block on ctrl-c / 24 h watchdog;
   on exit join the flush worker then `store.persist_on_shutdown()` (msync delta +
   atomic `state.bin`). Durability is **Ctrl+C-only** — after an unclean exit
   (`kill -9`, crash) the prior `state.bin` is UNSAFE to resume from (delta slot
   reuse/segment unlink invalidate it; `commit_slot` is not failure-atomic — audit
   P0-4); the safe fallback is a pristine open or re-extract. No per-slot durable
   checkpoint.

## Replay fidelity

Replay executes each slot against synthesized per-slot sysvars (Clock / SlotHashes
/ recent_blockhashes) + the real frozen `epoch_total_stake` + the real active
`FeatureSet` reconstructed from the store's feature-gate accounts (not
`SVMFeatureSet::all_enabled`). `Clock.unix_timestamp` is the stake-weighted vote
estimate; the processor's effective-slot advances per-slot via `new_from`. The
**incremental lattice bank-hash** mixes each slot's modified accounts + fee
distribution + incinerator burn into a 2 KiB accumulator seeded from the manifest's
frozen `accounts_lt_hash`, byte-identical to agave 4.1.1. The `oracle`
cross-checks computed hashes for free against the hashes carried in replayed votes
and **halts on the first reconciled mismatch** (see Fidelity discipline).

**1:1 fidelity — landed + remaining.** bm now verifies (**S1, landed**) the PoH
entry-hash chain + tick structure (`verify_ticks`, cumulative tick-height) alongside
tx signatures, overlapping execute (agave `confirm_slot_entries`). Remaining gaps:
(1) **no block cost-limit check** (`check_block_cost_limits`) — **deferred** (the
old "blocked: `loaded_accounts_data_size` is `pub(crate)`" rationale is obsolete —
the accessor is public in 4.1.1, audit §5; it's a non-hash gate that never fires on
honest data); and (2) **partial epoch-boundary handling (E0–E2 landed)** — a
swappable per-epoch `EpochContext` (`FeatureSet`/`epoch_stakes`/`rent`/leaders),
cross-boundary shred ingest + `advance_epoch`, and the partitioned-reward machinery
now cross a boundary rather than clean-halting on shred sigverify. Within an epoch
replay is bit-faithful; at a boundary that needs an **unported reward feature gate**
the reward calc **halts loud** (fail-loud guard) instead of diverging — still
`mismatched=0`, not a divergence. **E2b (`delay_commission_updates`) is ported**
(`a429527`, agave `calculation.rs:487-501`) but awaits a live 999+ boundary soak; the
remaining unported reward gate is `stake_minimum_delegation_for_rewards` (fail-loud
assert in `driver.rs`). The 1000→1001 run proved boundary hashing still needs the
Agave `StakeHistory` sysvar write (`Bank::update_stake_history`, fed by
`Stakes::calculate_activated_stake` / `activate_epoch`), plus a full boundary write
audit before retry. Full support (StakeHistory, E3 feature activation / E4
epoch-stake + leader-schedule recompute / rent) continues on the future `wip-epoch`
line; see `docs/design/epoch-boundary-replay.md`.

Fresh Agave 4.1 replay audit items — now CONFIRMED and ranked in
`docs/reports/2026-07-13-full-implementation-audit.md`: fork-choice
vote harvest counts raw, execution-unverified descendant vote txs (P0-2); the
status cache is absent and transaction prefilters lack parity with
`Bank::verify_transaction_with_serialized_message` +
check-stage duplicate/lock behavior (P0-3); replay config uses
`limit_to_load_programs: true` where Agave replay uses `false` (P1,
`driver.rs:1384`); and `TransactionProcessingCallback` epoch-stake
syscalls return trait defaults instead of real stake values. These are not new
feature work; they are parity backlog for the core or the next replay-fidelity pass.

**Status: validated against mainnet host runs.** From snapshot slots (e.g.
`427640926` / `428093711`), replay reconciled thousands of consecutive slots with
**zero mismatches** — 8398 in the 2026-06-20 soak
(`docs/reports/2026-06-20-parallel-spool-soak.md`). The four agave-parity fixes
that got the first slots bit-identical (each a real divergence the oracle caught):

- **Blockhash-validity window** is the manifest's 151-entry `blockhash_queue`
  (`age <= MAX_PROCESSING_AGE`), NOT the deprecated 150-entry `recent_blockhashes`
  sysvar (which drops the oldest valid hash).
- **Precompiles must be recognized + verified in the SVM callback** (`callback.rs`);
  an empty `InvokeContextCallback` turns every Ed25519/Secp256k1/Secp256r1 tx into
  a fees-only failure.
- **SVM `TransactionProcessingConfig`** was historically aligned for deployment slot
  checks and environment visibility; the fresh 4.1 audit flagged
  `limit_to_load_programs` for re-check because Agave replay uses `false`.
- **Builtin gating uses the full agave `FeatureSet`** (not `SVMFeatureSet`), so
  feature-gated builtins (e.g. `ZkTokenProof`) register exactly as on-cluster.

Replay follows **vote-driven confirmation-gated fork choice** — it commits a child
of the frontier only once cluster votes duplicate-confirm it at 52%
`DUPLICATE_THRESHOLD`, skipping dead branches + cluster-skipped slots. No full
commitment ladder yet; replay emits `confirmed`-commitment state.

## Fidelity discipline (non-negotiable)

bm aims to be a **bit-faithful** agave replayer. On any protocol-touching code the
bar is *exact reproduction* — never "close enough":

- **Hard-error on divergence — never tolerate, never skip.** When replayed state
  disagrees with the protocol-correct result (a bank-hash mismatch, a slot that
  won't replay, a missing ALT), **halt** exactly as agave aborts —
  `Bank::freeze_and_verify_bank_hash` / `ValidatorError::BankHashMismatch`
  (`runtime/src/bank.rs`, `core/src/validator.rs`) refuse to proceed; they do not
  log-and-continue. The feed is fatal on the first reconciled bank-hash mismatch,
  on any slot that fails to replay, and on an SVM panic (`feed.rs`'s `catch_unwind`
  converts the unwind into a fatal halt, never a skip).
- **No temp / placeholder / stand-in values.** Every value fed to the SVM is the
  real protocol value (real active `FeatureSet`, real frozen stakes, real
  synthesized sysvars). A missing real value is a hard error, not a guess.
- **No default values unless the default IS the protocol-correct value.** Avoid
  `Default::default()`, `..Default::default()`, `unwrap_or_default()`, and zero-init
  on protocol data. If the real value isn't available, fail loud. The rare
  legitimate default must be exactly what agave uses, with a comment saying so.
- **Protocol logic is a verbatim port of agave — always.** Any stage reproducing
  agave (prefilter, sigverify, FEC, bank hash, fees, timestamp, sysvars, scheduler)
  matches agave's constants, order of operations, and byte layout, cross-referenced
  to agave `file:line`. Don't reinvent, approximate, or "improve" it. Read the
  agave pipeline maps + source first. This discipline extends to **performance**:
  the path to higher throughput is to port the mechanisms agave actually ships
  (see `docs/design/agave-parity-throughput.md`), never to invent ones it lacks.
- **No extra shenanigans.** If agave does X, bm does X.
- **Assert invariants — let them fail loud.** Encode protocol invariants as
  `assert!` / `assert_eq!`, as agave does. An invariant that must hold is an assert
  that hard-fails, not a silent assumption or a tolerant fallback.

## Documentation map

Prose docs live under `docs/`:

- **`docs/architecture/`** — `replay-index.md` (the minimum index requirements
  replay needs from a shred store; implemented in `lib/shred/src/window.rs`).
- **`docs/design/`** — proposals + reasoning:
  `vote-driven-fork-choice.md` (the landed subtree-weight confirmation gate + why
  the exact-slot 52% tally wedged mainnet), `bm-accounts-store.md` (the landed mmap
  snapshot base + append delta that replaced the rocksdb store + the SST unpack),
   `bounded-slab-delta.md` (the landed slab/free-list delta + its reader-safety proof),
   `agave-parity-throughput.md` (the replay throughput record + the agave-faithful
   path to 5 slots/s — W1–W5 + hardware envelope), `multicore-replay.md`,
   `resumable-replay-checkpoint.md`, `fast-catchup-bootstrap.md` (parallel-bootstrap
   spool), `continuous-spool-to-tip.md` (spool turbine to the tip, no bootstrap
   repair), `frontier-anchored-shred-ring.md` (LANDED `70fbede`: RAM-resident
   near-frontier shred ring + disk prefetch-overflow + repair aligned to the working
   set — fixed the 2026-07-04 shred-window death-spiral so replay never starves,
   validated by the 2026-07-05 soak), `wip-replay-execute-path.md` (S1–S5 execute-path
   line, S1+S2+D1 landed + soaked; S4 is deferred until `wip-core` proves the current
   baseline), `agave-4.1-migration.md` (the landed 4.1.1 migration + fork runbook),
   `epoch-boundary-replay.md` (the E0–E4 epoch line, E0–E2 landed; the 1000→1001
   `StakeHistory` miss is now the P0 future epoch fix), `bm-stream-egress.md` (the
   confirmed-state gRPC egress — its `bm.stream.v1` surface is SUPERSEDED by a future
   `wip-yellowstone` line's Yellowstone-surface design, which inherits the
   tap/transport mechanisms; the retired `wip-wire` implementation survives at the
   local tag `archive/wip-wire`),
   `reception-probe.md` (the `shred-probe` diagnostic).
- **`docs/reference/`** — external Solana/agave background (not bm-specific):
  `agave-memory.md`, `poh.md`, `turbine-repair.md`.
- **`docs/reports/`** — `2026-06-20-parallel-spool-soak.md` (the zero-mismatch
  fidelity soak; its throughput conclusions are superseded by `agave-parity-throughput.md`),
   `2026-06-29-streaming-extract-fresh-incremental.md` (streaming-extract +
   freshest-incremental cold-start: ~40 min wipe→caught-up, +3209-slot incremental
   head-start, zero mismatches),
   `2026-07-03-base-index-jump-table-account-loss.md` (RCA: the base-index jump
   table silently dropped accounts whose 8-byte pubkey prefix spans a jump-block
   boundary → a deterministic bank-hash divergence; the `narrow` fix, host-validated
   through the previously-divergent slot with `mismatched=0`),
   `2026-07-03-jito-cold-start-bounded-delta.md` (the bounded slab/free-list delta +
   jump-table fix on the Jito ingress path: ~20 min wipe→lag=0, held the tip with
   `mismatched=0` across 16 k+ slots; also the catch-up ETA metric fix),
   `2026-07-04-shred-window-lock-contention-death-spiral.md` (24 h soak: bounded
   delta PASSED — capacity plateaued, 98.8% slot reuse, `mismatched=0` across 112 k
   slots — but a *separate* shred-window liveness defect surfaced: replay fell ~102 k
   slots behind in an O(N)-lock-contention + page-cache-eviction death-spiral, no
   fidelity divergence; the fix is `frontier-anchored-shred-ring.md`, now landed),
   `2026-07-05-shred-ring-jito-crash-repair-recovery.md` (~19 h soak: the resident
   shred ring PASSED — `window_bytes=0`, `prefetch_faults=0`, no death-spiral under a
   7.8k-slot lag excursion; the Jito proxy crashed mid-soak and repair-only carried
   ~103 k slots forward, absorbed the lag peak, and held the confirmed tip at `lag=0`,
   `mismatched=0` across 170 k+ slots),
   `2026-07-05-wip-replay-s1-s2-soak.md` (the S1+S2 execute-path soak: ~19 h / 170 k
   slots, `lag=0`, `mismatched=0`, tx spikes absorbed as ~70-slot wobbles),
   `2026-07-08-epoch-boundary-live-soak.md` (the 998→999 crossing: validated E1
   cross-boundary ingest ONLY — it halted at the then-unported E2b guard before
   computing any epoch-999 bank hash),
   `2026-07-09-agave-4.1-jito-soak.md` (the 4.1.1 promotion soak: ~20.5 h / 178 k
   slots, `lag=0`, `mismatched=0`),
   `2026-07-09-cleanup-audit.md` (full-codebase cleanup/contention audit: ranked
   findings, burst-resilience channel redesigns, DO-NOT-TOUCH list),
   `2026-07-13-core-before-epoch-plan.md` (the `wip-core` stabilization plan and the
   1000→1001 boundary `StakeHistory` RCA),
   `2026-07-13-full-implementation-audit.md` (**the authoritative gap register**:
   10 confirmed P0 blockers — oracle coverage P0-1, unverified fork-choice votes
   P0-2, missing status cache P0-3, unsafe stale `state.bin` P0-4, unverified
   snapshots P0-5, epoch `StakeHistory`/stale-stakes P0-6, and more — plus the
   doc-truth ledger, test gaps, the ordered `wip-core` backlog, and promotion gates;
   every fidelity/durability claim in this repo is qualified against it).

Before re-implementing any pipeline stage, **read the agave source first**. The
agave tree is at `/Users/aniket/Projects/Solana/agave` (a full checkout, incl.
`unified-scheduler-logic`/`-pool`, `svm`, `accounts-db`, `runtime`). For the 4.1.1
baseline (now on `wip`) the reference lives in the worktree
`/Users/aniket/Projects/Solana/agave-4.1` (checked out at the fork branch
`bm-4.1-shred-exports` @ `d0c32ce4` = the v4.1.1 version bump + the one shred-exports
commit; no `v4.1.1` tag exists in that clone), and the crates bm actually builds come
from that same `BlockMachineHQ/agave` fork branch — see
`docs/design/agave-4.1-migration.md`. (The old standalone pipeline-map documents
`gossip_to_accounts_pipeline.md` / `shred_ingestion_pipeline.md` are no longer on
disk — 2026-07-09 audit; restore them or rely on the source + `docs/reference/`.)

## "Verify before changing" rules

- Don't add `litesvm` — it pulls a full 3.1.14 stack that reintroduces the dual
  stack the workspace consolidated to `=4.1.1`. `lib/replay` drives
  `solana-svm` directly; extend that.
- Don't add a `solana-*` / `agave-*` crate at a version that duplicates an
  already-resolved version. Run `cargo tree -d` first; the per-crate pin reasoning
  in `Cargo.toml` is source-of-truth. NOTE the SDK crates (solana-pubkey, -account,
  …) are pinned to the versions the `solana-svm 4.1.1` boundary uses, so bm's types
  unify across the SVM boundary — don't bump them independently.
- Don't drop the `[patch.crates-io]` agave-fork block. agave 4.1 sealed the shred
  pipeline behind `Arc<Bank>` (both `should_discard_shred` and FEC `recover` became
  Bank-coupled; internals `pub(super)`). bm has no Bank, so the whole agave 4.1.1
  stack (75 crates) is built from the `BlockMachineHQ/agave` fork branch
  `bm-4.1-shred-exports`, which re-exposes the public `shred::recover` wrapper
  (a single +25-line additive commit). Rebase that one commit forward per 4.1.x and
  bump the `rev` (runbook in `docs/design/agave-4.1-migration.md`).
- Don't bump `rocksdb` off `=0.24.0` — bm-store no longer uses rocksdb (it's the
  mmap base+delta now), but rocksdb still arrives **transitively** via solana-ledger
  4.1.1, and `links = "rocksdb"` forbids a second version. The workspace pin
  stays to hold that single transitive resolution.
- Don't introduce tokio inside `lib/wire` — keep the proto staging area runtime-free.
- Don't write doc comments that paraphrase the code — comment WHY only when
  non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen — validate at boundaries
  (CLI, network), trust internal code.
- Don't introduce abstractions for hypothetical future requirements.
