# BlockMachine — `bm` substrate prototype

A Rust workspace prototype that downloads a Solana snapshot into a persistent
rocksdb-backed `AccountsStore`, builds the leader schedule from the snapshot
manifest's frozen epoch stakes, ingests shreds (gossip → receive → prefilter →
sigverify → FEC decode → on-disk window), pulls the chain forward with UDP
**repair**, and **replays** the resulting blocks through `solana-svm` — all in
one process.

The primary binary is `bm`: joins gossip, downloads + extracts a snapshot into
`bm_store::AccountsStore`, builds a leader schedule, re-joins gossip for TVU
ingest, binds TVU sockets, runs the verified shred → FEC → entries substrate,
**repairs** missing shreds for forward catch-up, and **replays** completed slots
through an SVM `ReplayDriver` (writes staged into an `OverlayStore` over the
rocksdb base). A second, observe-only binary `shred-probe` is a snapshot-free TVU
shred-reception diagnostic (RPC-bootstrapped leader schedule, no replay — see
Workspace layout).

This is **not a validator**: no voting, no turbine retransmit, no RocksDB
blockstore (the in-tree rocksdb is for accounts, not shreds), no snapshot
production. It IS a **confirmed-commitment linear replayer**: vote-driven
confirmation-gated fork choice (a slot-keyed `HeaviestSubtreeForkChoice` minus
Tower, in `lib/shred/src/fork_choice.rs`) commits only the cluster-confirmed
canonical chain, never a dead/abandoned branch. The incremental lattice bank-hash
has **landed** (a per-slot bank hash from the accounts lattice + fee distribution
+ the real active `FeatureSet`, cross-checked for free by the vote oracle) and is
**validated against a mainnet host run**: every oracle-reconciled slot matches the
cluster with zero bank-hash mismatches — see "Replay fidelity" below. A snapshot
**manifest is mandatory** (frozen epoch stakes + bank-hash seed) — there is no
no-manifest fallback mode.

Three further capabilities have since landed
(see `docs/design/catchup-throughput.md`): **resumable replay** (a restart
resumes from a persisted lattice checkpoint in ~9 s vs a ~17 min re-extract);
**dependency-level parallel replay** (a per-slot account-conflict schedule lifts
execute parallelism ~2× → ~3.5× — bounded near the ~4× hot-account-chain ceiling
measured in Front C); and **repair decoupling** (pool-scaled budget +
probe-first discovery + request redundancy + a deep frontier window). Together
they take replay from ~1.0 to a steady **~2.1–2.3 slots/s ≈ the cluster's
production rate** at small lag, all with `mismatched=0`.

That rate is **steady-state tracking**, where the live shred stream feeds the
replay frontier directly. Bootstrap-closing a *large* cold-start gap — a slow
download+unpack that leaves the snapshot thousands of slots behind the live tip —
is a **distinct, harder regime**: the live stream cannot backfill old slots, so
catch-up is bounded by *old-slot repair* throughput (≈1–1.6 slots/s on the
12-core host, below the ~2.5/s tip), and a multi-thousand-slot gap may not
converge. bm tracks the tip at small lag; it does not bootstrap-close an
arbitrary gap. The parallel-bootstrap spool (below) exists precisely to keep the
hand-off gap small. There is no gRPC server today; the Yellowstone proto types
still compile via `lib/wire` for an eventual streaming binary, but nothing serves
them.

## Build & run

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST is effectively mandatory (a real public ip:port).
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to
mainnet-beta. Flags are in `bin/bm/src/cli.rs`, grouped in `--help` as **Gossip**
/ **Snapshot** / **TVU**. Reuse is implicit: if `<ledger_dir>/extracted/db/`
holds a populated rocksdb store, `bm` skips gossip + download + unpack and
reopens it directly.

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
`KillUserProcesses` the moment the launching connection closes. The agent must
work around the quirks below, not fight them:

- **`ssh snapshot '<cmd>'` runs `<cmd>` in fish, not bash.** Wrap every
  bash-syntax command: `ssh snapshot "bash -lc '<cmd>'"`. Bare `$`, `^`,
  `2>&1`, `grep -vE "^$"` etc. break under fish (`Expected a variable name…`).
- **Launch a persistent process with one clean detached session** and nothing
  else in the command:
  `ssh snapshot 'tmux new-session -d -s <name> "bash /tmp/<script>.sh"'`
  (the bare-fish form is fine here — `tmux new-session …` is valid fish). This
  attaches to the already-running tmux server (sessions persist; proven).
- **Never put a bash redirect (`> log 2>&1`) in the tmux command string** —
  tmux runs the session command through the user's **fish** default-shell, which
  chokes on it and the session dies instantly. Put any redirect *inside* the
  bash script (its `#!/bin/bash` shebang is honored when run as `bash script`),
  or let output flow to the pane and read it with `tmux capture-pane -pt <name>`.
- **Check state in a SEPARATE ssh connection** (a fresh `ssh snapshot "bash -lc
  'pgrep -af … ; tmux capture-pane -pt <name> | tail'"`), never in the launching
  command — a command that spawns a long-lived process can hold the SSH channel
  open and return no output.
- **`scp` launch scripts** rather than fighting nested ssh→bash→tmux→fish
  quoting: write `/tmp/start-*.sh` locally, `scp` them over, run via tmux.
- **Always run with quiet logs** — a no-consensus replay otherwise spews GBs of
  per-vote WARNs. Filter the noisy targets via `RUST_LOG`:

  ```sh
  env RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn \
    GOSSIP_HOST=152.53.86.48:8001 cargo run -p bm --release
  ```

### Jito ShredStream ingress (the `--ingress jito` path)

A Jito proxy lives at `/home/sol/shredstream-proxy/target/release/jito-shredstream-proxy`
and forwards raw mainnet shreds to **`127.0.0.1:8001`** (its `--dest-ip-ports`).
Run it (in its own tmux session) and point a consumer at the loopback:

- `bm --ingress jito --jito-bind 127.0.0.1:8001` binds that loopback port and
  does **not** advertise TVU; gossip stays up for repair peers + `shred_version`.
- **Because the proxy uses `8001`, gossip must use a different port** alongside
  it: `GOSSIP_HOST=152.53.86.48:8002`.
- `bin/fork-probe` (snapshot-free, replay-free fork-choice diagnostic) consumes
  the same loopback stream for fast fork-choice R&D — see Workspace layout.

## Observability

`bm` exposes a Prometheus pull endpoint at `--metrics-bind` (env
`BM_METRICS_BIND`, default `0.0.0.0:9100`, path `/metrics`), served by the
`bm-metrics` crate — a hand-rolled `metrics`-facade `Recorder` over an atomic
registry + a blocking std-only HTTP responder (no hyper/tokio; see the
`metrics/` crate). Stages emit via `counter!`/`gauge!` at their existing
periodic-log cadences (no per-shred/per-account hot-path emits); cumulative
counters are emitted by incrementing the per-interval delta, so rate/throughput
are PromQL-derived (`rate(bm_replay_slots_total)` etc.).

`bm` publishes its own internal state — health, usage, bottleneck pointers, and a
gossip-native live-tip proxy. The tip proxy is not an external RPC measurement:
the steady-state sampler only reads vote transactions already present in the
in-process gossip CRDS table, stake-weights them by the frozen epoch vote-account
stakes, and emits a monotone frontier estimate. It sends no RPC requests and does
not poll peers.

- **bootstrap** — `bm_phase` (0 idle → 6 replay), `bm_download_pct{kind}`,
  `bm_bank_slot`, `bm_spool_seed_slots`.
- **ingest stages** — per-stage `bm_prefilter_*` / `bm_sigverify_*` /
  `bm_decode_*` packet/discard counters, the **silent channel-drop** counters
  (`*_forward_dropped_total`, `bm_decode_completion_dropped_total`,
  `bm_repair_completion_dropped_total`), channel-depth gauges, and per-stage
  `*_heartbeat_total` liveness.
- **disk window** — `bm_shred_window_bytes`, `_recovered_total` (FEC),
  `_cap_evicted_total` / `_cap_overage_bytes`, `_incomplete_slots`,
  `_span_slots`.
- **repair** — full `bm_repair_*` effectiveness (requests/responses/inserted/
  completed/no_peers/verified_peers; PromQL derives hit-rate).
- **replay** — `bm_replay_current_slot`, `_buffered_slots`, `_parent_stall`,
  `_lag_slots` (against the gossip-vote tip proxy), `_slots_per_sec`,
  `_slots_total`, `_transactions_total`, `_completed_seen_total` (ingest rate vs
  replay rate is the internal "are we keeping up" signal), `_buffered_dropped_total`,
  plus catch-up gauges `bm_catchup_eta_seconds`, `_progress_ratio`, and
  `_seconds` (latched once replay first reaches the caught-up lag threshold).
- **tip proxy** — `bm_tip_slot` (stake-weighted recent gossip votes; expected to
  trail the leader frontier by validator vote latency), `_recent_voters`,
  `_support_voters`, `_support_stake_fraction`, and `bm_tip_slots_per_sec`.
- **bank hash** — `bm_bankhash_matched_total` / `_mismatched_total` (must stay 0)
  / `_cluster_only_total` / `_cluster_disagreements_total` / `_pending`.
- **overlay/store** — `bm_overlay_hot_accounts`, `_flush_backlog` (replay
  outrunning rocksdb), `_flush_error`, `_slots_committed_total`,
  `_accounts_written_total`.

Deliberately **out of scope** for `bm`: account-state verification and any
external-RPC definition of tip / lag / ETA. `bm` takes no external-RPC dependency
in steady state; the spool-phase `getSlotLeaders` bootstrap is the only RPC, and
it ends at hand-off. Steady-state catch-up observability uses only gossip votes
that are already flowing through the process.

## Workspace layout

```
bin/
  bm/                    Single substrate binary. Straight-line phases, all
                         thread-based (no tokio). See "Runtime phases" below.
    src/main.rs            The five phases: snapshot → leader schedule → replay
                           driver → re-connect gossip → TVU ingest + replay + repair.
    src/cli.rs             CliArgs (clap), grouped Gossip / Snapshot / TVU.
                           Defaults: ~/.blockmachine/{snapshots,ledger}, TVU port
                           range 8000-10000, 8 sockets, shreds dir <ledger>/shreds,
                           8 GiB shred disk cap, repair ON.
    src/leaders.rs         build_from_epoch_stakes: vote-keyed LeaderSchedule from
                           the manifest's exact frozen (vote, stake, vote_account)
                           distribution → matches the cluster, shreds verify.
                           slot_pubkeys_for_range → SlotPubkeys (slot → leader id).
    src/tip.rs             Gossip-vote tip proxy: reads vote txs already in the CRDS
                           table, stake-weights them by frozen epoch vote stakes, and
                           emits a monotone live-tip frontier estimate (no RPC, no
                           polling) for the replay lag/ETA gauges.
    src/metrics.rs         bm-binary-level metric names + the coarse bm_phase gauge
                           (the landed bank slot, spool seed, tip proxy); per-stage
                           families live in their crates' own metrics modules.

  shred-probe/           Snapshot-free, observe-only TVU shred-reception
                         diagnostic. Bootstraps the leader schedule from RPC
                         (getSlotLeaders, via bm_rpc) and brackets the prefilter
                         window around the live tip to confirm turbine reception +
                         sigverify + FEC — without a snapshot or replay. NOT a
                         validator/replayer.
    src/main.rs            Wires gossip + receiver → prefilter → sigverify → observer
                           (stops before decode); ctrl-c / --duration shutdown. RPC
                           + tip tracking come from bm_rpc (lib/rpc).
    src/cli.rs             CliArgs (clap) — Gossip / TVU mirror bin/bm; adds RPC +
                           leader-window groups for tip bracketing.
    src/observer.rs        Verified-packet tabulator (the deliverable): shred shape,
                           lag to tip, per-slot completion raw vs FEC-recovered.

  fork-probe/            Snapshot-free, replay-free fork-choice diagnostic. Ingests
                         the live shred stream (turbine OR the Jito loopback,
                         `--ingress jito`), bootstraps the frozen vote-stake weights
                         from RPC (getVoteAccounts), and runs the SAME
                         `bm_shred::fork_choice` subtree-weight gate the replayer
                         uses — WITHOUT a snapshot, store, or SVM. Fast R&D loop for
                         fork-choice behavior (confirmation lag, fork avoidance,
                         would-be repair targets) against live mainnet. NOT a
                         validator/replayer.
    src/main.rs            Wires gossip + receiver → prefilter → sigverify → decode →
                           fork tracker; ctrl-c / --duration shutdown.
    src/cli.rs             CliArgs (clap) — Gossip / TVU mirror bin/bm; adds the
                           Jito ingress + RPC vote-stake bootstrap flags.
    src/votes.rs           Standalone vote-tx parser (vote_bank_hash_versioned) →
                           (voter, voted_slot) pairs fed to fork choice.
    src/tracker.rs         Fork tracker: bootstrap_anchor (root below the lowest
                           received block) / report (confirmed tip, confirmation lag,
                           forks avoided, would-be repair targets) / prune / harvest.

  store-lt-check/        Offline store diagnostic (no gossip/replay). Opens an
                         extracted rocksdb store read-only + the incremental
                         archive's manifest and cross-checks them: --meta-only
                         (store vs manifest slot / bank hash / lt checksum), --get
                         <pubkey> (one account record + its lt-hash),
                         --blockhash-window (manifest blockhash_queue ages +
                         --probe-hash membership), or a full lattice rescan. The
                         tool that root-caused the replay-fidelity fixes.

lib/
  gossip/                Thin wrapper around solana_gossip ClusterInfo +
                         GossipService. GossipTable::connect / wait_for_peers /
                         shutdown / print_peers. Deref<Target = Arc<ClusterInfo>>.

  rpc/                   Hand-rolled JSON-RPC client (ureq, no tokio/rpc-client),
                         shared by bin/bm's spool bootstrap, shred-probe, and
                         fork-probe. The only RPC bm takes, and only at bootstrap.
    src/lib.rs             Rpc: getSlot (live tip) + getSlotLeaders (exact slot →
                           leader-identity SlotPubkeys, a legitimate sigverify root) +
                           parallel reachability probe (retain_reachable) of the
                           ~300 gossip-advertised, mostly-firewalled RPC addresses.
    src/tip_tracker.rs     Polls getSlot on a cadence, slides the prefilter window to
                           bracket the live tip, refreshes the leader map when the
                           window leaves its covered range; publishes the tip into a
                           caller-supplied Arc<AtomicU64> (vs anchoring to a stale
                           snapshot slot).

  metrics/               Metrics backend for the `metrics` facade. NO tokio.
    src/lib.rs             install(addr) -> MetricsServer: sets the global
                           recorder + spawns the /metrics server. Recorder = a
                           `metrics::Recorder` over an atomic registry
                           (Counter/Gauge/Histogram as Arc<AtomicU64>) + a
                           hand-rolled Prometheus exposition encoder. We do NOT
                           use metrics-exporter-prometheus (its default features
                           drag in hyper+tokio for the pull listener).
    src/server.rs          Blocking std-only HTTP /metrics responder (nonblocking
                           accept polled vs a shutdown flag, HTTP/1.0). Drop joins
                           the thread; shutdown_handle folds into ctrl-c.

  snapshot/              Snapshot acquisition — discover, fetch, unpack into a
                         bm-store rocksdb. bm is the only consumer.
                         unpack(archive, extract_dir) builds the account SSTs and
                         bulk-loads them.
    src/discover.rs        Gossip-discovered RPC peers, parallel HEAD probes for
                           /snapshot.tar.bz2, parse redirect filename → (slot, hash).
    src/fetch.rs           Single-source HTTP download. Throughput-probe peers,
                           stream from the fastest. On failure: truncate + restart
                           at byte 0 against the next peer (RPC peers don't honour
                           Range; same-path peers serve different files, so resume
                           would corrupt). Blocking ureq, no tokio.
    src/unpack.rs          2-thread tar/zstd extraction (producer decode/parse,
                           writer applies over a bounded channel). find_bank_slot
                           walks snapshots/<slot>/.
    src/av.rs              Phase A: parse append-vecs, scatter 120-byte Rows + raw
                           data across 256 per-shard files keyed by pubkey[0].
    src/merge.rs           Phase B: sort+dedup each shard's Rows by
                           (pubkey, slot DESC, av_id DESC, av_offset DESC) → per-
                           shard account SST. 8-way rayon.
    src/lib.rs             discover / find_archive / fetch / unpack / open_store.

  store/                 Persistent rocksdb account KV. Bulk-built by ingest, then
                         mutated slot-by-slot by replay. Two CFs: accounts
                         (pubkey → 48-byte header + data) and meta (bank_slot /
                         len / version / resume-checkpoint blobs).
    src/store.rs           AccountsStore facade. get; bulk_load (ingest account
                           SSTs at the LSM bottom, write meta); commit_slot(slot,
                           writes, deletes, checkpoint) — the per-slot write path
                           used by the replay flush worker.
    src/sst.rs             build_account_shard_sst — one SST per shard, non-
                           overlapping by construction (Phase A's 256-way scatter),
                           so ingest lands at the LSM bottom.
    src/encode.rs          48-byte AccountRecord header (lamports / owner /
                           executable / pad / data_len) + variable data tail.
    src/error.rs           StoreError: Db / Io / MissingCf / Malformed / SchemaMismatch.

  wire/                  Wire-boundary crate, NO tokio. Hosts the Yellowstone
                         protobuf types only — no runtime client/server today.
    proto/                Vendored geyser.proto + solana-storage.proto.
    build.rs               tonic-build → prost, types only (no server/client).
    src/lib.rs             pb::geyser + pb::solana::storage::confirmed_block.

  shred/                 TVU substrate + repair + on-disk shred window. Public API:
                         bm_shred::spawn(...) → (ShredStage, Receiver<SlotComplete>).
    src/socket.rs          bind_tvu: multi-bind UDP (SO_REUSEPORT, one socket per
                           receiver thread). Advertises the bound port via
                           ClusterInfo::set_tvu_socket.
    src/receiver.rs        solana_streamer::receiver per socket → EvictingSender →
                           crossbeam Receiver<PacketBatch>.
    src/prefilter.rs       Port of agave's ShredFetchStage::modify_packets. Per-
                           packet should_discard_shred → Meta::set_discard (per-
                           packet, not whole-batch). ShredFilterState: set_root /
                           set_max_slot.
    src/sigverify.rs       Rayon pool + LRU cache, shared SlotPubkeys
                           (Arc<RwLock<...>>). solana_ledger::sigverify_shreds per
                           batch; failures get set_discard. Empty map → discard all
                           + forward (next stage still sees throughput).
    src/decode.rs          Parses verified data + coding packets →
                           ShredWindow::insert_payload. On Completed sends
                           SlotComplete. FEC recovery itself lives in window.rs.
    src/window.rs          ShredWindow — disk-backed, Arc<Mutex>-shared by decode,
                           repair, and the replay feed. Rotating segments under
                           <shreds_dir>/segments with disk-cap eviction. Per-slot
                           SlotMeta (received indexes, last_index, parent_slot);
                           is_complete = contiguous 0..last_index. FEC: shreds
                           grouped by fec_set_index; once a set has >= num_data
                           shreds, solana_ledger::shred::recover reconstructs the
                           missing data shreds (this is what lets turbine-fed slots
                           complete). take_slot → deshred + decode Vec<Entry>;
                           prune_below(root); repair_targets(...) returns incomplete
                           slots > root plus a forward "frontier probe" that lets
                           repair bootstrap an empty window.
    src/repair.rs          UDP repair (single bmRepair thread). Each tick builds
                           repair_targets (heaviest/confirmed-chain-first via fork
                           choice, so it fills the canonical fork + skips cluster-
                           skipped gaps) and sends WindowIndex / HighestWindowIndex
                           requests (signed RepairProtocol). Per-tick send budget
                           SCALES with the pong-verified peer pool; each missing data
                           shred is fanned to REQUEST_REDUNDANCY peers (first response
                           wins) to beat tail-shred latency. Prefers verified peers
                           (unverified ping-challenge + drop the first request).
                           Responses sigverified → window → SlotComplete. Two configs:
                           RepairConfig::bootstrap (deep-frontier, full-tilt —
                           backfills [snapshot, tip] during the download while replay
                           is idle, retired at hand-off) vs ::steady_state (shallow
                           128-frontier — coexists with replay so it does not starve
                           the exec pool). Drives forward catch-up when the live
                           stream is out of the prefilter's [root, root+1024] window.
    src/fork_choice.rs     ForkChoice — slot-keyed HeaviestSubtreeForkChoice minus
                           Tower. Latest-vote subtree weight (subtract-on-change,
                           lower-slot tiebreak); the commit GATE is a monotone
                           confirmation latch — a child confirms once its
                           stake_voted_subtree crosses 52% (a child's stake OR ANY
                           descendant's). A prior exact-slot (slot,hash) 52% tally
                           WEDGED mainnet — newest votes spread across adjacent slots
                           so canonical slots never hit 52% on the exact slot number;
                           see docs/design/vote-driven-fork-choice.md. Shared
                           Arc<Mutex<>> between the replay feed (inserts slots, feeds
                           votes, reads confirmed_child) and repair (snapshots the
                           heaviest + confirmed chains to prioritize the canonical
                           fork and skip cluster-skipped gaps). Lives here so both
                           share it without a dep cycle.
    src/vote_tally.rs      threshold_stake (the 52% DUPLICATE_THRESHOLD cutoff) +
                           SlotConfirm (agave VoteStakeTracker: a per-(slot,hash)
                           distinct-voter stake tally). threshold_stake is shared by
                           fork_choice (its subtree gate) AND bm_replay::oracle; the
                           SlotConfirm tally itself is used by the oracle for
                           per-(slot,hash) cluster-hash reconciliation — the cutoff
                           is defined once here.
    src/metrics.rs         TVU-substrate metric names + descriptions (receiver
                           channel, prefilter, sigverify, decode, disk window,
                           repair); emitted via the `metrics` facade at each stage's
                           existing periodic-log cadence (backend in bm-metrics).
    src/lib.rs             spawn wires receiver → prefilter → sigverify → decode.
                           ShredStage::join + attach_thread fold the replay feed and
                           repair threads into the join set.

  replay/                SVM replay over the snapshot store. Drives solana-svm
                         directly (no litesvm). See "Replay fidelity" below.
    src/overlay.rs         OverlayStore — hot in-memory write buffer (HashMap) over
                           the rocksdb base + a bmReplayFlush worker that drains
                           staged writes via commit_slot and evicts durable hot
                           entries past max_hot_accounts (1M). get() reads
                           hot-then-base; stage_commit queues a slot's writes (a
                           zero-lamport write is a delete).
    src/driver.rs          ReplayDriver — a solana-svm TransactionBatchProcessor
                           (the real active FeatureSet from features.rs — NOT
                           all_enabled — builtins, SingleForkGraph).
                           execute_entry(env, slot, txs) → load_and_execute collects
                           writable accounts of successful txs; commit_group folds
                           them into the lattice + stages them into the overlay in
                           entry order. prepare_slot(slot, parent) synthesizes
                           per-slot sysvars (sysvars.rs), advances the processor's
                           internal (slot, epoch) via new_from (behind a Mutex), and
                           refreshes the SVM cache; epoch_total_stake is the
                           manifest's frozen total. The new_from advance is what
                           makes the bpf-loader deploy/upgrade path's
                           assert_eq!(clock.slot, program_cache.slot()) pass. It
                           always holds a BankHashState (manifest is mandatory): each
                           slot mixes modified accounts + fee distribution into the
                           accounts-lattice accumulator and assembles a per-slot bank
                           hash (bankhash.rs / fees.rs).
    src/sysvars.rs         SlotSysvars — per-slot Clock + SlotHashes +
                           recent_blockhashes synthesis, mirroring agave
                           Bank::prepare_for_block_execution. Clock slot/epoch exact
                           from slot + EpochSchedule; unix_timestamp the stake-
                           weighted vote-timestamp estimate (timestamp.rs), monotonic-
                           clamped. SlotHashes seeded from the snapshot account,
                           parent appended each slot. advance(...) returns the
                           sysvar accounts the driver stages.
    src/feed.rs            spawn_feed — consumes SlotComplete, buffers (slot →
                           parent), and commits ONLY the fork-choice confirmed child
                           of the frontier (harvest_votes peeks buffered descendant
                           blocks for the confirming votes; select_next gates on the
                           52% stake_voted_subtree confirmation latch). A paused
                           frontier self-classifies (child-block-missing vs on-disk-
                           but-descendant-votes-not-yet-harvested). For the chosen
                           slot: take_slot →
                           sanitize_and_verify_entry (resolves ALTs via alt.rs) →
                           driver.execute_entry/commit_group → finalize_slot, then
                           advances current_slot, bumps prefilter root/max_slot,
                           prunes the window + fork choice. A slot that fails to
                           replay is FATAL (hard halt), not a skip — see Fidelity
                           discipline.
    src/locks.rs           Account-lock conflict detection for the feed's group-
                           parallel replay — ports agave try_lock_accounts (a tx
                           that WRITES an account conflicts with any other touching
                           it; two reads never conflict) to entry granularity, so a
                           group's entries touch disjoint writable sets and execute
                           in parallel yet commit in entry order (multicore-replay.md).
    src/callback.rs        StoreCallback — TransactionProcessingCallback loading
                           accounts from the overlay for the SVM.
    src/alt.rs             StoreAddressLoader — resolves v0 address-lookup-table
                           accounts from the overlay; a missing ALT yields
                           LookupTableAccountNotFound (a concrete divergence symptom).
    src/bankhash.rs        Bank-hash computation, byte-identical to agave
                           4.0.0-beta.7: at this version the bank hash IS the
                           accounts lattice hash (no Merkle delta-hash). Homomorphic
                           lattice → a single 2 KiB accumulator seeded once from the
                           manifest's accounts_lt_hash; each modified account mixes
                           its pre-image out + post-image in.
    src/fees.rs            Per-slot fee distribution + incinerator, byte-exact to
                           beta.7. The SVM debits payers during execution; this
                           credits the leader (base fee minus 50% burn + full
                           priority fee) and burns the incinerator at freeze time.
    src/features.rs        active_feature_set — reconstructs the real FeatureSet
                           live at the replay slot from the store's feature-gate
                           accounts (mirrors Bank::compute_active_feature_set).
                           Replaces all_enabled, which would change execution
                           semantics vs the cluster.
    src/timestamp.rs       Stake-weighted timestamp estimate, ported verbatim from
                           agave stake_weighted_timestamp.rs — feeds sysvars.rs's
                           Clock.unix_timestamp so the Clock account bytes (and thus
                           the bank hash) match.
    src/oracle.rs          Vote oracle — FREE bank-hash verification: every replayed
                           vote tx carries the bank hash of the slot it votes on, so
                           cluster (slot → attested hash) vs computed (slot → bm's
                           hash) reconcile from the tx stream, no external RPC. The
                           cluster hash is STAKE-WEIGHTED: per (slot, hash) it tallies
                           distinct-voter delegated stake (frozen epoch stakes) and a
                           slot reconciles only once one hash crosses agave's
                           DUPLICATE_THRESHOLD (52%, a strict majority → unique) —
                           mirroring cluster_info_vote_listener's VoteStakeTracker, not
                           first-vote-wins, so minority-fork / off-canonical votes
                           never trigger a halt. A reconciled (supermajority-confirmed)
                           mismatch is FATAL — the feed halts like agave's
                           freeze_and_verify_bank_hash and exits the process non-zero
                           (see Fidelity discipline). A clean run is one where every
                           reconciled slot matches.
    src/metrics.rs         Replay-pipeline metric names + descriptions (feed frontier,
                           vote oracle, overlay write path); emitted via the `metrics`
                           facade at the feed + flush worker cadences (backend in
                           bm-metrics).
```

## Runtime phases (`bin/bm/src/main.rs`)

The `bm_phase` gauge tracks these (0 Idle → 6 Replay).

1. **Snapshot acquisition.** Probe `<ledger_dir>/extracted/db/`; if `bank_slot != 0`,
   reuse the store (gossip + download + unpack skipped). Else if `find_archive`
   returns a local `snapshot-*.tar.zst` pair, unpack it. Else (network fetch):
   `GossipTable::connect`, `wait_for_peers`, `discover` (parallel RPC probes for the
   consensus `(slot, hash)`), then **parallel bootstrap** — keep gossip ALIVE and
   `start_spool`: spool the live shred stream (turbine or `--ingress jito`) to the
   on-disk window AND (if `--repair`) run **bootstrap repair** (deep-frontier,
   full-tilt) to backfill `[snapshot_slot, tip]` *while the download runs*, so the
   hand-off gap stays small. Then `fetch` + `unpack`. End state: `Arc<AccountsStore>`.
   (Keeping gossip alive reintroduces the CRDS RSS growth the old serial path dodged
   — an accepted cost; the spool collapses the otherwise-multi-hour repair catch-up
   to a small seed gap.)
2. **Leader schedule.** Deserialize Clock + EpochSchedule from the store;
   `build_leader_schedule` parses the snapshot manifest's frozen epoch stakes →
   `build_from_epoch_stakes` → a `SlotPubkeys` map that matches the cluster (empty
   map → fail fast; it would silently discard every shred). The manifest is
   MANDATORY (frozen stakes + bank-hash seed) and must stay alongside the store.
3. **Replay driver.** `OverlayStore::spawn` (+ flush worker) + `ReplayDriver::new`
   + `refresh_sysvar_cache`. The driver seed is RESUME (a persisted lattice
   checkpoint), PRISTINE (fresh manifest seed for a just-unpacked store), or a
   fail-fast for a forward store with no valid checkpoint.
4. **Hand-off / re-connect.** On the spool path: retire the tip tracker + bootstrap
   repair, harvest the spool **seed** (every slot completed during the download) for
   the feed, and hand the already-warm gossip + shred stage + window to phase 5. On
   the reuse / local-archive path: re-join gossip and `bm_shred::spawn` a fresh shred
   stage.
5. **Replay + steady-state repair.** Populate `slot_pubkeys`, `set_root(bank_slot)`
   + `set_max_slot(+1024)`. Start the gossip-vote **tip proxy**, the shared
   **fork choice**, and `spawn_feed` (replays the confirmed child of the frontier in
   order). If `--repair`, a fresh `RepairConfig::steady_state` repair coexists with
   replay. Block on ctrl-c / 24 h watchdog, then flip the exit flag, join,
   `shutdown()` gossip.

## Replay fidelity

Replay executes each slot against synthesized per-slot sysvars (Clock /
SlotHashes / recent_blockhashes) + the real frozen `epoch_total_stake` + the real
active `FeatureSet` reconstructed from the store's feature-gate accounts (not
`SVMFeatureSet::all_enabled`). `Clock.unix_timestamp` is the stake-weighted vote
estimate (ported in `timestamp.rs`), and the processor's internal effective-slot
advances per-slot via `new_from`. An **incremental lattice bank-hash has landed**:
each slot mixes its modified accounts plus fee distribution + the
incinerator burn into a 2 KiB accounts-lattice accumulator seeded from the
manifest's frozen `accounts_lt_hash`, and assembles a per-slot bank hash intended
to be byte-identical to agave 4.0.0-beta.7. The `oracle` cross-checks those
computed hashes for free against the bank hashes carried in replayed vote
transactions — no external RPC — and **halts replay on the first mismatch**,
mirroring agave's refusal to proceed past a frozen bank that fails hash
verification (see Fidelity discipline).

**Status: validated against mainnet host runs.** From mainnet snapshot slots
(e.g. `427640926` / `428093711`), replay has reconciled thousands of consecutive
post-snapshot slots against the vote oracle with **zero mismatches**
(`bankhash_matched` climbing, `bankhash_mismatched=0`, `cluster_only=0`) — 8398
consecutive slots in the 2026-06-20 soak (see
`docs/reports/2026-06-20-parallel-spool-soak.md`). Getting the first slots bit-identical
required four agave-parity fixes that are easy to get subtly wrong (each was a
real divergence the oracle caught):

- **Blockhash-validity window** is the manifest's 151-entry `blockhash_queue`
  (every hash with `age <= MAX_PROCESSING_AGE`), NOT the deprecated 150-entry
  `recent_blockhashes` sysvar — the sysvar drops the oldest valid hash, so the
  first replayed slot wrongly rejects the txs referencing it (`driver.rs` seeds
  from `BlockhashQueueSeed::valid_window`, `manifest.rs`).
- **Precompiles must be recognized + verified in the SVM callback**
  (`callback.rs` `is_precompile` / `process_precompile`); an empty
  `InvokeContextCallback` silently turns every Ed25519 / Secp256k1 / Secp256r1
  tx into a fees-only failure.
- **SVM `TransactionProcessingConfig`** matches agave startup replay:
  `check_program_deployment_slot` + `limit_to_load_programs`, and the deployment
  environment keyed by `get_environments_for_epoch(slot + DELAY_VISIBILITY_SLOT_OFFSET)`.
- **Builtin gating uses the full agave `FeatureSet`** (not the reduced
  `SVMFeatureSet`), so feature-gated builtins (e.g. `ZkTokenProof`) register
  exactly as on-cluster.

`bin/store-lt-check` is the diagnostic that root-caused these (store meta,
per-account lt-hash, `--blockhash-window` dump). Replay now follows **vote-driven
confirmation-gated fork choice** (`lib/shred/src/fork_choice.rs`): it commits a
child of the frontier only once cluster votes (harvested from buffered descendant
blocks) duplicate-confirm it at agave's 52% `DUPLICATE_THRESHOLD`, so it skips
dead/abandoned branches and cluster-skipped slots by construction. There is still
no full commitment ladder; replay emits `confirmed`-commitment state.

## Fidelity discipline (non-negotiable)

bm aims to be a **bit-faithful** agave replayer. On any protocol-touching code the
bar is *exact reproduction* — never "close enough":

- **Hard-error on divergence — never tolerate, never skip.** When replayed state
  disagrees with the protocol-correct result (a bank-hash mismatch vs the cluster,
  a slot that won't replay, a missing ALT), **halt** exactly as agave aborts —
  `Bank::freeze_and_verify_bank_hash` / `ValidatorError::BankHashMismatch`
  (`runtime/src/bank.rs`, `core/src/validator.rs`) refuse to proceed; they do not
  log-and-continue. A run that silently presses past a divergence builds every
  later slot on corrupt state and reports a false "it ran fine." The feed is fatal
  on the first reconciled bank-hash mismatch, on any slot that fails to replay,
  and on an SVM panic — `feed.rs`'s `catch_unwind` converts the unwind into a
  fatal halt, never a skip.
- **No temp / placeholder / stand-in values.** Every value fed to the SVM is the
  real protocol value — the real active `FeatureSet` (not `all_enabled`), the real
  frozen stakes, the real synthesized sysvars. Never fabricate a default to "make
  it run"; a missing real value is a hard error, not a guess.
- **No default values unless the default IS the protocol-correct value.** Avoid
  `Default::default()`, `..Default::default()`, `unwrap_or_default()`, and
  zero-init on protocol data — a default silently substitutes a placeholder that
  reads as a real value and gets left there untraced. If the real value isn't
  available, fail loud (hard error / assert); don't default past it. The rare
  legitimate default must be exactly what agave uses, with a comment saying so.
- **Protocol logic is a verbatim port of agave — always.** Any stage reproducing
  agave (prefilter, sigverify, FEC, bank hash, fees, timestamp, sysvars) matches
  agave's constants, order of operations, and byte layout, cross-referenced to
  agave `file:line`. Don't reinvent, approximate, or "improve" it. Read the agave
  pipeline maps + source first (see Documentation map).
- **No extra shenanigans.** No clever shortcuts, heuristics, or approximations
  that deviate from agave even when they look harmless. If agave does X, bm does X.
- **Assert invariants — let them fail loud.** Encode protocol invariants as
  `assert!` / `assert_eq!`, as agave does (e.g. `assert_eq!(clock.slot,
  program_cache.slot())`). An invariant that must hold is an assert that
  hard-fails, not a silent assumption or a tolerant fallback. This is how you
  "trust internal code" (Verify-before-changing rules) without hiding a divergence.

## Documentation map

Prose docs live under `docs/`:

- **`docs/architecture/`** — how `bm` is built today.
  - `replay-index.md` — index requirements that shaped the store/replay path.
- **`docs/design/`** — proposals + reasoning behind the architecture:
  `vote-driven-fork-choice.md` (the landed subtree-weight confirmation gate + why
  the prior exact-slot `(slot,hash)` 52% tally wedged mainnet), `landing-store.md`,
  `shred-spool.md`, `shred-storage.md`, `reception-probe.md`, `egress-shaping.md`,
  `fast-catchup-bootstrap.md`, `multicore-replay.md`,
  `resumable-replay-checkpoint.md`, `catchup-throughput.md` (the
  bottleneck-chasing session: repair decoupling, the replay dependency-level
  scheduler, the ~4× intra-slot parallelism ceiling, and the B1/B2 proposals).
- **`docs/reference/`** — external Solana/agave background (not bm-specific):
  `agave-memory.md`, `poh.md`, `turbine-repair.md`.

Outside this repo, the user maintains exhaustive agave pipeline maps with
file:line citations — **read these before re-implementing any pipeline stage:**

- `/Users/aniket/Projects/Solana/agave/gossip_to_accounts_pipeline.md` — control
  plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction,
  BankForks, AccountsDb, geyser threading.
- `/Users/aniket/Projects/Solana/agave/shred_ingestion_pipeline.md` — data plane:
  TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair,
  blockstore_processor.

## "Verify before changing" rules

- Don't add `litesvm` — it pulls a full 3.1.14 stack that reintroduces the dual
  stack the workspace consolidated to `=4.0.0-beta.7`. `lib/replay` already drives
  `solana-svm` directly; extend that.
- Don't add a `solana-*` / `agave-*` crate at a version that duplicates an
  already-resolved version. Run `cargo tree -d` first; the per-crate pin reasoning
  in `Cargo.toml` is source-of-truth.
- Don't bump `rocksdb` off `=0.24.0` — it matches solana-ledger 4.0.0-beta.7's
  transitive resolution and `links = "rocksdb"` forbids a second version.
- Don't introduce tokio inside `lib/wire` — keep the proto staging area
  runtime-free.
- Don't write doc comments that paraphrase the code — comment WHY only when
  non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen — validate at boundaries
  (CLI, network), trust internal code.
- Don't introduce abstractions for hypothetical future requirements.
