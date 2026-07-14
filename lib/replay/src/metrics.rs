//! Replay-pipeline metric names + descriptions (feed frontier, vote oracle,
//! overlay write path). The backend + `/metrics` server live in `bm-metrics`;
//! emission happens via the `metrics` facade at the feed's existing log cadence
//! and the flush worker's commit path.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

// ---- feed (replay frontier) ----
pub const REPLAY_CURRENT_SLOT: &str = "bm_replay_current_slot";
pub const REPLAY_EXECUTED_FRONTIER: &str = "bm_replay_executed_frontier";
pub const REPLAY_ORACLE_RECONCILED_FRONTIER: &str = "bm_replay_oracle_reconciled_frontier";
pub const REPLAY_DURABLE_FRONTIER: &str = "bm_replay_durable_frontier";
pub const REPLAY_BUFFERED_SLOTS: &str = "bm_replay_buffered_slots";
pub const REPLAY_PARENT_STALL: &str = "bm_replay_parent_stall";
pub const REPLAY_LAG_SLOTS: &str = "bm_replay_lag_slots";
pub const REPLAY_SLOTS_PER_SEC: &str = "bm_replay_slots_per_sec";
pub const TIP_SLOTS_PER_SEC: &str = "bm_tip_slots_per_sec";
pub const CATCHUP_ETA_SECONDS: &str = "bm_catchup_eta_seconds";
pub const CATCHUP_PROGRESS_RATIO: &str = "bm_catchup_progress_ratio";
pub const CATCHUP_SECONDS: &str = "bm_catchup_seconds";
pub const REPLAY_SLOTS: &str = "bm_replay_slots_total";
pub const REPLAY_ENTRIES: &str = "bm_replay_entries_total";
pub const REPLAY_TRANSACTIONS: &str = "bm_replay_transactions_total";
pub const REPLAY_COMPLETED_SEEN: &str = "bm_replay_completed_seen_total";
pub const REPLAY_STALE_SETS: &str = "bm_replay_stale_sets_total";
pub const REPLAY_BUFFERED_DROPPED: &str = "bm_replay_buffered_dropped_total";
pub const REPLAY_HEARTBEAT: &str = "bm_replay_heartbeat_total";
pub const REPLAY_TAKE_SLOT_NS: &str = "bm_replay_take_slot_ns_total";
pub const REPLAY_PREPARE_SLOT_NS: &str = "bm_replay_prepare_slot_ns_total";
pub const REPLAY_SANITIZE_VERIFY_NS: &str = "bm_replay_sanitize_verify_ns_total";
pub const REPLAY_VOTE_SCAN_NS: &str = "bm_replay_vote_scan_ns_total";
pub const REPLAY_EXECUTE_NS: &str = "bm_replay_execute_ns_total";
pub const REPLAY_EXECUTE_CHECK_NS: &str = "bm_replay_execute_check_ns_total";
pub const REPLAY_EXECUTE_SVM_NS: &str = "bm_replay_execute_svm_ns_total";
pub const REPLAY_EXECUTE_COMMIT_NS: &str = "bm_replay_execute_commit_ns_total";
pub const REPLAY_COMMIT_COLLECT_NS: &str = "bm_replay_commit_collect_ns_total";
pub const REPLAY_APPLY_WRITES_NS: &str = "bm_replay_apply_writes_ns_total";
pub const REPLAY_FEED_DISPATCH_NS: &str = "bm_replay_feed_dispatch_ns_total";
pub const REPLAY_FINALIZE_SLOT_NS: &str = "bm_replay_finalize_slot_ns_total";
pub const REPLAY_EXECUTE_BATCHES: &str = "bm_replay_execute_batches_total";
pub const REPLAY_EXEC_GROUPS: &str = "bm_replay_exec_groups_total";
pub const REPLAY_APPLY_WRITES_CALLS: &str = "bm_replay_apply_writes_calls_total";
pub const REPLAY_STAGED_WRITES: &str = "bm_replay_staged_writes_total";
// Execution-parallelism bottleneck (the catch-up throughput ceiling). The
// critical path is the floor a perfect scheduler approaches, so PromQL derives
// the achievable ceiling as rate(execute_svm_ns)/rate(critical_path_svm_ns).
pub const REPLAY_CRITICAL_PATH_SVM_NS: &str = "bm_replay_critical_path_svm_ns_total";
// Phase 0 (agave-parity-throughput.md): the true-DAG critical path (longest
// weighted write-conflict chain) is the execute floor a continuous-dataflow
// scheduler (W4) approaches. True-DAG ceiling =
// rate(execute_svm_ns)/rate(critical_path_dag_ns) — >= the BSP ceiling above.
pub const REPLAY_CRITICAL_PATH_DAG_NS: &str = "bm_replay_critical_path_dag_ns_total";
// Phase 0: load fraction of SVM execution. rate(svm_load_ns)/rate(execute_svm_ns)
// is the share of execute time spent in the store load path — the hinge for
// whether the W2 read cache is a major lever or a rounding error.
pub const REPLAY_SVM_LOAD_NS: &str = "bm_replay_svm_load_ns_total";
pub const REPLAY_SVM_LOAD_COUNT: &str = "bm_replay_svm_load_count_total";
pub const REPLAY_SCHEDULE_LEVELS: &str = "bm_replay_schedule_levels_total";
// T0 (docs/design/replay-seal-throughput.md): the tx-granularity true-DAG
// critical path — per-transaction tasks (agave's actual unified-scheduler
// granularity) instead of per-entry lock unions. txdag ceiling =
// rate(execute_svm_ns)/rate(critical_path_txdag_ns); its gap over dag_ceiling
// sizes the T2 per-tx scheduler port. Per-tx weights are each entry's svm_ns
// split uniformly across its transactions (bm measures per-entry batches), so
// a heavy tx inside a mixed entry is smeared — an approximation, but the
// weight totals match the entry-DAG exactly.
pub const REPLAY_CRITICAL_PATH_TXDAG_NS: &str = "bm_replay_critical_path_txdag_ns_total";
// T0: previously-untimed feed-thread-serial residue, itemized. Together with
// the existing take/prepare/sanitize/execute/finalize counters these should
// account for ~the whole per-slot wall; what remains is genuine idle/gate wait.
pub const REPLAY_ENTRY_LOCKS_NS: &str = "bm_replay_entry_locks_ns_total";
pub const REPLAY_DAG_CALC_NS: &str = "bm_replay_dag_calc_ns_total";
pub const REPLAY_HARVEST_VOTES_NS: &str = "bm_replay_harvest_votes_ns_total";
pub const REPLAY_PREP_WORKER_NS: &str = "bm_replay_prep_worker_ns_total";
pub const REPLAY_PREP_HITS: &str = "bm_replay_prep_hits_total";
pub const REPLAY_PREP_MISSES: &str = "bm_replay_prep_misses_total";
pub const REPLAY_PREP_DISCARDED: &str = "bm_replay_prep_discarded_total";
pub const REPLAY_PREP_DEPTH: &str = "bm_replay_prep_depth";
pub const REPLAY_ORACLE_RECONCILE_NS: &str = "bm_replay_oracle_reconcile_ns_total";
pub const REPLAY_CHECKPOINT_SEAL_NS: &str = "bm_replay_checkpoint_seal_ns_total";
pub const REPLAY_HOUSEKEEPING_NS: &str = "bm_replay_housekeeping_ns_total";
pub const REPLAY_EXEC_POOL_THREADS: &str = "bm_replay_exec_pool_threads";
// Fatal-halt flag, labeled by cause (`bm_fatal{reason=...}`). Set to 1 the
// moment the feed declares a fatal divergence — BEFORE process exit — so the
// final scrape shows WHY even though the headline counters' periodic emission
// may never run again (audit Backlog #5).
pub const BM_FATAL: &str = "bm_fatal";

// ---- vote-driven fork choice (confirmation-gated selection) ----
pub const FORKCHOICE_CONFIRMED_TIP: &str = "bm_forkchoice_confirmed_tip";
pub const FORKCHOICE_TRACKED_SLOTS: &str = "bm_forkchoice_tracked_slots";
pub const REPLAY_GATE_WAITING: &str = "bm_replay_gate_waiting";
// Gate-progress diagnostics — why the frontier is (or isn't) releasing. Sampled
// every cadence (not only on the 180s wedge warning).
pub const FORKCHOICE_HEAVIEST_TIP: &str = "bm_forkchoice_heaviest_tip";
pub const FORKCHOICE_THRESHOLD_STAKE: &str = "bm_forkchoice_threshold_stake";
pub const FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE: &str =
    "bm_forkchoice_heaviest_child_subtree_stake";
pub const REPLAY_HARVEST_WINDOW_BUFFERED: &str = "bm_replay_harvest_window_buffered";
pub const REPLAY_FIRST_GAP_ABOVE_FRONTIER: &str = "bm_replay_first_gap_above_frontier";
pub const REPLAY_FRONTIER_STALL_SECONDS: &str = "bm_replay_frontier_stall_seconds";

// ---- vote oracle (bank-hash reconciliation) ----
pub const BANKHASH_MATCHED: &str = "bm_bankhash_matched_total";
pub const BANKHASH_MISMATCHED: &str = "bm_bankhash_mismatched_total";
pub const BANKHASH_CLUSTER_ONLY: &str = "bm_bankhash_cluster_only_total";
pub const BANKHASH_DISAGREEMENTS: &str = "bm_bankhash_cluster_disagreements_total";
pub const BANKHASH_PENDING: &str = "bm_bankhash_pending";
pub const BANKHASH_COMPUTED: &str = "bm_bankhash_computed_total";
pub const BANKHASH_RECONCILED: &str = "bm_bankhash_reconciled_total";
pub const BANKHASH_COMPUTED_UNRECONCILED: &str = "bm_bankhash_computed_unreconciled_total";
pub const BANKHASH_OLDEST_UNRECONCILED: &str = "bm_bankhash_oldest_unreconciled_slot";

// ---- overlay (write buffer + flush worker) ----
pub const OVERLAY_HOT_ACCOUNTS: &str = "bm_overlay_hot_accounts";
pub const OVERLAY_FLUSH_BACKLOG: &str = "bm_overlay_flush_backlog";
pub const OVERLAY_FLUSH_ERROR: &str = "bm_overlay_flush_error";
pub const OVERLAY_SLOTS_COMMITTED: &str = "bm_overlay_slots_committed_total";
pub const OVERLAY_ACCOUNTS_WRITTEN: &str = "bm_overlay_accounts_written_total";
// ---- delta tier (bounded slab/free-list store; in-place slot reuse) ----
pub const OVERLAY_DELTA_SEGMENTS: &str = "bm_overlay_delta_segments";
pub const OVERLAY_DELTA_ALIVE_BYTES: &str = "bm_overlay_delta_alive_bytes";
pub const OVERLAY_DELTA_CAPACITY_BYTES: &str = "bm_overlay_delta_capacity_bytes";
// Bounded-delta health (docs/design/bounded-slab-delta.md "Storage metrics").
pub const OVERLAY_DELTA_OCCUPIED_SLOT_BYTES: &str = "bm_overlay_delta_occupied_slot_bytes";
pub const OVERLAY_DELTA_PENDING_FREE_BYTES: &str = "bm_overlay_delta_pending_free_bytes";
pub const OVERLAY_DELTA_ALLOCATIONS: &str = "bm_overlay_delta_allocations_total";
pub const OVERLAY_DELTA_REUSED_ALLOCATIONS: &str = "bm_overlay_delta_reused_allocations_total";
pub const OVERLAY_DELTA_READ_RETRIES: &str = "bm_overlay_delta_read_retries_total";
pub const OVERLAY_FLUSH_COMMIT_NS: &str = "bm_overlay_flush_commit_ns_total";
pub const STORE_DISK_AVAILABLE_BYTES: &str = "bm_store_disk_available_bytes";
pub const REPLAY_VOTE_TIMESTAMP_NS: &str = "bm_replay_vote_timestamp_ns_total";
// ---- overlay read path (Phase 0 hot-vs-base split + W2 read-cache effect) ----
// get_hot: served from the current slot's hot write buffer. get_base: fell
// through to the base store. base_cache_hit/miss: of the base reads, how many
// the W2 read cache served (hit) vs went to the mmap base + parse (miss).
pub const OVERLAY_GET_HOT: &str = "bm_overlay_get_hot_total";
pub const OVERLAY_GET_BASE: &str = "bm_overlay_get_base_total";
pub const OVERLAY_BASE_CACHE_HIT: &str = "bm_overlay_base_cache_hit_total";
pub const OVERLAY_BASE_CACHE_MISS: &str = "bm_overlay_base_cache_miss_total";
pub const OVERLAY_BASE_CACHE_EVICTS: &str = "bm_overlay_base_cache_evicts_total";
// base_cache_seed: durable accounts handed straight to the read cache when
// evicted from the hot map (warm hand-off) — the value the account is written
// with, so the next reader hits instead of faulting the mmap + re-materializing.
pub const OVERLAY_BASE_CACHE_SEED: &str = "bm_overlay_base_cache_seed_total";

/// Register HELP/TYPE metadata for every replay metric. Call once, after the
/// global recorder is installed.
pub fn describe() {
    describe_gauge!(
        REPLAY_CURRENT_SLOT,
        "Replay frontier — the slot bm has replayed up to"
    );
    describe_gauge!(
        REPLAY_EXECUTED_FRONTIER,
        "Highest slot executed and sealed into the in-process account store"
    );
    describe_gauge!(
        REPLAY_ORACLE_RECONCILED_FRONTIER,
        "Highest slot whose exact computed bank hash matched the cluster-attested hash"
    );
    describe_gauge!(
        REPLAY_DURABLE_FRONTIER,
        "Highest slot captured by a synced checksummed COW store generation"
    );
    describe_gauge!(
        REPLAY_BUFFERED_SLOTS,
        "Slots received but waiting for parent-contiguous replay"
    );
    describe_gauge!(
        REPLAY_PARENT_STALL,
        "1 if replay made no forward progress over the last interval while buffered slots wait on a missing parent (a real repair-gated wedge, not normal catch-up)"
    );
    describe_gauge!(
        REPLAY_LAG_SLOTS,
        "Slots between bm's replay frontier and the gossip-vote tip proxy"
    );
    describe_gauge!(
        REPLAY_SLOTS_PER_SEC,
        "Smoothed replay throughput in slots/second, computed in-process at the replay log cadence"
    );
    describe_gauge!(
        TIP_SLOTS_PER_SEC,
        "Smoothed gossip-vote tip advance rate in slots/second"
    );
    describe_gauge!(
        CATCHUP_ETA_SECONDS,
        "Estimated seconds until replay catches the gossip-vote tip proxy; +Inf when replay is not gaining"
    );
    describe_gauge!(
        CATCHUP_PROGRESS_RATIO,
        "Replay progress from snapshot slot to gossip-vote tip proxy, clamped to [0, 1]"
    );
    describe_gauge!(
        CATCHUP_SECONDS,
        "Wall-clock seconds from replay-feed start until first reaching the caught-up lag threshold"
    );
    describe_counter!(REPLAY_SLOTS, "Slots replayed");
    describe_counter!(REPLAY_ENTRIES, "Entries replayed");
    describe_counter!(REPLAY_TRANSACTIONS, "Transactions replayed");
    describe_counter!(
        REPLAY_COMPLETED_SEEN,
        "SlotComplete signals the feed observed (ingest rate)"
    );
    describe_counter!(REPLAY_STALE_SETS, "Completions for already-replayed slots");
    describe_counter!(
        REPLAY_BUFFERED_DROPPED,
        "Buffered reorder hints dropped past the cap (replay permanently behind)"
    );
    describe_counter!(REPLAY_HEARTBEAT, "Replay feed loop iterations (liveness)");
    describe_counter!(
        REPLAY_TAKE_SLOT_NS,
        "Nanoseconds spent taking and decoding completed slots from the shred window"
    );
    describe_counter!(
        REPLAY_PREPARE_SLOT_NS,
        "Nanoseconds spent preparing per-slot sysvars and SVM slot state"
    );
    describe_counter!(
        REPLAY_SANITIZE_VERIFY_NS,
        "Feed-thread nanoseconds spent sanitizing entries; on prep hits this is exact dynamic ALT loading only because static sanitize/signature verification already ran on bmReplayPrep"
    );
    describe_counter!(
        REPLAY_VOTE_SCAN_NS,
        "Nanoseconds spent harvesting bank-hash votes from sanitized transactions"
    );
    describe_counter!(
        REPLAY_EXECUTE_NS,
        "Nanoseconds spent executing entry batches across all replayed slots"
    );
    describe_counter!(
        REPLAY_EXECUTE_CHECK_NS,
        "Nanoseconds spent building SVM transaction check results"
    );
    describe_counter!(
        REPLAY_EXECUTE_SVM_NS,
        "Nanoseconds spent inside SVM load_and_execute_sanitized_transactions"
    );
    describe_counter!(
        REPLAY_EXECUTE_COMMIT_NS,
        "Nanoseconds spent committing SVM processing results into the overlay"
    );
    describe_counter!(
        REPLAY_COMMIT_COLLECT_NS,
        "Nanoseconds spent collecting writable account outputs from SVM results"
    );
    describe_counter!(
        REPLAY_APPLY_WRITES_NS,
        "Nanoseconds spent applying staged account writes to bankhash + overlay"
    );
    describe_counter!(
        REPLAY_FEED_DISPATCH_NS,
        "Nanoseconds of feed-thread-serial dispatch-loop work (recv-excluded: profile \
         accumulation + scheduler finish + dispatch) on the dataflow path. \
         feed_dispatch_fraction = rate(feed_dispatch_ns)/rate(execute_ns) is the slot-wall \
         fraction the single feed thread still serializes after S2 (the S4 pipeline target)"
    );
    describe_counter!(
        REPLAY_FINALIZE_SLOT_NS,
        "Nanoseconds spent finalizing slot fees/sysvars and computing bank hash"
    );
    describe_counter!(REPLAY_EXECUTE_BATCHES, "Entry batches executed by SVM");
    describe_counter!(
        REPLAY_EXEC_GROUPS,
        "Non-conflicting entry groups committed (PromQL: batches/groups = avg group size)"
    );
    describe_counter!(
        REPLAY_APPLY_WRITES_CALLS,
        "ReplayDriver apply_writes calls that staged at least one account"
    );
    describe_counter!(
        REPLAY_STAGED_WRITES,
        "Account writes staged into the replay overlay before account-store flush"
    );
    describe_counter!(
        REPLAY_CRITICAL_PATH_SVM_NS,
        "Nanoseconds on the per-level SVM critical path (slowest entry per level, summed); the execute floor a perfect scheduler approaches. Ceiling = rate(execute_svm_ns)/rate(critical_path_svm_ns)"
    );
    describe_counter!(
        REPLAY_CRITICAL_PATH_DAG_NS,
        "Nanoseconds on the true-DAG critical path (longest weighted write-conflict chain); the execute floor a continuous-dataflow scheduler (W4) approaches. True-DAG ceiling = rate(execute_svm_ns)/rate(critical_path_dag_ns), >= the BSP ceiling"
    );
    describe_counter!(
        REPLAY_SVM_LOAD_NS,
        "Nanoseconds within execute_svm_ns spent in the store load path (SVM callback OverlayStore::get). Load fraction = rate(svm_load_ns)/rate(execute_svm_ns) sizes the W2 read cache"
    );
    describe_counter!(
        REPLAY_SVM_LOAD_COUNT,
        "Account loads serviced through the SVM callback (PromQL: svm_load_ns/svm_load_count = avg load latency)"
    );
    describe_counter!(
        REPLAY_SCHEDULE_LEVELS,
        "Dependency levels the parallel scheduler produced (summed across slots); more levels per slot = more serialization, less parallelism"
    );
    describe_counter!(
        REPLAY_CRITICAL_PATH_TXDAG_NS,
        "Nanoseconds on the tx-granularity true-DAG critical path (per-transaction tasks, agave's unified-scheduler granularity, vs bm's per-entry lock unions). txdag ceiling = rate(execute_svm_ns)/rate(critical_path_txdag_ns); the gap over the entry dag_ceiling sizes the T2 per-tx scheduler port. Per-tx weights = entry svm_ns split uniformly (approximation; totals match the entry DAG)"
    );
    describe_counter!(
        REPLAY_ENTRY_LOCKS_NS,
        "Nanoseconds building per-entry + per-tx account-lock sets in the serial Phase-1 prefix (T0 residue itemization)"
    );
    describe_counter!(
        REPLAY_DAG_CALC_NS,
        "Nanoseconds computing the entry- and tx-granularity DAG critical paths after execute; bmReplayStats worker time by default, feed-serial with REPLAY_DAG_CALC=inline or queue saturation"
    );
    describe_counter!(
        REPLAY_HARVEST_VOTES_NS,
        "Nanoseconds harvesting confirming votes from buffered descendant blocks (second deshred + vote parse); worker time by default, feed-serial with REPLAY_HARVEST=inline"
    );
    describe_counter!(
        REPLAY_PREP_WORKER_NS,
        "Elapsed wall nanoseconds the cross-slot prep worker spent deshredding, statically sanitizing, and verifying future slots"
    );
    describe_counter!(
        REPLAY_PREP_HITS,
        "Selected slots served by cross-slot prep without feed-side deshred/static sanitize/verify"
    );
    describe_counter!(
        REPLAY_PREP_MISSES,
        "Selected slots not ready in cross-slot prep and replayed through the inline path"
    );
    describe_counter!(
        REPLAY_PREP_DISCARDED,
        "Prepared slots discarded because the frontier passed them or a newer prep replaced them"
    );
    describe_gauge!(
        REPLAY_PREP_DEPTH,
        "Prepared future slots currently cached for the replay feed"
    );
    describe_counter!(
        REPLAY_ORACLE_RECONCILE_NS,
        "Nanoseconds recording the computed bank hash + tallying this block's votes in the oracle after each slot (serial on the feed thread)"
    );
    describe_counter!(
        REPLAY_CHECKPOINT_SEAL_NS,
        "Nanoseconds serializing the pending-oracle checkpoint blob and handing the sealed slot to the flush worker (serial on the feed thread; the durability itself is async)"
    );
    describe_counter!(
        REPLAY_HOUSEKEEPING_NS,
        "Nanoseconds of post-commit housekeeping per slot (set_slot, flush-error check, prefilter root, window prune, fork-choice root, harvested retain)"
    );
    describe_gauge!(
        REPLAY_EXEC_POOL_THREADS,
        "Threads in the parallel SVM execution pool (utilization = rate(execute_ns)/(threads*1e9))"
    );

    describe_gauge!(
        FORKCHOICE_CONFIRMED_TIP,
        "Highest slot the cluster has duplicate-confirmed (52% stake) on the canonical chain from the replay frontier"
    );
    describe_gauge!(
        FORKCHOICE_TRACKED_SLOTS,
        "Slots tracked in the fork-choice tree (completed blocks above the frontier)"
    );
    describe_gauge!(
        REPLAY_GATE_WAITING,
        "1 when replay is holding at the frontier because no child has duplicate-confirmed yet (benign confirmation wait, not a wedge)"
    );
    describe_gauge!(
        FORKCHOICE_HEAVIEST_TIP,
        "Highest slot on the heaviest (most-voted) chain from root; heaviest_tip - confirmed_tip is the confirmation lead"
    );
    describe_gauge!(
        FORKCHOICE_THRESHOLD_STAKE,
        "Confirmation cutoff stake (total_active_stake * 0.52); a child confirms once its subtree stake exceeds this"
    );
    describe_gauge!(
        FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE,
        "Subtree-voted stake of the frontier's heaviest child; vs threshold_stake shows how close the gate is to releasing"
    );
    describe_gauge!(
        REPLAY_HARVEST_WINDOW_BUFFERED,
        "Completed descendant blocks buffered in (frontier, frontier+HARVEST_WINDOW] that carry the votes confirming the frontier's child"
    );
    describe_gauge!(
        REPLAY_FIRST_GAP_ABOVE_FRONTIER,
        "First missing slot above the frontier within the harvest window (what repair must land to confirm the child); 0 = no gap"
    );
    describe_gauge!(
        REPLAY_FRONTIER_STALL_SECONDS,
        "Seconds since the replay frontier last advanced (benign during confirmation waits; a wedge near STALL_WEDGE_TIMEOUT=180s)"
    );

    describe_gauge!(
        BM_FATAL,
        "1 when the replay feed declared a fatal halt, labeled by reason (bank_hash_mismatch, svm_panic, ambiguous_parent, ...); absent otherwise"
    );
    describe_counter!(
        BANKHASH_MATCHED,
        "Bank hashes reconciled against cluster votes"
    );
    describe_counter!(
        BANKHASH_MISMATCHED,
        "Bank-hash mismatches (must stay 0; fatal). Emitted AT reconciliation time on the fatal path, not only at the periodic cadence"
    );
    describe_counter!(
        BANKHASH_CLUSTER_ONLY,
        "Slots the cluster attested but bm never computed"
    );
    describe_counter!(
        BANKHASH_DISAGREEMENTS,
        "Slots that accrued votes for more than one hash (diagnostic)"
    );
    describe_gauge!(
        BANKHASH_PENDING,
        "Slots awaiting their computed/cluster counterpart. ~1 in steady state is HEALTHY: the freshest computed slot whose >=52% confirming votes (carried in later blocks) have not been replayed yet; it reconciles a beat later. Concerning only if it grows unbounded (votes never arriving) or sits at 0 during replay (oracle inert)"
    );
    describe_counter!(
        BANKHASH_COMPUTED,
        "Computed bank hashes accepted by the oracle, including the trusted initial head seed (coverage denominator)"
    );
    describe_counter!(
        BANKHASH_RECONCILED,
        "Computed bank hashes exactly reconciled against a cluster-attested hash"
    );
    describe_counter!(
        BANKHASH_COMPUTED_UNRECONCILED,
        "Computed hashes dropped only after the explicit oracle retention bound without exact reconciliation"
    );
    describe_gauge!(
        BANKHASH_OLDEST_UNRECONCILED,
        "Oldest computed slot still waiting for exact oracle reconciliation; 0 when none"
    );

    describe_gauge!(
        OVERLAY_HOT_ACCOUNTS,
        "Accounts in the overlay hot write buffer"
    );
    describe_gauge!(
        OVERLAY_FLUSH_BACKLOG,
        "Pending slot commits in the flush queue (replay outrunning the delta flush)"
    );
    describe_gauge!(
        OVERLAY_FLUSH_ERROR,
        "1 if the flush worker has failed (replay halts)"
    );
    describe_counter!(
        OVERLAY_SLOTS_COMMITTED,
        "Slots committed to the append-delta base"
    );
    describe_counter!(
        OVERLAY_ACCOUNTS_WRITTEN,
        "Account writes committed to the append-delta base"
    );
    describe_gauge!(
        OVERLAY_DELTA_SEGMENTS,
        "Live mmap'd delta segment files (bounded by shrink)"
    );
    describe_gauge!(
        OVERLAY_DELTA_ALIVE_BYTES,
        "Live (non-superseded) account record bytes in the delta tier"
    );
    describe_gauge!(
        OVERLAY_DELTA_CAPACITY_BYTES,
        "Total mapped capacity across delta segments (plateaus toward the live set under in-place reuse)"
    );
    describe_gauge!(
        OVERLAY_DELTA_OCCUPIED_SLOT_BYTES,
        "Slab bytes occupied by live records (incl. per-slot slack); occupied_slot_bytes - alive_bytes is slab fragmentation"
    );
    describe_gauge!(
        OVERLAY_DELTA_PENDING_FREE_BYTES,
        "Retired slots not yet reusable because reader epochs have not drained; should not trend upward"
    );
    describe_counter!(
        OVERLAY_DELTA_ALLOCATIONS,
        "Delta slot allocations (reuse denominator)"
    );
    describe_counter!(
        OVERLAY_DELTA_REUSED_ALLOCATIONS,
        "Delta slot allocations served from the free-list; reused/allocations is the reuse ratio"
    );
    describe_counter!(
        OVERLAY_DELTA_READ_RETRIES,
        "Optimistic delta read retries; near-zero healthy, growth indicates reuse/read contention"
    );
    describe_counter!(
        OVERLAY_FLUSH_COMMIT_NS,
        "Nanoseconds committing flushed slots into the mutable delta; detects storage sliding before backlog explodes"
    );
    describe_gauge!(
        STORE_DISK_AVAILABLE_BYTES,
        "Filesystem runway before delta segment allocation would fail"
    );
    describe_counter!(
        REPLAY_VOTE_TIMESTAMP_NS,
        "Nanoseconds in the WS1 in-RAM vote-timestamp path; confirms the old serial vote-account store scan is gone"
    );
    describe_counter!(
        OVERLAY_GET_HOT,
        "Overlay reads served from the current slot's hot write buffer"
    );
    describe_counter!(
        OVERLAY_GET_BASE,
        "Overlay reads that fell through to the base store (read-cache candidates)"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_HIT,
        "Base reads served by the W2 read cache (Arc-clone, no re-deserialize)"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_MISS,
        "Base reads that missed the W2 read cache (mmap base read + parse)"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_EVICTS,
        "Entries evicted from the W2 read cache by the sampled-LRU evictor"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_SEED,
        "Durable accounts seeded into the read cache on hot-map eviction (warm hand-off)"
    );
}
