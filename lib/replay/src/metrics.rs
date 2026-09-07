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
pub const REPLAY_EXECUTED_FRONTIER: &str = "bm_replay_executed_frontier";
pub const REPLAY_ORACLE_RECONCILED_FRONTIER: &str = "bm_replay_oracle_reconciled_frontier";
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
/// Sibling block-version completions: a slot completing whose set-0 merkle
/// root differs from its first-completed version (Phase 1 / P0-10 evidence).
pub const REPLAY_SIBLING_COMPLETIONS: &str = "bm_replay_sibling_completions_total";
// Observer-bank registry (Phase 2): retention envelope + delta-union bytes.
pub const OBSERVER_PENDING_BANKS: &str = "bm_replay_observer_pending_banks";
pub const OBSERVER_DEAD_LEDGER: &str = "bm_replay_observer_dead_ledger";
pub const OBSERVER_EVICTED_TOTAL: &str = "bm_replay_observer_evicted_total";
pub const OBSERVER_SUPERSEDED_TOTAL: &str = "bm_replay_observer_superseded_total";
pub const OBSERVER_SCRATCH_BYTES: &str = "bm_replay_observer_scratch_bytes";
pub const OBSERVER_MAX_BRANCH_DEPTH: &str = "bm_replay_observer_max_branch_depth";
// Speculative sibling execution (Phase 2): Wait-state observer banks.
pub const SPECULATIVE_EXECUTED: &str = "bm_replay_speculative_executed_total";
pub const SPECULATIVE_FAILED: &str = "bm_replay_speculative_failed_total";
pub const SPECULATIVE_SKIPPED: &str = "bm_replay_speculative_skipped_total";
pub const SPECULATIVE_HASH_AGREE: &str = "bm_replay_speculative_hash_agree_total";
pub const SPECULATIVE_HASH_DISAGREE: &str = "bm_replay_speculative_hash_disagree_total";
// Shadow HSF selector (Phase 3 groundwork, evidence mode).
pub const SHADOW_HSF_BEST_SLOT: &str = "bm_replay_shadow_hsf_best_slot";
pub const SHADOW_HSF_TRANSITIONS: &str = "bm_replay_shadow_hsf_transitions_total";
pub const SHADOW_HSF_AGREE: &str = "bm_replay_shadow_hsf_agree_total";
pub const SHADOW_HSF_DIVERGE: &str = "bm_replay_shadow_hsf_diverge_total";
pub const SHADOW_PROCESSED_SLOT: &str = "bm_replay_shadow_processed_slot";
pub const SHADOW_PROCESSED_SELECTED: &str = "bm_replay_shadow_processed_selected_total";
pub const SHADOW_VETO_RECENT: &str = "bm_replay_shadow_veto_recent_total";
pub const SHADOW_VETO_VOTED: &str = "bm_replay_shadow_veto_voted_total";
pub const SHADOW_VETO_LOCKOUT: &str = "bm_replay_shadow_veto_lockout_total";
pub const SHADOW_VETO_THRESHOLD: &str = "bm_replay_shadow_veto_threshold_total";
pub const SHADOW_SWITCH_REFUSED: &str = "bm_replay_shadow_switch_refused_total";
pub const SHADOW_SWITCH_PROOFS: &str = "bm_replay_shadow_switch_proof_total";
pub const REPLAY_COST_ADMISSION_REJECTED: &str = "bm_replay_cost_admission_rejected_total";
pub const REPLAY_COST_ACTUAL_REJECTED: &str = "bm_replay_cost_actual_rejected_total";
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
// The true-DAG critical path (longest weighted write-conflict chain) is the
// execute floor the dataflow scheduler approaches. True-DAG ceiling =
// rate(execute_svm_ns)/rate(critical_path_dag_ns).
pub const REPLAY_CRITICAL_PATH_DAG_NS: &str = "bm_replay_critical_path_dag_ns_total";
// Phase 0: load fraction of SVM execution. rate(svm_load_ns)/rate(execute_svm_ns)
// is the share of execute time spent in the store load path — the hinge for
// whether the W2 read cache is a major lever or a rounding error.
pub const REPLAY_SVM_LOAD_NS: &str = "bm_replay_svm_load_ns_total";
pub const REPLAY_SVM_LOAD_COUNT: &str = "bm_replay_svm_load_count_total";
// T0: previously-untimed feed-thread-serial residue, itemized. Together with
// the existing take/prepare/sanitize/execute/finalize counters these should
// account for ~the whole per-slot wall; what remains is genuine idle/gate wait.
pub const REPLAY_ENTRY_LOCKS_NS: &str = "bm_replay_entry_locks_ns_total";
pub const REPLAY_DAG_CALC_NS: &str = "bm_replay_dag_calc_ns_total";
pub const REPLAY_HARVEST_VOTES_NS: &str = "bm_replay_harvest_votes_ns_total";
pub const REPLAY_ORACLE_RECONCILE_NS: &str = "bm_replay_oracle_reconcile_ns_total";
pub const REPLAY_PROMOTE_SCRATCH_NS: &str = "bm_replay_promote_scratch_ns_total";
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
pub const REPLAY_GATE_WAITING: &str = "bm_replay_gate_waiting"; // Gate-progress diagnostics — why the frontier is (or isn't) releasing. Sampled
// every cadence (not only on the 180s wedge warning).
pub const FORKCHOICE_HEAVIEST_TIP: &str = "bm_forkchoice_heaviest_tip";
pub const FORKCHOICE_THRESHOLD_STAKE: &str = "bm_forkchoice_threshold_stake";
pub const FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE: &str =
    "bm_forkchoice_heaviest_child_subtree_stake";
// Votes credited zero stake because their slot's epoch has no catalog context
// (agave heaviest_subtree_fork_choice.rs:1073-1077 parity; raw harvested votes
// can name arbitrary slots).
pub const FORKCHOICE_UNKNOWN_EPOCH_VOTES: &str = "bm_forkchoice_unknown_epoch_votes_total";
pub const REPLAY_HARVEST_WINDOW_BUFFERED: &str = "bm_replay_harvest_window_buffered";
pub const REPLAY_FIRST_GAP_ABOVE_FRONTIER: &str = "bm_replay_first_gap_above_frontier";
pub const REPLAY_FRONTIER_STALL_SECONDS: &str = "bm_replay_frontier_stall_seconds";

// ---- cluster optimistic confirmation (agave `confirmed` semantics) ----
// Exact-`(slot, hash)` >2/3 crossings published by the commitment tracker,
// event-driven at publication (both the feed's commit path and the gossip
// vote listener publish).
pub const CLUSTER_CONFIRMED_TOTAL: &str = "bm_replay_cluster_confirmed_total";
pub const CLUSTER_CONFIRMED_TIP: &str = "bm_replay_cluster_confirmed_tip";
pub const CLUSTER_CONFIRMED_PENDING: &str = "bm_replay_cluster_confirmed_pending";
/// committed frontier − cluster-confirmed tip: how far Solana's `confirmed`
/// trails bm's own frontier (positive while votes lag; 0 when caught up).
pub const CLUSTER_CONFIRMED_LAG_SLOTS: &str = "bm_replay_cluster_confirmed_lag_slots";
pub const CLUSTER_FINALIZED_TIP: &str = "bm_replay_cluster_finalized_tip";
pub const CLUSTER_FINALIZED_LAG_SLOTS: &str = "bm_replay_cluster_finalized_lag_slots";

// ---- retained confirmation evidence admission ----
pub const COMMITMENT_CAPACITY_REJECTED: &str = "bm_replay_commitment_capacity_rejected_total";
pub const COMMITMENT_RETAINED_ENTRIES: &str = "bm_replay_commitment_retained_entries";
pub const COMMITMENT_INTAKE_ENTRIES: &str = "bm_replay_commitment_intake_entries";
pub const COMMITMENT_RESERVED_BYTES: &str = "bm_replay_commitment_reserved_bytes";
pub const RETAINED_BYTES: &str = "bm_replay_retained_bytes";
pub const GOSSIP_RETAINED_ENTRIES: &str = "bm_replay_gossip_retained_entries";
pub const GOSSIP_CAPACITY_DROPPED: &str = "bm_replay_gossip_capacity_dropped_total";
pub const GOSSIP_ADMISSION_REJECTED: &str = "bm_replay_gossip_admission_rejected_total";

// ---- RAM confirmed chain (observer-bank Phase 4) ----
pub const CONFIRMED_CHAIN_TIP: &str = "bm_replay_confirmed_chain_tip";
pub const CONFIRMED_CHAIN_LEN: &str = "bm_replay_confirmed_chain_len";
pub const CONFIRMED_PENDING_ROOT: &str = "bm_replay_confirmed_pending_root";
pub const CONFIRMED_CROSS_EPOCH: &str = "bm_replay_confirmed_cross_epoch_total";
pub const CONFIRMED_VIOLATION: &str = "bm_replay_confirmed_violation_total";
pub const OVERLAY_UNSEALED_SLOTS: &str = "bm_replay_overlay_unsealed_slots";
pub const ALT_TX_NOT_PROCESSED: &str = "bm_replay_alt_tx_notprocessed_total";

// ---- epoch boundary (feature transitions) ----
/// Core-BPF migration/upgrade failures at an epoch boundary. agave
/// warns-and-continues on these (bank.rs:5726-5730, 5748-5752, 5677-5681,
/// 5690-5691) — bm reproduces that as a documented exception to the
/// hard-error rule, surfaced here instead of a halt.
pub const CORE_BPF_MIGRATION_FAILED: &str = "bm_replay_core_bpf_migration_failed_total";

// ---- vote oracle (bank-hash reconciliation) ----
pub const REPLAY_VOTE_CANDIDATES: &str = "bm_replay_vote_candidates_total";
pub const BANKHASH_ORACLE_INTAKE: &str = "bm_bankhash_oracle_intake_total";
pub const BANKHASH_MATCHED: &str = "bm_bankhash_matched_total";
pub const BANKHASH_MISMATCHED: &str = "bm_bankhash_mismatched_total";
pub const BANKHASH_CLUSTER_ONLY: &str = "bm_bankhash_cluster_only_total";
pub const BANKHASH_DISAGREEMENTS: &str = "bm_bankhash_cluster_disagreements_total";
pub const BANKHASH_PENDING: &str = "bm_bankhash_pending";
pub const BANKHASH_COMPUTED_PENDING: &str = "bm_bankhash_computed_pending";
pub const BANKHASH_CONFIRMED_CLUSTER_PENDING: &str = "bm_bankhash_confirmed_cluster_pending";
pub const BANKHASH_ORACLE_FLOOR: &str = "bm_bankhash_oracle_floor_slot";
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
pub const OVERLAY_DELTA_ALLOCATIONS: &str = "bm_overlay_delta_allocations_total";
pub const OVERLAY_DELTA_REUSED_ALLOCATIONS: &str = "bm_overlay_delta_reused_allocations_total";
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
// base_cache_seed: successfully flushed accounts handed straight to the read
// cache as they leave the hot map, so the next reader avoids rematerializing the
// durable delta record.
pub const OVERLAY_BASE_CACHE_SEED: &str = "bm_overlay_base_cache_seed_total";

/// Register HELP/TYPE metadata for every replay metric. Call once, after the
/// global recorder is installed.
pub fn describe() {
    describe_gauge!(
        REPLAY_EXECUTED_FRONTIER,
        "Highest slot executed and sealed into the canonical-writer queue"
    );
    describe_gauge!(
        REPLAY_ORACLE_RECONCILED_FRONTIER,
        "Highest slot whose exact computed bank hash matched the cluster-attested hash"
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
        CORE_BPF_MIGRATION_FAILED,
        "Epoch-boundary core-BPF migration/upgrade failures (agave warns-and-continues; \
         documented log-and-continue exception)"
    );
    describe_counter!(
        REPLAY_COMPLETED_SEEN,
        "SlotComplete signals the feed observed (ingest rate)"
    );
    describe_counter!(REPLAY_STALE_SETS, "Completions for already-replayed slots");
    describe_counter!(
        REPLAY_SIBLING_COMPLETIONS,
        "Completions of a conflicting block version (differing set-0 merkle root) of an already-completed slot"
    );
    describe_gauge!(
        OBSERVER_PENDING_BANKS,
        "Pending speculative candidates in the registry, excluding frozen banks"
    );
    describe_gauge!(
        OBSERVER_DEAD_LEDGER,
        "Dead-bank evidence ledger entries (superseded + evicted, bounded)"
    );
    describe_counter!(
        OBSERVER_EVICTED_TOTAL,
        "Observer banks dropped by retention eviction (liveness-affecting only)"
    );
    describe_counter!(
        OBSERVER_SUPERSEDED_TOTAL,
        "Observer candidates superseded by canonical-frontier advance"
    );
    describe_gauge!(
        OBSERVER_SCRATCH_BYTES,
        "Conservatively charged retained bytes, including frozen views, anchor preimages, branch state and metadata; not process RSS"
    );
    describe_gauge!(
        OBSERVER_MAX_BRANCH_DEPTH,
        "Longest executable retained account-parent chain; maximum depth 512 is enforced before execution"
    );
    describe_counter!(
        SPECULATIVE_EXECUTED,
        "Primary or sibling observer banks executed and retained frozen during Wait; never promoted"
    );
    describe_counter!(
        SPECULATIVE_FAILED,
        "Speculative candidates rejected by block validation or actual cost admission; infrastructure faults and panics remain fatal"
    );
    describe_counter!(
        SPECULATIVE_SKIPPED,
        "Speculative attempts deferred by eligibility or retention capacity, without declaring a dead bank"
    );
    describe_counter!(
        SPECULATIVE_HASH_AGREE,
        "Frozen speculative hashes equal to the canonical computed hash at the same slot"
    );
    describe_counter!(
        SPECULATIVE_HASH_DISAGREE,
        "Frozen speculative hashes differing from the canonical computed hash at the same slot (expected for genuine duplicate versions)"
    );
    describe_gauge!(
        SHADOW_HSF_BEST_SLOT,
        "Vendored HSF's best-overall slot, fed only successfully replayed votes (shadow; never consumed)"
    );
    describe_counter!(
        SHADOW_HSF_TRANSITIONS,
        "Shadow HSF best-overall transitions (seed-root-relative)"
    );
    describe_counter!(
        SHADOW_HSF_AGREE,
        "Differential samples where the shadow HSF best equals the latch-committed frontier"
    );
    describe_counter!(
        SHADOW_HSF_DIVERGE,
        "Differential samples where the shadow HSF best differs from the latch frontier (the Tower filter's input, not a defect)"
    );
    describe_gauge!(
        SHADOW_PROCESSED_SLOT,
        "The shadow Tower's last-voted (votable) slot — the would-be processed bank; never consumed"
    );
    describe_counter!(
        SHADOW_PROCESSED_SELECTED,
        "Shadow Tower selections passed (votable candidates voted by the session-local tower)"
    );
    describe_counter!(
        SHADOW_VETO_RECENT,
        "Shadow Tower recent-check vetoes (candidate not newer than the last vote/root)"
    );
    describe_counter!(
        SHADOW_VETO_VOTED,
        "Shadow Tower has-voted vetoes (candidate already in the tower)"
    );
    describe_counter!(
        SHADOW_VETO_LOCKOUT,
        "Shadow Tower lockout vetoes (an ancestor is in the tower's lockout window)"
    );
    describe_counter!(
        SHADOW_VETO_THRESHOLD,
        "Shadow Tower vote-threshold vetoes (depth-8 FailedThreshold decisions; the shallow 4/5-depth experiment checks are log-only upstream)"
    );
    describe_counter!(
        SHADOW_SWITCH_REFUSED,
        "Shadow Tower diverging switches the assembled switch proof could not justify (FailedSwitchThreshold / duplicate rollback)"
    );
    describe_counter!(
        SHADOW_SWITCH_PROOFS,
        "Shadow Tower diverging switches taken WITH an assembled switch proof (gossip + replayed latest frozen votes over the vendored predicate)"
    );
    describe_counter!(
        REPLAY_COST_ADMISSION_REJECTED,
        "Slots whose estimated block-cost admission failed CostTracker::try_add \
         (evidence mode on the single-fork runtime; agave replay fails block verification)"
    );
    describe_counter!(
        REPLAY_COST_ACTUAL_REJECTED,
        "Slots whose ACTUAL executed costs exceeded the block budget (agave's dead-slot rule; \
         canonical evidence-mode, speculative banks die)"
    );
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
        "Feed-thread nanoseconds spent sanitizing entries before deferred signature verification"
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
        "Entries committed by dataflow replay handlers"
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
        REPLAY_CRITICAL_PATH_DAG_NS,
        "Nanoseconds on the entry-granularity true-DAG critical path (longest weighted write-conflict chain); dataflow parallelism ceiling = rate(execute_svm_ns)/rate(critical_path_dag_ns)"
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
        REPLAY_ENTRY_LOCKS_NS,
        "Nanoseconds building per-entry account-lock sets in the serial Phase-1 prefix (T0 residue itemization)"
    );
    describe_counter!(
        REPLAY_DAG_CALC_NS,
        "Nanoseconds computing the entry-granularity DAG critical path after execute; bmReplayStats worker time with inline fallback on spawn failure, queue saturation, or disconnect"
    );
    describe_counter!(
        REPLAY_HARVEST_VOTES_NS,
        "Nanoseconds harvesting confirming votes from buffered descendant blocks (second deshred + vote parse); worker time with inline fallback when the worker is unavailable"
    );
    describe_counter!(
        REPLAY_ORACLE_RECONCILE_NS,
        "Nanoseconds spent reconciling computed bank hashes against the cluster oracle"
    );
    describe_counter!(
        REPLAY_PROMOTE_SCRATCH_NS,
        "Nanoseconds spent promoting the slot's scratch delta into the overlay pending buffer \
         (post-oracle; the only durable-effect point of scratch execution)"
    );
    describe_counter!(
        REPLAY_HOUSEKEEPING_NS,
        "Nanoseconds of post-commit housekeeping per slot (set_slot, flush-error check, prefilter root, window prune, fork-choice root, harvested retain)"
    );
    describe_gauge!(
        REPLAY_EXEC_POOL_THREADS,
        "Configured replay execution width for dataflow handlers and the finalize pool"
    );

    describe_gauge!(
        FORKCHOICE_CONFIRMED_TIP,
        "Highest slot the cluster has duplicate-confirmed (52% stake) on the canonical chain from the replay frontier"
    );
    describe_counter!(
        CLUSTER_CONFIRMED_TOTAL,
        "Slots whose exact (slot, bank hash) crossed >2/3 of epoch stake (agave confirmed)"
    );
    describe_gauge!(
        CLUSTER_CONFIRMED_TIP,
        "Highest published cluster-optimistically-confirmed slot (agave confirmed)"
    );
    describe_gauge!(
        CLUSTER_CONFIRMED_PENDING,
        "Exact-hash >2/3 crossings awaiting their slot's freeze (Phase 4 re-key; published when a bank freezes at the slot)"
    );
    describe_gauge!(
        CLUSTER_CONFIRMED_LAG_SLOTS,
        "Committed frontier minus cluster-confirmed tip"
    );
    describe_gauge!(
        CLUSTER_FINALIZED_TIP,
        "Highest supermajority-root slot (agave finalized), clamped to the committed frontier"
    );
    describe_gauge!(
        CLUSTER_FINALIZED_LAG_SLOTS,
        "Committed frontier minus cluster-finalized tip"
    );
    describe_counter!(
        COMMITMENT_CAPACITY_REJECTED,
        "Confirmation votes refused by reason (slot_cap, intake_cap, optional_intake_headroom, intake_budget, tally_budget), required (true/false), and ceiling (entries/soft/hard); required loss is terminal"
    );
    describe_gauge!(
        COMMITMENT_RETAINED_ENTRIES,
        "Retained confirmation map entries by map (tallies, tracked_slots, frozen_slots, pending, confirmed, duplicate_confirmed)"
    );
    describe_gauge!(
        COMMITMENT_INTAKE_ENTRIES,
        "Retained distinct (slot, hash, voter) intake entries by required (true for frozen slots, false for unknown slots)"
    );
    describe_gauge!(
        COMMITMENT_RESERVED_BYTES,
        "Actual shared-budget reservations owned by confirmation evidence by kind (metadata, tallies, intake); included in bm_replay_retained_bytes"
    );
    describe_gauge!(
        RETAINED_BYTES,
        "Global conservative retained-byte reservations, including confirmation, gossip, account and execution owners; not RSS"
    );
    describe_gauge!(
        GOSSIP_RETAINED_ENTRIES,
        "Distinct verified gossip records retained by the feed's frozen-bank vote parking admission guard"
    );
    describe_counter!(
        GOSSIP_CAPACITY_DROPPED,
        "Optional gossip parking admissions refused by entry capacity or the shared-byte soft ceiling"
    );
    describe_counter!(
        GOSSIP_ADMISSION_REJECTED,
        "Optional gossip parking admissions refused by reason (entry_cap or soft_budget)"
    );
    describe_gauge!(
        CONFIRMED_CHAIN_TIP,
        "RAM confirmed chain: highest recorded confirmed slot with a frozen bm bank (pending-root evidence tip)"
    );
    describe_gauge!(
        CONFIRMED_CHAIN_LEN,
        "RAM confirmed chain: recorded entries (bounded at 8192; the applied root retires them in Phase 5)"
    );
    describe_gauge!(
        CONFIRMED_PENDING_ROOT,
        "RAM confirmed chain: entries above the committed frontier — confirmed banks awaiting root application"
    );
    describe_counter!(
        CONFIRMED_CROSS_EPOCH,
        "Confirmed entries in an epoch ahead of the session base — the unrooted confirmed chain crossing an epoch boundary (speculation refuses boundary slots: expect a bounded processed/confirmed stall at each crossing)"
    );
    describe_counter!(
        CONFIRMED_VIOLATION,
        "Confirmed-chain lineage breaks (fatal, extraction poisoned): a confirmed bank outside the chain's exact lineage"
    );
    describe_counter!(
        ALT_TX_NOT_PROCESSED,
        "Transactions dropped per-tx at sanitize for ALT-resolution failures (table absent / index outside the table — agave check-stage semantics; a cluster-executed drop still diverges the bank hash and the oracle mismatch stays fatal)"
    );
    describe_gauge!(
        OVERLAY_UNSEALED_SLOTS,
        "Slots committed above the applied root, buffered in the overlay's unsealed RAM layer (the root-lag window; grows only when commits advance while cluster roots stall)"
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
    describe_counter!(
        FORKCHOICE_UNKNOWN_EPOCH_VOTES,
        "Votes credited zero stake because the voted slot's epoch has no stake context (agave unknown-epoch parity; raw harvested votes can name arbitrary slots)"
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
        REPLAY_VOTE_CANDIDATES,
        "Simple-vote-shaped transactions reaching SVM results (not parsed oracle votes); \
         mode=canonical/speculative, verdict=successful/unprocessed/fees_only/executed_failed, \
         error=none/AccountNotFound/BlockhashNotFound/SlotHashMismatch/other. Sum verdicts for \
         candidates; speculative outcomes do not establish canonical oracle starvation"
    );
    describe_counter!(
        BANKHASH_ORACLE_INTAKE,
        "Oracle vote intake calls, exactly one outcome each: below_floor, already_reconciled, \
         unknown_epoch, zero_stake (first-seen voter/hash, still tallied), duplicate_voter_hash, \
         weighted_addition (non-crossing), or duplicate_threshold_crossing (bm-local 52%, not \
         Solana confirmed). Process-local counters, not restored from checkpoints"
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
    describe_gauge!(
        BANKHASH_COMPUTED_PENDING,
        "Computed bank hashes awaiting a duplicate-confirmed cluster counterpart; computed side of bm_bankhash_pending"
    );
    describe_gauge!(
        BANKHASH_CONFIRMED_CLUSTER_PENDING,
        "Duplicate-confirmed cluster hashes awaiting a computed counterpart; cluster side of bm_bankhash_pending, excludes partial tallies"
    );
    describe_gauge!(
        BANKHASH_ORACLE_FLOOR,
        "Lowest slot still eligible for oracle intake and exact reconciliation"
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
    describe_counter!(
        OVERLAY_DELTA_ALLOCATIONS,
        "Delta slot allocations (reuse denominator)"
    );
    describe_counter!(
        OVERLAY_DELTA_REUSED_ALLOCATIONS,
        "Delta slot allocations served from the free-list; reused/allocations is the reuse ratio"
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
        "Successfully flushed accounts seeded into the read cache as they leave the hot map"
    );
}
