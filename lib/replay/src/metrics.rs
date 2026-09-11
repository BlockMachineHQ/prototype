//! Replay-pipeline metric names + descriptions (feed frontier, vote oracle,
//! overlay write path). The backend + `/metrics` server live in `bm-metrics`;
//! emission happens via the `metrics` facade at the feed's existing log cadence,
//! returned SVM batches, and the flush worker's commit path.
//!
//! NB: this module is `crate::metrics`, which collides with the `metrics`
//! facade crate name — sibling modules import the macros as
//! `::metrics::{counter, gauge}` (leading `::`).

use ::metrics::{describe_counter, describe_gauge};

// ---- feed (retained frozen execution frontier) ----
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
/// Live FrozenAccountView instances (constructed minus dropped).
pub const OBSERVER_LIVE_VIEWS: &str = "bm_replay_observer_live_views";
/// Live SpeculativeScratch instances (constructed minus dropped).
pub const OBSERVER_LIVE_SCRATCHES: &str = "bm_replay_observer_live_scratches";
/// Banks held by ObserverForks (canonical + pending/frozen versions; excludes
/// the separate dead-candidate ledger).
pub const OBSERVER_BANK_COUNT: &str = "bm_replay_observer_bank_count";
// Retained primary/sibling execution.
pub const SPECULATIVE_EXECUTED: &str = "bm_replay_speculative_executed_total";
pub const SPECULATIVE_FAILED: &str = "bm_replay_speculative_failed_total";
pub const SPECULATIVE_SKIPPED: &str = "bm_replay_speculative_skipped_total";
// Exact (slot, bank hash, protocol block ID) evidence accounting.
pub const IDENTITY_COMPUTED: &str = "bm_replay_identity_computed_total";
pub const IDENTITY_CANONICAL: &str = "bm_replay_identity_canonical_total";
pub const IDENTITY_ROOTED: &str = "bm_replay_identity_rooted_total";
pub const IDENTITY_DUPLICATE_DUMPED: &str = "bm_replay_identity_duplicate_dumped_total";
pub const IDENTITY_ORPHANED: &str = "bm_replay_identity_orphaned_total";
pub const IDENTITY_OVERCOST: &str = "bm_replay_identity_overcost_total";
pub const IDENTITY_RETAINED: &str = "bm_replay_identity_retained";
// Observer HSF/Tower selection (existing shadow-prefixed series names).
pub const SHADOW_HSF_BEST_SLOT: &str = "bm_replay_shadow_hsf_best_slot";
pub const SHADOW_HSF_TRANSITIONS: &str = "bm_replay_shadow_hsf_transitions_total";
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
pub const REPLAY_CRITICAL_PATH_DAG_NS: &str = "bm_replay_transaction_critical_path_dag_ns_total";
// Account callback load fraction of SVM execution, including scratch/retained
// parent reads; not a base-store or read-cache-only measurement.
pub const REPLAY_SVM_LOAD_NS: &str = "bm_replay_svm_load_ns_total";
pub const REPLAY_SVM_LOAD_COUNT: &str = "bm_replay_svm_load_count_total";
/// Returned SVM calls, including subsequently rejected/unretained banks. Stages
/// overlap; these are summed handler elapsed times, not disjoint CPU or slot wall.
pub const REPLAY_SVM_TIMING_NS: &str = "bm_replay_svm_timing_ns_total";
pub const REPLAY_SVM_TIMING_BATCHES: &str = "bm_replay_svm_timing_batches_total";
pub const PROGRAM_CACHE_QUOTA: &str = "bm_replay_program_cache_quota_bytes";
/// Optional retained-payload discovery outcomes, not native private-cache misses
/// or JIT counts. Fixed result labels: hit, miss, on_load, refused.
pub const PROGRAM_CACHE_DISCOVERY: &str = "bm_replay_program_cache_discovery_total";
/// One outcome per ranking_score call, not all freeze candidates. Fixed result
/// labels: used, suppressed, invalid_entry, budget_refused, cursor_limit,
/// counter_regression. Used may equal the native score; it is not a cache hit.
pub const PROGRAM_CACHE_HISTORY: &str = "bm_replay_program_cache_history_total";
/// Unlabeled first permanent suppression transition per Discovery lifetime.
pub const PROGRAM_CACHE_HISTORY_SUPPRESSED: &str =
    "bm_replay_program_cache_history_suppressed_total";
pub const PROGRAM_CACHE_ADMISSION: &str = "bm_replay_program_cache_admission_total";
pub const PROGRAM_CACHE_ADMISSION_BYTES: &str = "bm_replay_program_cache_admission_bytes_total";
pub const PROGRAM_CACHE_REFUSED: &str = "bm_replay_program_cache_reservation_refused_total";
// Selected operation timings, not an exhaustive or additive wall partition.
// Lifecycle wall metrics account separately for failed/deferred work.
pub const REPLAY_TRANSACTION_LOCKS_NS: &str = "bm_replay_transaction_locks_ns_total";
pub const REPLAY_DAG_CALC_NS: &str = "bm_replay_transaction_dag_calc_ns_total";
pub const REPLAY_EXEC_POOL_THREADS: &str = "bm_replay_exec_pool_threads";
// Fatal-halt flag, labeled by cause (`bm_fatal{reason=...}`). Set to 1 the
// moment the feed declares a fatal divergence — BEFORE process exit — so the
// final scrape shows WHY even though the headline counters' periodic emission
// may never run again (audit Backlog #5).
pub const BM_FATAL: &str = "bm_fatal";

pub const REPLAY_FRONTIER_STALL_SECONDS: &str = "bm_replay_frontier_stall_seconds";

// ---- cluster optimistic confirmation (agave `confirmed` semantics) ----
// Exact-`(slot, hash)` >2/3 crossings published by the commitment tracker,
// event-driven at publication (both the feed's freeze path and the gossip
// vote listener publish).
pub const CLUSTER_CONFIRMED_TOTAL: &str = "bm_replay_cluster_confirmed_total";
pub const CLUSTER_CONFIRMED_TIP: &str = "bm_replay_cluster_confirmed_tip";
pub const CLUSTER_CONFIRMED_PENDING: &str = "bm_replay_cluster_confirmed_pending";
/// Served processed pin minus cluster-confirmed tip, saturating at zero.
pub const CLUSTER_CONFIRMED_LAG_SLOTS: &str = "bm_replay_cluster_confirmed_lag_slots";
pub const CLUSTER_FINALIZED_TIP: &str = "bm_replay_cluster_finalized_tip";
pub const CLUSTER_FINALIZED_LAG_SLOTS: &str = "bm_replay_cluster_finalized_lag_slots";

// ---- split-root application (agave local-root parity) ----
// Durability/retirement apply at the higher of the cluster supermajority
// root and the simulated tower's 31-lockout local root; serving stays
// supermajority-gated (see `feed::apply_cluster_roots`).
pub const ROOT_APPLIED_SUPERMAJORITY_TOTAL: &str = "bm_replay_root_applied_supermajority_total";
pub const ROOT_APPLIED_TOWER_TOTAL: &str = "bm_replay_root_applied_tower_total";
/// Applied durable root minus cluster supermajority root (the retained-span
/// lead the local tower roots ahead of cluster finality).
pub const APPLIED_ROOT_LEAD_SLOTS: &str = "bm_replay_applied_root_lead_slots";

// ---- retained confirmation evidence admission ----
pub const COMMITMENT_CAPACITY_REJECTED: &str = "bm_replay_commitment_capacity_rejected_total";
pub const COMMITMENT_RETAINED_ENTRIES: &str = "bm_replay_commitment_retained_entries";
pub const COMMITMENT_INTAKE_ENTRIES: &str = "bm_replay_commitment_intake_entries";
pub const COMMITMENT_RESERVED_BYTES: &str = "bm_replay_commitment_reserved_bytes";
pub const RETAINED_BYTES: &str = "bm_replay_retained_bytes";
/// Diagnostic owner breakdown of [`RETAINED_BYTES`] (labeled by owner).
pub const RETAINED_BYTES_OWNER: &str = "bm_replay_retained_bytes_owner";
/// Unrooted span: current workspace slot minus the applied durable root.
pub const UNROOTED_SPAN_SLOTS: &str = "bm_replay_unrooted_span_slots";
/// Retained frozen-bank records currently held (ancestors + descendants).
pub const FROZEN_BANK_COUNT: &str = "bm_replay_frozen_bank_count";
pub const RETAINED_LIMIT: &str = "bm_replay_retained_limit";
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

// ---- epoch boundary (feature transitions) ----
/// Core-BPF migration/upgrade failures at an epoch boundary. agave
/// warns-and-continues on these (bank.rs:5726-5730, 5748-5752, 5677-5681,
/// 5690-5691) — bm reproduces that as a documented exception to the
/// hard-error rule, surfaced here instead of a halt.
pub const CORE_BPF_MIGRATION_FAILED: &str = "bm_replay_core_bpf_migration_failed_total";

// ---- vote oracle (rooted selected lineage only; exact-hash 52% evidence) ----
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
pub const OVERLAY_FLUSH_STAGE_NS: &str = "bm_overlay_flush_stage_ns_total";
pub const OVERLAY_FLUSH_STAGE_COUNT: &str = "bm_overlay_flush_stage_count_total";
pub const STORE_DISK_AVAILABLE_BYTES: &str = "bm_store_disk_available_bytes";
pub const REPLAY_VOTE_TIMESTAMP_NS: &str = "bm_replay_vote_timestamp_ns_total";
// ---- overlay read path ----
// get_scratch: reads served by speculative scratch/retained-parent writes. get_hot:
// rooted unflushed writes. get_base: durable base fallback (snapshot + delta),
// split by read-cache hit/miss. These are path counts, not transaction counts.
pub const OVERLAY_GET_SCRATCH: &str = "bm_overlay_get_scratch_total";
pub const OVERLAY_GET_HOT: &str = "bm_overlay_get_hot_total";
pub const OVERLAY_GET_BASE: &str = "bm_overlay_get_base_total";
pub const OVERLAY_BASE_CACHE_BYTES: &str = "bm_overlay_base_cache_bytes";
pub const OVERLAY_BASE_CACHE_HIT: &str = "bm_overlay_base_cache_hit_total";
pub const OVERLAY_BASE_CACHE_MISS: &str = "bm_overlay_base_cache_miss_total";
pub const OVERLAY_BASE_CACHE_EVICTS: &str = "bm_overlay_base_cache_evicts_total";
pub const OVERLAY_BASE_CACHE_NEGATIVE_HIT: &str = "bm_overlay_base_cache_negative_hit_total";
pub const OVERLAY_BASE_CACHE_NEGATIVE_REFILL: &str = "bm_overlay_base_cache_negative_refill_total";
pub const OVERLAY_BASE_CACHE_DURABLE_NOT_FOUND: &str =
    "bm_overlay_base_cache_durable_not_found_total";
pub const OVERLAY_BASE_CACHE_ABSENCE_ENABLED: &str = "bm_overlay_base_cache_absence_enabled";
// base_cache_seed: successfully flushed accounts handed straight to the read
// cache as they leave the hot map, so the next reader avoids rematerializing the
// durable delta record.
pub const OVERLAY_BASE_CACHE_SEED: &str = "bm_overlay_base_cache_seed_total";

/// Register HELP/TYPE metadata for every replay metric. Call once, after the
/// global recorder is installed.
pub fn describe() {
    describe_gauge!(
        REPLAY_EXECUTED_FRONTIER,
        "Highest retained frozen execution slot; not the selected processed bank or durable root"
    );
    describe_gauge!(
        REPLAY_ORACLE_RECONCILED_FRONTIER,
        "Highest rooted selected-lineage slot whose computed bank hash exactly matched >52% epoch-stake hash attestation; not contiguous coverage"
    );
    describe_gauge!(
        REPLAY_BUFFERED_SLOTS,
        "Completed payloads buffered for retained exact-parent replay"
    );
    describe_gauge!(
        REPLAY_PARENT_STALL,
        "1 if replay made no forward progress over the last interval while buffered slots wait on a missing parent (a real repair-gated wedge, not normal catch-up)"
    );
    describe_gauge!(
        REPLAY_LAG_SLOTS,
        "Slots between bm's retained frozen execution frontier and the gossip-vote tip proxy"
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
        "Longest executable retained account-parent chain; the configured BM_MAX_BRANCH_DEPTH limit is enforced before execution (default and minimum 512)"
    );
    describe_gauge!(
        OBSERVER_LIVE_VIEWS,
        "Live FrozenAccountView instances (constructed minus dropped), including views retained outside the bank registry"
    );
    describe_gauge!(
        OBSERVER_LIVE_SCRATCHES,
        "Live SpeculativeScratch instances (constructed minus dropped)"
    );
    describe_gauge!(
        OBSERVER_BANK_COUNT,
        "Bank records held by ObserverForks: canonical plus pending/frozen versions; excludes the separate dead-candidate ledger"
    );
    describe_counter!(
        SPECULATIVE_EXECUTED,
        "Primary or sibling observer banks executed against exact retained parents and retained frozen; durability waits for selected-root application"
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
        IDENTITY_COMPUTED,
        "Computed exact bank identities recorded in retained evidence, including the trusted seed and identities later rejected or retired"
    );
    describe_counter!(
        IDENTITY_CANONICAL,
        "Exact bank identities marked canonical in retained evidence, including the trusted seed"
    );
    describe_counter!(
        IDENTITY_ROOTED,
        "Exact bank identities marked rooted in retained evidence, including the trusted seed"
    );
    describe_counter!(
        IDENTITY_DUPLICATE_DUMPED,
        "Exact bank identities marked duplicate-dumped in retained evidence"
    );
    describe_counter!(
        IDENTITY_ORPHANED,
        "Exact bank identities marked orphaned in retained evidence"
    );
    describe_counter!(
        IDENTITY_OVERCOST,
        "Exact bank identities marked overcost in retained evidence"
    );
    describe_gauge!(
        IDENTITY_RETAINED,
        "Exact bank identity records currently held by retained evidence; not the frozen-bank registry count"
    );
    describe_gauge!(
        SHADOW_HSF_BEST_SLOT,
        "Vendored HSF best-overall retained frozen slot; replay-observed landed votes supply subtree weight, gossip does not"
    );
    describe_counter!(
        SHADOW_HSF_TRANSITIONS,
        "HSF best-overall identity changes sampled at each live Tower selection attempt, including vetoes (seed-root-relative; not every intermediate HSF mutation or a reference differential)"
    );
    describe_gauge!(
        SHADOW_PROCESSED_SLOT,
        "Session-local Tower-selected processed slot; selected from retained frozen banks, not an execution or durability frontier"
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
        "Shadow Tower lockout vetoes, including candidates outside the Tower root ancestry"
    );
    describe_counter!(
        SHADOW_VETO_THRESHOLD,
        "Shadow Tower vetoes for depth >= 8 FailedThreshold decisions or missing, uncomputed or zero-stake bank statistics; shallow depth-4/5 checks do not veto"
    );
    describe_counter!(
        SHADOW_SWITCH_REFUSED,
        "Shadow Tower diverging switches refused: missing/zero epoch stake, unresolved duplicate progress, hash-exact divergence with slot-keyed SameFork, or failed switch predicate including duplicate rollback"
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
        "bm_replay_wall_elapsed_ns_total",
        "Independent elapsed wall nanoseconds per lifecycle scope, including failures and deferrals; nested and concurrent scopes are not additive"
    );
    describe_counter!(
        "bm_replay_wall_stage_ns_total",
        "Exclusive fixed-stage wall partition within each scope; verify overlaps slot execute and only verify_join_tail exposes feed waiting; includes failed attempts"
    );
    describe_counter!(
        "bm_replay_wall_attempts_total",
        "Completed lifecycle attempts by fixed outcome, including deferrals, errors and unwinds; feed counts sessions, REPLAY_HEARTBEAT counts iterations"
    );
    describe_counter!(
        "bm_replay_native_cache_events_total",
        "Native scalar cache counter deltas across slot execution and verification join, including failed work; excludes seeding, retention propagation and poisoned samples; hits/misses are native extraction counts, not transaction counts"
    );
    describe_counter!(
        "bm_replay_native_cache_samples_total",
        "Slot execution cache samples by outcome; poisoned samples are omitted without scanning or recovering cache state"
    );
    describe_counter!(
        "bm_replay_rebase_detail_ns_total",
        "Sum of elapsed nanoseconds for rebase execution attempts reaching detail emission (accounts view, pure stake history rebase, retained charge); parallel stake worker intervals overlap, so these are not wall-time partitions or additive to root rebase wall; retries after snapshot reservation failure may emit again"
    );
    describe_counter!(
        "bm_replay_rebase_detail_total",
        "Rebase work per execution attempt reaching detail emission: descendant attempts, inherited stake undo entries and stake/vote/exception override keys; not unique published descendants, since retries including those after snapshot reservation failure may count again"
    );
    describe_gauge!(
        PROGRAM_CACHE_QUOTA,
        "Optional cache lifetime subquota by owner: compiled payload 7/64, metadata 1/64 of the unchanged global retained limit; usage is in retained_bytes_owner"
    );
    describe_counter!(
        PROGRAM_CACHE_DISCOVERY,
        "Optional retained compiled-payload discovery events by result (hit, miss, on_load, refused); refused can overlap miss or on_load; not native private-cache misses, JIT compilations or transaction counts"
    );
    describe_counter!(
        PROGRAM_CACHE_HISTORY,
        "Optional ranking history calls by result: used supplies a score (possibly equal to native); suppressed, invalid_entry, budget_refused, cursor_limit and counter_regression fall back to native ranking; excludes candidates without a discovery or receipt and earlier exclusions; not cache hits, admissions or speedup"
    );
    describe_counter!(
        PROGRAM_CACHE_HISTORY_SUPPRESSED,
        "First permanent ranking-history suppression on native counter reload/merge ambiguity per Discovery lifetime, including boundaries with no ranking calls; repeated suppression and pruning do not increment; restart creates a new lifetime"
    );
    describe_counter!(
        PROGRAM_CACHE_ADMISSION,
        "Freeze retention candidates (unique pubkeys with loaded versions), first exclusion or final admission outcome; missing_receipt overlaps retained outcomes; bank-boundary counts, not loads or transactions"
    );
    describe_counter!(
        PROGRAM_CACHE_ADMISSION_BYTES,
        "Freeze payload bytes admitted/refused/ranked_out or shared by inherited/rediscovered outcome; ranked_out is deselection, not a refund; shared bytes repeat across banks and are not live ownership or freed bytes"
    );
    describe_counter!(
        PROGRAM_CACHE_REFUSED,
        "Optional cache reservations refused by lifetime subquota or global high water, by owner; cold fallback, not dead-bank rejection"
    );
    describe_counter!(
        REPLAY_SVM_TIMING_NS,
        "Returned SVM batch handler nanoseconds by fixed stage and mode; includes rejected/retried work, excludes panics; execute includes program_cache, filtering and execution; program_cache includes loading/compilation/locks/cooperative waits; load measures transaction-account loading and account_lookup overlaps multiple stages; not additive CPU/slot wall or pure wait; 13 pinned upstream microsecond stages scaled to ns, plus call and account_lookup measured natively in ns"
    );
    describe_counter!(
        REPLAY_SVM_TIMING_BATCHES,
        "Returned SVM calls by mode, including later transaction rejection and retention refusal; emitted at worker exit, still counts calls rather than flushes; denominator for svm_timing stages; excludes panicking calls"
    );
    describe_counter!(
        REPLAY_TAKE_SLOT_NS,
        "Nanoseconds in the payload peek supplying entries to retained replay (retrieval, validation and deserialization); propagated once in retained successful slot profiles; excludes discovery/discarded peeks, selection/admission, failed/rejected/unretained attempts and later window removal; overlaps candidate selection wall, precedes slot wall"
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
        "Transaction execution wall nanoseconds, including coordinator spawn/join, native buffering/cleanup and scoped handlers"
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
        "Nanoseconds of coordinator-serial dispatch-loop work (recv-excluded: profile \
         accumulation + scheduler finish + dispatch) on the dataflow path. \
         feed_dispatch_fraction = rate(feed_dispatch_ns)/rate(execute_ns) is the slot-wall \
         fraction serialized by the slot coordinator"
    );
    describe_counter!(
        REPLAY_FINALIZE_SLOT_NS,
        "Nanoseconds spent finalizing slot fees/sysvars and computing bank hash"
    );
    describe_counter!(
        REPLAY_EXECUTE_BATCHES,
        "Singleton transaction batches executed by SVM"
    );
    describe_counter!(
        REPLAY_EXEC_GROUPS,
        "Transactions committed by dataflow replay handlers"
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
        "Nanoseconds on the transaction-lock DAG's SVM-weighted critical path; an SVM-work floor, not the complete wall critical path (commit, scheduling and verification excluded)"
    );
    describe_counter!(
        REPLAY_SVM_LOAD_NS,
        "Nanoseconds inside the SVM account callback, including active scratch/retained-parent and overlay/base reads; overlaps execute_svm_ns and is not base-cache-eligible time alone"
    );
    describe_counter!(
        REPLAY_SVM_LOAD_COUNT,
        "Account loads serviced through the SVM callback (PromQL: svm_load_ns/svm_load_count = avg load latency)"
    );
    describe_counter!(
        REPLAY_TRANSACTION_LOCKS_NS,
        "Nanoseconds admitting original entries and building transaction account-lock sets before dispatch"
    );
    describe_counter!(
        REPLAY_DAG_CALC_NS,
        "Nanoseconds computing the transaction-lock SVM-weighted DAG after execute; bmReplayStats worker time with inline fallback on spawn failure, queue saturation, or disconnect"
    );
    describe_gauge!(
        REPLAY_EXEC_POOL_THREADS,
        "Configured replay execution width for dataflow handlers and the finalize pool"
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
        "Served processed pin minus cluster-confirmed tip, saturating at zero; falls back to the bridge root slot when no processed pin exists"
    );
    describe_gauge!(
        CLUSTER_FINALIZED_TIP,
        "Highest supermajority-root evidence slot from the selected bank's landed vote-account roots; distinct from the applied durable root"
    );
    describe_gauge!(
        CLUSTER_FINALIZED_LAG_SLOTS,
        "Live selected-root publication: Tower processed slot minus the published finalized slot, saturating at zero; legacy direct publication uses the bridge root slot instead"
    );
    describe_counter!(
        ROOT_APPLIED_SUPERMAJORITY_TOTAL,
        "Roots applied at cluster-supermajority cadence (vote-account evidence; also carries the served finalized publication)"
    );
    describe_counter!(
        ROOT_APPLIED_TOWER_TOTAL,
        "Roots applied at the simulated tower's local 31-lockout cadence ahead of cluster finality (agave check_and_handle_new_root parity; durability/retirement only)"
    );
    describe_gauge!(
        APPLIED_ROOT_LEAD_SLOTS,
        "Applied durable root minus cluster supermajority root; the local tower rooting ahead of cluster finality"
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
        RETAINED_BYTES_OWNER,
        "Retained-byte reservations by diagnostic owner (anchor_meta, anchor_preimage, pending_write, scratch_write, frozen_view, bank_state, program_cache, program_cache_metadata, selection, status_bank, registry, commitment, evidence, gossip, other); sums approximately to bm_replay_retained_bytes"
    );
    describe_gauge!(
        UNROOTED_SPAN_SLOTS,
        "Current workspace slot minus the applied durable root; the retention span tower-cadence application must bound"
    );
    describe_gauge!(
        FROZEN_BANK_COUNT,
        "Retained frozen-bank records currently held (root path ancestors plus unrooted descendants)"
    );
    describe_gauge!(
        RETAINED_LIMIT,
        "Effective shared retained-byte ceiling (BM_MAX_RETAINED_BYTES override included); high-water deferral engages at 15/16 of this value"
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
        "RAM confirmed chain: entries above the applied root awaiting selected-lineage root application"
    );
    describe_counter!(
        CONFIRMED_CROSS_EPOCH,
        "Confirmed entries in an epoch ahead of the session base; unrooted confirmed-chain epoch crossings"
    );
    describe_counter!(
        CONFIRMED_VIOLATION,
        "Confirmed-chain syncs recording new ambiguous lineage evidence (one per sync, not per entry); nonfatal at sync, root application adjudicates"
    );
    describe_gauge!(
        OVERLAY_UNSEALED_SLOTS,
        "Slots in the overlay's unsealed RAM buffer; retained frozen branches are accounted separately"
    );
    describe_gauge!(
        REPLAY_FRONTIER_STALL_SECONDS,
        "Seconds since the retained frozen execution frontier last advanced; inspect missing parents, input flow and retention pressure"
    );

    describe_gauge!(
        BM_FATAL,
        "1 when the replay feed declared a fatal halt, labeled by stable reason; bank_hash_mismatch covers selected-lineage evidence and persistent-oracle bank-hash mismatches (including harness reconciliation), observer_root_write covers other root-writer failures; absent otherwise"
    );
    describe_counter!(
        REPLAY_VOTE_CANDIDATES,
        "Simple-vote-shaped transactions reaching SVM results (not parsed oracle votes); \
         mode=canonical/speculative, verdict=successful/unprocessed/fees_only/executed_failed, \
         error=none/AccountNotFound/BlockhashNotFound/SlotHashMismatch/other. Sum verdicts for \
         candidates; execution outcomes alone do not establish rooted-lineage oracle coverage"
    );
    describe_counter!(
        BANKHASH_ORACLE_INTAKE,
        "Oracle vote intake from successful transactions on the rooted selected lineage, exactly one outcome each: below_floor, already_reconciled, \
         unknown_epoch, zero_stake (first-seen voter/hash, still tallied), duplicate_voter_hash, \
         weighted_addition (non-crossing), or duplicate_threshold_crossing (exact-hash >52% epoch stake, not \
         a subtree replay latch or Solana confirmed). Process-local counters, not restored from checkpoints"
    );
    describe_counter!(
        BANKHASH_MATCHED,
        "Rooted selected-lineage bank hashes exactly matched against >52% epoch-stake hash attestation"
    );
    describe_counter!(
        BANKHASH_MISMATCHED,
        "Persistent Oracle computed-bank mismatches against exact-hash >52% attestation (must stay 0; fatal), including harness reconciliation. Excludes selected-lineage evidence-proof failures, which share bm_fatal reason bank_hash_mismatch but belong to a separate bank population"
    );
    describe_counter!(
        BANKHASH_CLUSTER_ONLY,
        "Cluster-attested slots aged out without a rooted selected-lineage computed counterpart (absent or already aged out)"
    );
    describe_counter!(
        BANKHASH_DISAGREEMENTS,
        "Slots accruing votes for multiple hashes in rooted selected-lineage oracle intake (diagnostic)"
    );
    describe_gauge!(
        BANKHASH_PENDING,
        "Computed hashes awaiting exact-hash >52% attestation plus confirmed cluster hashes awaiting a computed counterpart; excludes partial-only tallies; retention-bounded, not a health or coverage guarantee"
    );
    describe_gauge!(
        BANKHASH_COMPUTED_PENDING,
        "Rooted selected-lineage computed hashes awaiting exact-hash >52% cluster attestation; computed side of bm_bankhash_pending"
    );
    describe_gauge!(
        BANKHASH_CONFIRMED_CLUSTER_PENDING,
        "Exact-hash >52% cluster attestations awaiting a rooted selected-lineage computed counterpart; excludes partial tallies"
    );
    describe_gauge!(
        BANKHASH_ORACLE_FLOOR,
        "Lowest slot still eligible for rooted selected-lineage oracle intake and exact reconciliation"
    );
    describe_counter!(
        BANKHASH_COMPUTED,
        "Rooted selected-lineage computed hashes accepted by the oracle, including the trusted initial root seed (coverage denominator; not all frozen banks)"
    );
    describe_counter!(
        BANKHASH_RECONCILED,
        "Rooted selected-lineage bank-hash comparison outcomes against >52% epoch-stake attestation: matched plus mismatched, not successful matches alone"
    );
    describe_counter!(
        BANKHASH_COMPUTED_UNRECONCILED,
        "Rooted selected-lineage computed hashes aged out at the explicit oracle retention bound without exact reconciliation"
    );
    describe_gauge!(
        BANKHASH_OLDEST_UNRECONCILED,
        "Oldest rooted selected-lineage computed slot waiting for exact oracle reconciliation; 0 when none"
    );

    describe_gauge!(
        OVERLAY_HOT_ACCOUNTS,
        "Accounts in the rooted unflushed overlay write buffer; active scratch and retained frozen branches are separate"
    );
    describe_gauge!(
        OVERLAY_FLUSH_BACKLOG,
        "Pending rooted selected-lineage slot commits in the flush queue"
    );
    describe_gauge!(
        OVERLAY_FLUSH_ERROR,
        "1 if the flush worker has failed (replay halts)"
    );
    describe_counter!(
        OVERLAY_SLOTS_COMMITTED,
        "Rooted selected-lineage slots committed to the durable delta base"
    );
    describe_counter!(
        OVERLAY_ACCOUNTS_WRITTEN,
        "Rooted selected-lineage account writes committed to the durable delta base"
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
        "Nanoseconds in successful commit_slot calls, including shutdown checkpoints; excludes failed calls and cleanup; no fsync attribution"
    );
    describe_counter!(
        OVERLAY_FLUSH_STAGE_NS,
        "Wall nanoseconds by fixed stage and enclosing operation outcome; worker includes slots/checkpoints, excludes panics; cleanup includes hot_lock_wait and opt-in cache_seed (BM_FLUSH_SEED_TIMING=1); worker_total includes prepare/commit/cleanup/teardown; submit includes send; ack timings cover barriers only; stages overlap, do not sum"
    );
    describe_counter!(
        OVERLAY_FLUSH_STAGE_COUNT,
        "Timed stage invocations by enclosing operation outcome; cache_seed counts timed cache.store calls only (zero when disabled), other stages count requests reaching that stage; commit error includes returned store errors, not pre-commit injection; receipt_to_send outcome is channel send result, send_to_resume counts received replies"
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
        OVERLAY_GET_SCRATCH,
        "Reads served by speculative scratch or retained-parent writes, including tombstones; excludes reads falling through to rooted hot writes or the durable base"
    );
    describe_gauge!(
        OVERLAY_BASE_CACHE_BYTES,
        "Current accounted bytes in the durable-base read cache; occupancy gauge, not a cumulative allocation counter or RSS"
    );
    describe_counter!(
        OVERLAY_GET_HOT,
        "Overlay reads served from rooted unflushed writes; excludes active speculative scratch"
    );
    describe_counter!(
        OVERLAY_GET_BASE,
        "Overlay reads reaching durable-base fallback (snapshot plus delta), including base read-cache hits and misses"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_HIT,
        "W2 entry hits: present Arc-clones plus cached absence; includes diagnostic probes"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_MISS,
        "W2 lookups with no cache entry, including diagnostic probes; durable fallback may return present, absent or error"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_EVICTS,
        "Entries evicted from the W2 read cache by the sampled-LRU evictor"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_SEED,
        "Successfully flushed accounts seeded into the read cache as they leave the hot map"
    );
    describe_gauge!(
        OVERLAY_BASE_CACHE_ABSENCE_ENABLED,
        "1 when the allocated W2 cache sampled exactly BM_CACHE_ABSENCE=1 at construction; otherwise 0"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_NEGATIVE_HIT,
        "Opt-in W2 hits returning cached absence, subset of cache hits; includes probes; zero when off"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_NEGATIVE_REFILL,
        "Opt-in W2 absent-value stores, including concurrent same-key refills; not distinct keys; zero when off"
    );
    describe_counter!(
        OVERLAY_BASE_CACHE_DURABLE_NOT_FOUND,
        "Opt-in successful durable None observations in overlay resolution, including non-refilling stage preflight; excludes errors, probes, hot and historical/local absence; zero when off"
    );
}
