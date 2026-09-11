#!/usr/bin/env python3
"""Compose/check the operator layout around the dashboard's existing panel library.

bm-dashboard.json owns existing panel definitions; this file owns the question-led
layout and supplemental views. --write is idempotent. --check validates structure,
source metric references and (with promql-parser installed) every PromQL query.
No Grafana access or credentials are used.
"""

import argparse
import copy
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PATH = Path(__file__).with_name("bm-dashboard.json")
DS = {"type": "prometheus", "uid": "${DS_PROMETHEUS}"}
SELECT = 'instance="$instance"'
WINDOW = "$window"


def metric(name, labels=""):
    return f'{name}{{{SELECT}{"," + labels if labels else ""}}}'


def rate(name, labels="", by=""):
    group = f" by ({by})" if by else ""
    return f"sum{group}(rate({metric(name, labels)}[{WINDOW}]))"


def gauge(name, labels=""):
    return f"max({metric(name, labels)})"


def slope(name):
    # A slot is a gauge, not a counter. Negative movements remain visible.
    # Suppress windows crossing replay startup; still not a monotonicity claim.
    return (f"deriv({metric(name)}[{WINDOW}]) and on(instance) "
            f"(min_over_time({metric('bm_phase')}[{WINDOW}]) == 9)")


def panel(pid, title, description, queries, unit="short", kind="timeseries"):
    return {
        "id": pid, "type": kind, "title": title, "description": description,
        "datasource": DS,
        "fieldConfig": {"defaults": {
            "unit": unit, "noValue": "No data", "decimals": 2,
            "color": {"mode": "palette-classic"},
            "custom": {"drawStyle": "line", "lineWidth": 2,
                       "fillOpacity": 0, "showPoints": "never", "spanNulls": False},
        }, "overrides": []},
        "options": {
            "legend": {"displayMode": "table", "placement": "bottom",
                       "showLegend": True, "calcs": ["lastNotNull", "mean"]},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
        "targets": [{"refId": chr(65 + i), "datasource": DS,
                     "editorMode": "code", "expr": expr, "legendFormat": legend}
                    for i, (legend, expr) in enumerate(queries)],
    }


ROWS = [
    "01 · Is bm delivering useful replay?",
    "02 · Is replay starved, blocked, or busy?",
    "03 · Where does replay time go?",
    "04 · Are scheduling and program reuse improving?",
    "05 · Is repair closing the gaps replay needs?",
    "06 · What does the database cost?",
    "07 · Is progress trustworthy and durable?",
    "08 · Bootstrap and input diagnostics",
    "09 · Every metric — raw evidence explorer",
]

GUIDES = [
    "**Read first:** processed/executed advancement → tip distance → wall cost → fidelity. "
    "Current nominal pace is 300 ms (~3.33 slots/s), per the operator; the 200 ms (5 slots/s) line is future readiness, not active. "
    "Matching nominal pace is not catch-up: look for sustained positive gain against the observed tip and falling lag. "
    "Replay work/s counts work; slot-gauge slopes measure net advancement and may regress. "
    "Use one instance and stable pre/post windows; record revision/configuration in Grafana annotations. "
    "No data is unknown. A stopped scrape cannot establish a healthy process.",
    "**Buffered ≠ ready.** Compare idle wall share, completed work, missing-parent stall, "
    "confirmation/selection evidence and queue growth. Idle is not a classified starvation reason. "
    "There is no complete ready-work gauge or mutually exclusive starvation-reason timer. "
    "A root or candidate wall stage includes waits; busy wall does not imply CPU saturation.",
    "**Only stack within one exclusive scope.** Feed contains candidate/root work; candidate contains "
    "parent work; parent contains slot replay. These are nested, not additive. Verification can overlap "
    "execution; its exposed join tail is the blocking remainder. Per-slot figures are amortized costs, "
    "not latency percentiles. Worker elapsed includes waits and is not CPU time.",
    "**Success is less execute wall cost and more forward progress.** Realized concurrency is elapsed "
    "overlap, not CPU utilization. The DAG ceiling covers SVM lock dependencies only. Native extraction "
    "events, discovery notifications, ranking history and retained ownership are different populations. "
    "Compare churn per replayed work, not raw event rates alone. The account/base read cache lives in row 06.",
    "**Read as a funnel:** missing target → request → response → hand-off → completion → replay progress. "
    "Rates are not a joined request cohort; a response/request ratio can exceed 100%. Repair completions "
    "are not proof that the blocked parent was repaired. Correlate target range and parent stall; "
    "the current metrics do not directly attribute an unblock to an individual repair.",
    "**Read cost, write impact, space efficiency.** Check callback/load time, root/flush wait, backlog, "
    "reuse and fragmentation together. Flush-worker time overlaps coordinator waiting; do not add them. "
    "Account callback load includes scratch and retained-parent reads, not just disk. Delta capacity is "
    "not total disk usage. Retained-accounting bytes are not process RSS. No measured I/O amplification "
    "or CPU-per-slot claim is available from these application metrics.",
    "**Speed requires verification coverage.** Mismatch/fatal must stay zero while progress continues. "
    "Pending and age-outs distinguish delayed evidence from lost coverage. Latest exact match is not "
    "contiguous verified history. bm-local 52% duplicate confirmation is not Solana confirmed commitment. "
    "Root advancement and committed writes do not by themselves certify a clean restart checkpoint.",
    "Bootstrap and ingress explain startup/warm-up and upstream supply. A skipped network acquisition "
    "has no download progress series. Exclude bootstrap/restart windows from revision comparisons. "
    "Completion counts, shreds, entries and transactions have different units and populations.",
    "Select **Raw metric** at the top to inspect any exported bm metric, preserving all labels. "
    "The raw-value table shows cumulative values for counters; the counter-rate panel includes only "
    "the *_total naming convention and is not for gauges. Empty results may mean optional/unemitted "
    "instrumentation or a stale process. These are diagnostic values, not a combined health score.",
]


def supplemental():
    out = {i: [] for i in range(len(ROWS))}
    feed_filter = 'scope="feed"'
    cache_owners = 'owner=~"program_cache|program_cache_metadata"'
    flush_barrier = 'scope="root_write",stage="flush_barrier"'
    def add(row, *args, **kwargs):
        out[row].append(panel(*args, **kwargs))

    add(0, 2000, "Useful advancement vs network pace (slots/s)",
        "Signed least-squares slopes of slot gauges over $window; skips can advance slot numbers without replaying every slot. "
        "Startup windows are suppressed using phase; restarts/reorgs can still distort slopes. Compare stable runs, not isolated spikes. "
        "Operator reports 300 ms slots active on mainnet and 200 ms scheduled for future gate activation. "
        "Reference lines are nominal pace, not measured tip rates or benchmark acceptance. Sustained positive observed gain and shrinking lag establish catch-up.", [
            ("processed advancement", slope("bm_replay_shadow_processed_slot")),
            ("retained execution advancement", slope("bm_replay_executed_frontier")),
            ("gossip-vote tip advancement", slope("bm_tip_slot")),
            ("live shred edge advancement", slope("bm_ingest_live_tip_slot")),
            ("current nominal · 300 ms", "vector(1000 / 300)"),
            ("future readiness · 200 ms (not active)", "vector(5)"),
        ], "suffix:slots/s")
    out[0][-1]["fieldConfig"]["overrides"] = [{
        "matcher": {"id": "byName", "options": "current nominal · 300 ms"},
        "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 4]}}],
    }, {
        "matcher": {"id": "byName", "options": "future readiness · 200 ms (not active)"},
        "properties": [
            {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [2, 5]}},
            {"id": "color", "value": {"mode": "fixed", "fixedColor": "#8e8e8e"}},
        ],
    }]
    out[0][-1]["options"]["legend"].update({"displayMode": "list", "calcs": ["lastNotNull"]})
    add(0, 2001, "Are we closing the gap? (+ gaining / − falling behind)",
        "Positive = selected processed/retained executed slot slope exceeds observed vote-tip slope over the same window. "
        "A flat/stale tip can make this misleading: check tip support and live-edge pace. Signed slopes preserve regressions.", [
            ("processed net gain", f"({slope('bm_replay_shadow_processed_slot')}) - on(instance) ({slope('bm_tip_slot')})"),
            ("executed net gain", f"({slope('bm_replay_executed_frontier')}) - on(instance) ({slope('bm_tip_slot')})"),
            ("break-even", "vector(0)"),
        ], "suffix:slots/s")
    add(0, 2002, "Distance to tip — processed and executed (slots)",
        "Positive means behind; negative means ahead of this proxy. Vote tip must be nonzero. "
        "The live-edge gap includes unconfirmed work; neither gap is a duration or contiguous coverage.", [
            ("vote tip − processed", f"({gauge('bm_tip_slot')} > 0) - {gauge('bm_replay_shadow_processed_slot')}"),
            ("vote tip − executed", f"({gauge('bm_tip_slot')} > 0) - {gauge('bm_replay_executed_frontier')}"),
            ("live edge − executed", f"({gauge('bm_ingest_live_tip_slot')} > 0) - {gauge('bm_replay_executed_frontier')}"),
        ], "suffix:slots")
    add(0, 2003, "Replay work/s — compare with advancement, not a substitute",
        "Counter-derived replay work and in-process smoothed work throughput. Work count is not processed-slot advancement. "
        "Compare workload shape in row 03; work may include branches and slot-number skips change advancement independently.", [
            ("replayed work/s", rate("bm_replay_slots_total")),
            ("in-process smoothed work/s", gauge("bm_replay_slots_per_sec")),
            ("in-process smoothed vote-tip pace", gauge("bm_tip_slots_per_sec")),
        ], "suffix:slots/s")
    add(1, 2004, "Feed time allocation — idle vs work and waits",
        "Exclusive feed-stage elapsed / independently measured feed elapsed, over the same window. "
        "Idle includes waiting; no starvation cause is implied. Non-idle stages can wait too. "
        "Sequential publication can cause transient accounting gaps.", [
            ("{{stage}}", f"{rate('bm_replay_wall_stage_ns_total', feed_filter, 'stage')} / scalar({rate('bm_replay_wall_elapsed_ns_total', feed_filter)} > 0)"),
        ], "percentunit")
    out[1][-1]["fieldConfig"]["defaults"]["custom"].update({"stacking": {"mode": "normal", "group": "feed"}, "fillOpacity": 25})
    add(1, 2005, "Candidate attempts — why work did not become replay",
        "Completed lifecycle attempt outcomes, not time in state or a complete ready-queue count. "
        "no_work is a candidate outcome, not proof of root cost or input starvation. Preserve scopes when interpreting failures.", [
            ("{{scope}} / {{outcome}}", rate("bm_replay_wall_attempts_total", 'scope=~"candidate|parent|slot"', "scope, outcome")),
        ], "ops")
    for i, scope in enumerate(["feed", "slot", "root_write"]):
        scope_filter = f'scope="{scope}"'
        add(2, 2006 + i, f"{scope} exclusive stage cost per replayed work (ms/slot)",
            "Stage elapsed divided by successful replay-work counter. Includes failed/deferred lifecycle work in the numerator; "
            "amortized cost, not per-attempt latency. Nested scopes must not be added. Empty when denominator is zero.", [
                ("{{stage}}", f"{rate('bm_replay_wall_stage_ns_total', scope_filter, 'stage')} / scalar({rate('bm_replay_slots_total')} > 0) / 1e6"),
            ], "suffix:ms/slot")
    add(3, 2009, "Native cache churn per replayed work",
        "Native scalar event deltas divided by replay-work count. Extraction hits/misses are not transactions, unique programs, "
        "or actual JIT counts. Interval includes execution and verification join; retention propagation is outside it.", [
            ("{{stat}} / slot", f"{rate('bm_replay_native_cache_events_total', by='stat')} / scalar({rate('bm_replay_slots_total')} > 0)"),
        ], "suffix:events/slot")
    add(3, 2010, "SVM internal elapsed — overlapping stages (thread-ms/s)",
        "Returned SVM calls including later rejected/unretained banks. Stages overlap; do not stack or add. "
        "Includes handler waits, not CPU time. mode preserves the emitting population.", [
            ("{{mode}} / {{stage}}", f"{rate('bm_replay_svm_timing_ns_total', by='mode, stage')} / 1e6"),
        ], "suffix:thread-ms/s")
    add(3, 2011, "Compiled-cache ownership and configured quotas",
        "Lifetime-accounted retained owners and actual budget-specific quotas; ownership is not RSS or desired-set size. "
        "Quotas can change with the opt-in allocation tier. All matching owner labels remain visible.", [
            ("owned {{owner}}", f"max by(owner)({metric('bm_replay_retained_bytes_owner', cache_owners)})"),
            ("quota {{owner}}", f"max by(owner)({metric('bm_replay_program_cache_quota_bytes')})"),
        ], "bytes")
    add(3, 2012, "Cache discovery, ranking and admission outcomes (/s)",
        "Separate populations: discovery hit/miss/on_load/refused, ranking-score calls, admission decisions and reservation refusals. "
        "History used is not a cache hit; on_load is not an actual JIT count. Compare each family with its own baseline.", [
            ("discovery {{result}}", rate("bm_replay_program_cache_discovery_total", by="result")),
            ("history {{result}}", rate("bm_replay_program_cache_history_total", by="result")),
            ("admission {{outcome}}", rate("bm_replay_program_cache_admission_total", by="outcome")),
            ("reservation refused {{owner}}", rate("bm_replay_program_cache_reservation_refused_total", by="owner")),
            ("history permanently suppressed", rate("bm_replay_program_cache_history_suppressed_total")),
        ], "ops")
    add(3, 2013, "Cache admission bytes by outcome (/s)",
        "Bytes attached to admission outcomes; not allocation rate, disk I/O or net retained growth. "
        "Read beside lifetime ownership and quota, since private/ancestor leases can retain old owners.", [
            ("{{outcome}}", rate("bm_replay_program_cache_admission_bytes_total", by="outcome")),
        ], "Bps")
    add(4, 2014, "Gap-closing output vs replay work (/s)",
        "Completions and replay work are distinct populations, not a conversion ratio. Repair completion does not identify "
        "which dependency was unblocked. Correlate target range, parent stall and processed advancement.", [
            ("decode completions", rate("bm_decode_completed_total")),
            ("repair completions", rate("bm_repair_completed_total")),
            ("replayed work", rate("bm_replay_slots_total")),
        ], "ops")
    add(5, 2015, "Storage-related elapsed per replayed transaction",
        "Account callback load includes scratch/retained-parent and base reads. Flush worker overlaps root waiting; "
        "these costs must not be added. Different numerator populations; normalize only for comparable stable workloads.", [
            ("account callbacks (thread-µs/tx)", f"{rate('bm_replay_svm_load_ns_total')} / ({rate('bm_replay_transactions_total')} > 0) / 1e3"),
            ("flush worker (µs/tx)", f"{rate('bm_overlay_flush_commit_ns_total')} / ({rate('bm_replay_transactions_total')} > 0) / 1e3"),
            ("root flush barrier (µs/tx)", f"{rate('bm_replay_wall_stage_ns_total', flush_barrier)} / ({rate('bm_replay_transactions_total')} > 0) / 1e3"),
        ], "suffix:µs/tx")
    add(5, 2016, "Retained memory accounting by owner (not RSS)",
        "Diagnostic ownership charges, not physical resident memory. Owners can share underlying storage; use the retained "
        "total separately. Effective byte ceiling includes configured overrides; high-water deferral begins at 15/16.", [
            ("{{owner}}", f"max by(owner)({metric('bm_replay_retained_bytes_owner')})"),
            ("retained total", gauge("bm_replay_retained_bytes")),
            ("retained ceiling", gauge("bm_replay_retained_limit")),
            ("base read cache", gauge("bm_overlay_base_cache_bytes")),
        ], "bytes")
    add(5, 2017, "Read-cache maintenance and callback work (/s)",
        "Callback/path events, not physical disk reads. Seeds follow successful flushes; evictions indicate cache turnover. "
        "Use read path mix and load cost to assess impact.", [
            ("callback loads", rate("bm_replay_svm_load_count_total")),
            ("cache seeds", rate("bm_overlay_base_cache_seed_total")),
            ("cache evictions", rate("bm_overlay_base_cache_evicts_total")),
        ], "ops")
    add(6, 2018, "Retention and confirmation admission pressure (/s)",
        "Rejected/dropped events grouped by reason where exported. Nonzero pressure can limit evidence and replay eligibility; "
        "it is not a mutually exclusive classification of stalled wall time.", [
            ("commitment {{reason}} required={{required}} ceiling={{ceiling}}", rate("bm_replay_commitment_capacity_rejected_total", by="reason, required, ceiling")),
            ("gossip capacity", rate("bm_replay_gossip_capacity_dropped_total")),
            ("gossip admission {{reason}}", rate("bm_replay_gossip_admission_rejected_total", by="reason")),
            ("buffered drops", rate("bm_replay_buffered_dropped_total")),
        ], "ops")
    add(1, 2021, "Retained-budget pressure — deferral headroom",
        "Conservative retained-byte accounting / configured ceiling, not RSS. Deferral high-water is 15/16. "
        "A large ratio is evidence of budget pressure, not proof that every idle interval is caused by it.", [
            ("retained / ceiling", f"{gauge('bm_replay_retained_bytes')} / ({gauge('bm_replay_retained_limit')} > 0)"),
            ("deferral high-water", "vector(15/16)"),
        ], "percentunit")
    add(4, 2022, "Repair selection suppressed by stale root (/s)",
        "One event per selection call suppressed because selection root is stale; not elapsed time. "
        "Relevant to the post-root refresh fix. Sustained events plus missing work and replay stalls warrant investigation.", [
            ("stale selection calls", rate("bm_repair_selection_stale_ticks_total")),
        ], "ops")
    add(4, 2023, "Latest repair target composition (slots)",
        "Latest selected slot count and unknown frontier-probe subset. Last-target markers are dispatch order, "
        "not necessarily minimum/maximum slot. These are gauges, not request success counts.", [
            ("selected slots", gauge("bm_repair_last_target_slots")),
            ("unknown frontier probes", gauge("bm_repair_last_target_unknown_slots")),
        ], "suffix:slots")
    add(5, 2024, "Root rebase detail — measured elapsed (ms/s)",
        "Elapsed sums for rebase execution attempts reaching detail emission. Parallel stake-worker intervals overlap; "
        "these are not wall-time partitions. Retries can emit again. Use enclosing root rebase wall for performance; "
        "do not add these sums to lifecycle time.", [
            ("{{stage}}", f"{rate('bm_replay_rebase_detail_ns_total', by='stage')} / 1e6"),
        ], "suffix:ms/s")
    add(5, 2025, "Root rebase work (/s)",
        "Rebase execution-attempt counts, including descendant attempts and stake undo/override entries. "
        "Retries can count again; these are not unique published descendants. Different work units; "
        "compare each series to its own prior window.", [
            ("{{stage}}", rate("bm_replay_rebase_detail_total", by="stage")),
        ], "ops")
    add(5, 2026, "Account read path mix (/s)",
        "Reads served by speculative/retained scratch, rooted unflushed hot writes, or durable base fallback. "
        "Path counts are not disk I/O or transaction counts. A hot path may remain absent when unused.", [
            ("scratch / retained parent", rate("bm_overlay_get_scratch_total")),
            ("rooted unflushed hot", rate("bm_overlay_get_hot_total")),
            ("durable base fallback", rate("bm_overlay_get_base_total")),
        ], "ops")
    add(6, 2027, "Verification pending populations and retention floor",
        "Separate gauges: computed waiting for attestation and confirmed cluster hash waiting for computation. "
        "Oracle floor is a slot marker, shown on the right axis; it is not an evidence count.", [
            ("computed waiting", gauge("bm_bankhash_computed_pending")),
            ("cluster waiting", gauge("bm_bankhash_confirmed_cluster_pending")),
            ("oracle retention floor (slot)", gauge("bm_bankhash_oracle_floor_slot")),
        ])
    out[6][-1]["fieldConfig"]["overrides"] = [{
        "matcher": {"id": "byName", "options": "oracle retention floor (slot)"},
        "properties": [{"id": "custom.axisPlacement", "value": "right"}, {"id": "unit", "value": "suffix:slot"}],
    }]
    add(6, 2028, "Root and processed selection events (/s)",
        "Counts of selection/application events, not slot-number advancement. Tower-local durability roots can precede "
        "supermajority finality. Use slot markers and applied-root lead alongside these rates.", [
            ("processed selected", rate("bm_replay_shadow_processed_selected_total")),
            ("cluster confirmations", rate("bm_replay_cluster_confirmed_total")),
            ("supermajority roots applied", rate("bm_replay_root_applied_supermajority_total")),
            ("tower roots applied", rate("bm_replay_root_applied_tower_total")),
        ], "ops")
    add(6, 2029, "Durability / retention spans (slots)",
        "Workspace minus applied durable root and applied root lead over cluster supermajority root. "
        "Different gaps, not backlog counts or verification coverage.", [
            ("unrooted workspace span", gauge("bm_replay_unrooted_span_slots")),
            ("applied root ahead of supermajority", gauge("bm_replay_applied_root_lead_slots")),
        ], "suffix:slots")
    add(6, 2030, "Confirmation and gossip retained entries",
        "Separate maps/populations; not additive. Required intake belongs to frozen slots. "
        "Read with budget pressure and admission rejection reasons.", [
            ("confirmation {{map}}", f"max by(map)({metric('bm_replay_commitment_retained_entries')})"),
            ("intake required={{required}}", f"max by(required)({metric('bm_replay_commitment_intake_entries')})"),
            ("gossip parked", gauge("bm_replay_gossip_retained_entries")),
        ])
    add(6, 2031, "Evidence and observer memory accounting",
        "Confirmation reservations by kind and observer scratch union bytes. These can be included in retained accounting "
        "elsewhere; do not sum across panels or treat as RSS.", [
            ("confirmation {{kind}}", f"max by(kind)({metric('bm_replay_commitment_reserved_bytes')})"),
            ("observer scratch", gauge("bm_replay_observer_scratch_bytes")),
        ], "bytes")
    add(6, 2032, "Retained bank and view populations",
        "Frozen records, observer banks, live view/scratch instances and identity records have different lifetimes; "
        "not additive. Rising counts with stalled roots suggest retention pressure, not a proven memory leak.", [
            (label, gauge(name)) for label, name in [
                ("frozen records", "bm_replay_frozen_bank_count"),
                ("observer banks", "bm_replay_observer_bank_count"),
                ("live views", "bm_replay_observer_live_views"),
                ("live scratches", "bm_replay_observer_live_scratches"),
                ("retained identities", "bm_replay_identity_retained"),
                ("max branch depth", "bm_replay_observer_max_branch_depth"),
            ]
        ])
    add(6, 2033, "Exact-identity dispositions (/s)",
        "Identity lifecycle events can overlap across time; not an exclusive partition or success percentage. "
        "Rooted/canonical identities and orphaned/duplicate/overcost events explain replay work versus useful progress.", [
            (label, rate("bm_replay_identity_" + label + "_total"))
            for label in ["computed", "canonical", "rooted", "duplicate_dumped", "orphaned", "overcost"]
        ], "ops")
    add(1, 2034, "Retained execution and selection outcomes (/s)",
        "Retained primary/sibling executions, skips/failures and observer replacement events. "
        "These counters have no reason breakdown; do not infer time lost or a specific cause from event counts.", [
            ("executed", rate("bm_replay_speculative_executed_total")),
            ("failed", rate("bm_replay_speculative_failed_total")),
            ("skipped", rate("bm_replay_speculative_skipped_total")),
            ("evicted", rate("bm_replay_observer_evicted_total")),
            ("superseded", rate("bm_replay_observer_superseded_total")),
            ("recent veto", rate("bm_replay_shadow_veto_recent_total")),
            ("already voted veto", rate("bm_replay_shadow_veto_voted_total")),
            ("estimated cost rejected", rate("bm_replay_cost_admission_rejected_total")),
            ("actual cost rejected", rate("bm_replay_cost_actual_rejected_total")),
        ], "ops")
    add(3, 2035, "Execution batch shape and write work (/s)",
        "Batch/group/call/write counts are distinct work units, not threads or throughput acceptance. "
        "Use to explain a workload/scheduler shape change alongside tx/slot and execute wall cost.", [
            ("execute batches", rate("bm_replay_execute_batches_total")),
            ("execution groups", rate("bm_replay_exec_groups_total")),
            ("apply-write calls", rate("bm_replay_apply_writes_calls_total")),
            ("staged writes", rate("bm_replay_staged_writes_total")),
            ("SVM timing batches {{mode}}", rate("bm_replay_svm_timing_batches_total", by="mode")),
        ], "ops")
    add(6, 2036, "Additional vote evidence losses and invariant events (/s)",
        "Future-bound vote rejection and shadow hand-off loss can affect evidence availability; "
        "confirmed-chain violations need investigation alongside fatal state. Optional series may be absent before first event.", [
            ("vote too far ahead", rate("bm_votelistener_too_far_ahead_total")),
            ("shadow hand-off dropped", rate("bm_votelistener_shadow_send_dropped_total")),
            ("confirmed-chain violation", rate("bm_replay_confirmed_violation_total")),
            ("core-BPF migration failed (warn/continue)", rate("bm_replay_core_bpf_migration_failed_total")),
        ], "ops")
    add(7, 2037, "Sibling-version input and completion work (/s)",
        "Sibling-version events are additional work, not an additive primary replay throughput. "
        "Drops have no reason breakdown. Compare with identity dispositions and retained memory.", [
            ("sibling shreds", rate("bm_shred_sibling_shreds_total")),
            ("sibling slots", rate("bm_shred_sibling_slots_total")),
            ("sibling completions", rate("bm_shred_sibling_completions_total")),
            ("sibling drops", rate("bm_shred_sibling_drops_total")),
            ("sibling promotions", rate("bm_shred_sibling_promotions_total")),
            ("replay sibling completions", rate("bm_replay_sibling_completions_total")),
        ], "ops")
    add(7, 2038, "Sibling retained payload bytes",
        "Sibling-version payload ownership; read beside primary window/resident/spill accounting. Not whole-process memory.", [
            ("sibling bytes", gauge("bm_shred_sibling_bytes")),
        ], "bytes")
    add(6, 2039, "Oracle vote intake and replay vote candidates (/s)",
        "Candidates observed during replay and oracle intake outcomes are different populations. "
        "Intake rejection/duplicate outcomes explain evidence processing, not transaction failure or mismatches.", [
            ("replay vote candidates", rate("bm_replay_vote_candidates_total")),
            ("oracle {{outcome}}", rate("bm_bankhash_oracle_intake_total", by="outcome")),
        ], "ops")
    advance = slope("bm_replay_shadow_processed_slot")
    previous = advance.replace(f"[{WINDOW}]", f"[{WINDOW}] offset {WINDOW}")
    add(0, 2040, "Is advancement improving? vs previous equal window",
        "Current signed processed-slot slope minus previous non-overlapping window slope. Positive = faster than the previous window, "
        "not necessarily catching up. Workload, slot skips, configuration, cache warm-up and restarts confound attribution. "
        "Windows crossing non-replay phase are suppressed; no build/restart identity is available.", [
            ("advancement change", f"({advance}) - on(instance) ({previous})"),
            ("unchanged", "vector(0)"),
        ], "suffix:slots/s")
    raw = panel(2019, "Raw metric — latest samples with all labels",
                "All selected metric series, without aggregation. Counters are cumulative here. No data is not zero.",
                [("", '{instance="$instance",__name__=~"$raw_metric"}')], kind="table")
    raw["targets"][0].update({"instant": True, "format": "table"})
    raw["options"] = {"showHeader": True, "cellHeight": "sm"}
    raw["fieldConfig"]["defaults"].pop("custom")
    out[8].append(raw)
    add(8, 2020, "Selected counter rate — *_total only",
        "Raw per-series rate preserving all labels. Only *_total metrics are selected; choose a counter in Raw metric. "
        "No rates are inferred for gauges. Counters without this suffix remain accessible as raw values.", [
            ("", 'rate({instance="$instance",__name__=~"$raw_metric",__name__=~"bm_.*_total"}[$window])'),
        ])
    return out


def flatten(panels, origin=""):
    for p in panels:
        if p["type"] == "row":
            origin = p["title"]
            yield from flatten(p.get("panels", []), origin)
        else:
            yield p, origin


def destination(title, origin):
    if title in {"Replay wall cost per slot", "Feed loop wall breakdown (ms/s)"}:
        return 0
    if origin in ROWS:
        return ROWS.index(origin)
    if title in {"Phase", "Replay pipeline alive", "Fatal halt", "Frontier stall (s)",
                 "Slot markers - live, fork choice, and trust frontiers", "Fidelity",
                 "Replay wall cost per slot", "Feed loop wall breakdown (ms/s)"}:
        return 0
    if title in {"Replay output & workload shape", "Replay bottleneck ratios"}:
        return 2
    if "Native program-cache" in title or "cache samples" in title.lower() or "Cache samples" in title:
        return 3
    if "parallelism" in title or "Serial fractions" in title:
        return 3
    if "Base read-cache" in title or "Overlay reads" in title or "Overlay queues" in title:
        return 5
    if any(s in title for s in ["Root write substages", "Root coordinator substages"]):
        return 5
    if origin.startswith("Replay wall accounting") or origin.startswith("Replay performance"):
        return 2
    if origin.startswith("Storage") or "Persistent-store" in title:
        return 5
    if origin.startswith("Repair") or "Repair flow" in title:
        return 4
    if origin.startswith("Fidelity") or origin.startswith("Observer") or any(s in title for s in ["commitment", "evidence", "Confirmed chain", "Tower switch"]):
        return 6
    if origin.startswith("Bootstrap") or origin.startswith("Ingest"):
        return 7
    if origin.startswith("Shred window") or origin.startswith("Pipeline") or any(s in title for s in ["Shred window", "Pipeline back", "Catch-up distances", "Prefetch faults"]):
        return 1
    return 7


def compose(original):
    d = copy.deepcopy(original)
    additions = supplemental()
    groups = {i: [] for i in range(len(ROWS))}
    # Superseded by signed forward-progress and distance graphs; remove misleading
    # legacy EMA net gain and percentage/ETA from the landing screen.
    retired = {"Are we gaining? - replay rate vs tip rates", "Replay slots/s",
               "Candidate attempt outcomes (/s)", "Throughput — tx/s & entries/s",
               "Catch-up distances and buffered work", "Replay backlog - buffered / parent stall"}
    for p, origin in flatten(d["panels"]):
        if 2000 <= p["id"] < 2200 or p["title"] in retired:
            continue
        p["description"] = p.get("description", "").split("\n\nSection guide:\n", 1)[0]
        for target in p.get("targets", []):
            if "expr" in target:
                target["expr"] = target["expr"].replace("$__rate_interval", "$window")
                # Liveness has a fixed detection window; performance smoothing
                # must not make a stalled heartbeat look alive for 30 minutes.
                target["expr"] = re.sub(r'(bm_\w+_heartbeat_total\{[^}]*\})\[\$window\]', r'\1[30s]', target["expr"])
        defaults = p.get("fieldConfig", {}).get("defaults", {})
        defaults["noValue"] = "No data"
        if p["title"] == "Fatal halt":
            for mapping in defaults.get("mappings", []):
                if "0" in mapping.get("options", {}):
                    mapping["options"]["0"]["text"] = "NO FATAL"
        if "custom" in defaults:
            defaults["custom"]["spanNulls"] = False
        if any("heartbeat_total" in t.get("expr", "") for t in p.get("targets", [])):
            note = " Heartbeat rates use a fixed 30s window (six 5s scrapes), independent of performance smoothing."
            if note not in p.get("description", ""):
                p["description"] = p.get("description", "") + note
        # Old ETA/progress remain diagnostics, explicitly not the outcome score.
        if p["title"] in {"Caught-up % (vs vote tip)", "ETA to vote tip", "Ingest headroom (vs live edge)"}:
            group = 7
        else:
            group = destination(p["title"], origin)
        groups[group].append(p)

    for i in groups:
        # Stable explicit ordering of outcome and detailed panels.
        groups[i] = additions[i] + groups[i]
    # Four small status panels precede the outcome graphs.
    status_titles = ["Phase", "Replay pipeline alive", "Fatal halt", "Frontier stall (s)"]
    groups[0].sort(key=lambda p: status_titles.index(p["title"]) if p["title"] in status_titles else 4)
    d["panels"] = []
    y = 0
    for i, title in enumerate(ROWS):
        collapsed = i != 0
        row = {"id": 2100 + i, "type": "row", "title": title,
               "collapsed": collapsed, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}
        y += 1
        children = []
        if groups[i]:
            first = groups[i][0]
            first["description"] = first.get("description", "") + "\n\nSection guide:\n" + GUIDES[i]
        x, line_height = 0, 0
        for p in groups[i]:
            if p.get("targets"):
                p["interval"] = "5s"
            if p["type"] == "timeseries":
                p["maxDataPoints"] = 2000
                custom = p["fieldConfig"]["defaults"].setdefault("custom", {})
                custom["spanNulls"] = False
                if p["fieldConfig"]["defaults"].get("unit") == "percentunit":
                    custom.update({"axisSoftMin": 0, "axisSoftMax": 1})
                if p["id"] == 2000:
                    custom.update({"axisSoftMin": 0, "axisSoftMax": 6})
                if p["id"] in {2001, 2040}:
                    custom.update({"axisSoftMin": -2, "axisSoftMax": 2})
            w = 6 if i == 0 and p["title"] in status_titles else 12
            h = 4 if p["type"] == "stat" else 9
            if x + w > 24:
                y += line_height
                x, line_height = 0, 0
            p["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
            children.append(p)
            x += w
            line_height = max(line_height, h)
        y += line_height
        d["panels"].append(row)
        if collapsed:
            row["panels"] = children
        else:
            d["panels"].extend(children)
    variables = [v for v in d["templating"]["list"] if v["name"] not in {"window", "raw_metric"}]
    variables += [
        {"name": "window", "label": "Smoothing / comparison window", "type": "custom",
         "query": "1m,5m,10m,15m,30m", "current": {"text": "5m", "value": "5m"},
         "options": [{"text": v, "value": v, "selected": v == "5m"} for v in ["1m", "5m", "10m", "15m", "30m"]],
         "multi": False, "includeAll": False},
        {"name": "raw_metric", "label": "Raw metric (row 09)", "type": "query", "datasource": DS,
         "query": {"query": 'label_values({instance="$instance",__name__=~"bm_.+"}, __name__)', "refId": "raw-metrics"},
         "current": {"text": "bm_replay_slots_total", "value": "bm_replay_slots_total"},
         "refresh": 2, "sort": 1, "multi": False, "includeAll": False, "options": []},
    ]
    d["templating"]["list"] = variables
    d.update({"title": "BM metrics", "version": 23,
              "description": "Question-led operator console: useful advancement, catch-up, blocked replay, exclusive wall costs, program reuse, repair, database efficiency and exact-hash coverage. Operator-reported 300 ms nominal pace and future 200 ms readiness are references, not benchmark claims.",
              "refresh": "5s"})
    return d


def source_catalog():
    """Documented metric families, resolving literal/constant describe! names."""
    catalog = {}
    for base in [ROOT / "lib", ROOT / "bin"]:
        for path in sorted(base.rglob("*.rs")):
            if "tests" in path.stem or "tests" in path.parts:
                continue
            src = path.read_text().split("\n#[cfg(test)]")[0]
            constants = dict(re.findall(r'const\s+(\w+)\s*:\s*&str\s*=\s*"(bm_[^"]+)"', src))
            for kind, token, help_text in re.findall(
                r'describe_(counter|gauge|histogram)!\(\s*("bm_[^"]+"|\w+)\s*,\s*"((?:[^"\\]|\\.)*)"', src, re.S
            ):
                name = token.strip('"') if token.startswith('"') else constants.get(token)
                if name:
                    catalog[name] = {"kind": kind, "help": help_text, "source": str(path.relative_to(ROOT))}
    return catalog


def validate(d, require_parser=False):
    try:
        import promql_parser
    except ImportError:
        if require_parser:
            raise SystemExit("Install promql-parser or run: uv run --with promql-parser ops/grafana/dashboard.py --check --promql")
        promql_parser = None
    ids, expressions = set(), []
    def visit(panels):
        boxes = []
        for p in panels:
            assert p["id"] not in ids, f"duplicate panel id {p['id']}"
            ids.add(p["id"])
            g = p["gridPos"]
            assert 0 <= g["x"] and g["x"] + g["w"] <= 24 and g["h"] > 0, p["title"]
            for q, b in boxes:
                overlap = (g["x"] < b["x"] + b["w"] and b["x"] < g["x"] + g["w"]
                           and g["y"] < b["y"] + b["h"] and b["y"] < g["y"] + g["h"])
                assert not overlap, f"overlap: {p['title']} / {q}"
            boxes.append((p["title"], g))
            visit(p.get("panels", []))
            for t in p.get("targets", []):
                expr = t.get("expr", "")
                if not expr:
                    continue
                expressions.append((p["title"], expr))
                assert not re.search(r'\$__(?:rate_interval|interval|range)', expr), f"range-dependent calculation: {p['title']}"
                if promql_parser:
                    resolved = expr.replace("$window", "5m").replace("$instance", "test:9100").replace("$raw_metric", "bm_replay_slots_total")
                    try:
                        promql_parser.parse(resolved)
                    except ValueError as e:
                        raise AssertionError(f"{p['title']}: {e}\n{resolved}") from e
    visit(d["panels"])
    catalog = source_catalog()
    # The registry contains dynamic HELP entries as well; source presence checks
    # catch typos without pretending this lightweight scanner is a Rust parser.
    sources = "\n".join(p.read_text() for base in [ROOT / "lib", ROOT / "bin"] for p in base.rglob("*.rs"))
    used = set()
    for title, expr in expressions:
        for name in re.findall(r'\b(bm_[a-z][a-z0-9_]+)\s*[{\[]', expr):
            assert name in sources, f"unknown source metric {name} in {title}"
            used.add(name)
            if catalog.get(name, {}).get("kind") == "counter":
                assert not re.search(rf'deriv\({name}\b', expr), f"counter derivative: {name}"
            if catalog.get(name, {}).get("kind") == "gauge":
                assert not re.search(rf'(?:rate|increase)\({name}\b', expr), f"gauge rate: {name}"
    assert d["uid"] == "bm-substrate"
    assert d["refresh"] == "5s"
    assert all(p.get("interval") == "5s" for p, _ in flatten(d["panels"]) if p.get("targets"))
    recomposed = compose(d)
    if recomposed != d:
        old = {p['id']: p for p, _ in flatten(d['panels'])}
        changed = [p['title'] for p, _ in flatten(recomposed['panels']) if old.get(p['id']) != p]
        raise AssertionError(f"layout is not idempotent; changed panels: {changed}")
    print(f"Validated {len(ids)} panel/row IDs, layout bounds/non-overlap, {len(expressions)} queries, "
          f"{len(used)} explicitly referenced metrics; PromQL parser={'yes' if promql_parser else 'not run'}.")
    print(f"Documented families: {len(catalog)}; dedicated queries: {len(set(catalog) & used)}; "
          f"raw explorer only: {len(set(catalog) - used)}.")
    return catalog, expressions


def coverage(catalog, expressions):
    lines = ["# Dashboard metric coverage", "", "Generated by `python3 ops/grafana/dashboard.py --write`. "
             "Source HELP/TYPE declarations own semantics; this index is navigation, not a replacement metric catalogue.", "",
             "Every exported `bm_*` family is selectable in row 09, including optional series absent until first use. "
             "The table indexes statically discoverable HELP declarations; dynamic declarations are not exhaustively parsed. "
             "Raw-only means no dedicated interpretation panel yet, not missing telemetry.", "",
             "| Metric | Type | Dedicated panels (otherwise row 09) |", "|---|---|---|"]
    for name, meta in sorted(catalog.items()):
        titles = sorted({title for title, expr in expressions if re.search(rf'\b{re.escape(name)}\b', expr)})
        lines.append(f"| `{name}` | {meta['kind']} | {'; '.join(titles) if titles else 'Raw explorer'} |")
    return "\n".join(lines) + "\n"


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--write", action="store_true", help="regenerate local dashboard layout and coverage index")
    args.add_argument("--check", action="store_true", help="validate checked-in dashboard")
    args.add_argument("--promql", action="store_true", help="require the optional PromQL parser")
    options = args.parse_args()
    d = json.loads(PATH.read_text())
    if options.write:
        d = compose(d)
    catalog, expressions = validate(d, options.promql)
    report = coverage(catalog, expressions)
    report_path = PATH.with_name("metric-coverage.md")
    if options.write:
        PATH.write_text(json.dumps(d, indent=2, ensure_ascii=False) + "\n")
        report_path.write_text(report)
    elif options.check:
        assert report_path.read_text() == report, "metric coverage changed; run --write"


if __name__ == "__main__":
    main()
