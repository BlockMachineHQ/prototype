# BM metrics — native-cutover dashboard

Import **[bm-dashboard.json](bm-dashboard.json)** into Grafana and select the
Prometheus datasource and one bm instance. UID `bm-substrate` is preserved.
This local export is dashboard revision **26**; changing it does not publish it.

## Reading order

| Row | Focus |
|---|---|
| 01 · Native progress, roots and input status | Actual published Bank slots and applied durable root, signed gaps to gossip tip, executed slots/s, last checkpoint persistence result, phase and input support/heartbeats. |
| 02 · Shred buffering and transport | Shred storage/residency, queues, input funnel, FEC, completions, sibling payloads and transport losses. |
| 03 · Repair supply and losses | Target composition, stale-root suppression, requests/responses/expiry, peers/budget and decode hand-off. |
| 04 · Snapshot acquisition | Acquisition mode, download progress, extraction byte/file/account counters and lifecycle flags. |
| 05 · Raw evidence explorer | All exported `bm_*` names, labeled samples and rates for selected `*_total` counters. |

Section guidance is in the first panel's info tooltip. The
[coverage index](metric-coverage.md) maps **99 emitter-backed metric families** to
dedicated panels, with emission source paths. Optional metrics may be absent
until first use; historical series can remain in a datasource after retirement.
No data means unknown, not a measured zero.

## Native cutover and interpretation

Native boundary telemetry uses **four families / six series**. Describing the
families does not initialize any samples. Emission retains no Banks and performs
only facade metric updates plus the bridge's atomic stopped-serving check.

| Family | Meaning and emission boundary |
|---|---|
| `bm_native_executed_slots_total` | One per successful native execution, verification, identity and notification fence completion, before subsequent consensus admission. Branch/replacement work counts; vote selection/reset does not. Absent before first success. |
| `bm_native_applied_root_slot` | Slot after successful native storage/BankForks root application, before later catalog/repair refresh. Absent before first application. Neither a root proposal, cluster finality nor a clean checkpoint receipt. |
| `bm_native_published_slot{commitment="processed\|confirmed\|finalized"}` | Actual successful bridge Bank publication, including bootstrap. Processed may regress. Confirmed never substitutes a higher attested candidate for the served Bank. Processed/confirmed stop updating when serving is stopped; finalized can continue. Three fixed label values. |
| `bm_native_checkpoint_success` | Last returned consuming persistence result: 1 only after backend clean commit succeeds; 0 on returned preflight/backend error. No sample for authorization alone. Absent before a result; no invented success/error on panic. |

The landing row plots actual publication/root slots, their **signed distance to
the gossip-tip proxy**, executed work/s and the last persistence result. Positive
gap means behind that proxy; negative means ahead. Tip support can expire and
the tip can be stale or capped. The gossip tip is not an independent oracle.
Executed work is not net slot advancement or proof of contiguous coverage.
Checkpoint results can miss the final scrape when the process exits; no data
does not establish success. No replay heartbeat, account-store cost or fanout
delivery instrumentation is introduced. Phase/input heartbeats alone remain
insufficient to establish progress or durability.

The former SVM/overlay, scheduling, oracle, modeled catch-up and fidelity views
remain retired. **Confirmation is not executed-vote oracle verification.**

Native bootstrap shares download and extraction counters but bypasses the old
snapshot entrypoints that emitted base-account count, base append-vec count and
mmap duration; those declaration-only views are removed too. Shred-window bytes
remain useful BM storage telemetry, but are not account-store memory or RSS.
Complete payloads are not necessarily ready to replay. Repair responses and
completions are not a joined request cohort or proof of a replay unblock.

`bm_votelistener_native_send_dropped_total` counts **votes**, including native
forwarding channel full/disconnected losses and batches rejected by native
gossip intake capacity. It replaces the old shadow transport name. It does not
count confirmation failures or oracle mismatches.

Remaining instrumentation recommendations, when operational diagnosis requires
them, are a replay-loop heartbeat and account-store cost/capacity and fanout
delivery/back-pressure at their owning operations. Current gates belong in
[STATUS.md](../../STATUS.md).

## Time and sample semantics

- Dashboard refresh and minimum query interval remain **5s**. Refresh creates no
  samples; the operator-reported scrape cadence is 5s.
- Rate smoothing uses the selected **1m, 5m (default), 10m, 15m or 30m** window,
  independently of the time picker. Heartbeats use a fixed **30s** window.
- Graphs allow 2,000 points per series; wider ranges can hide short-lived events.
  Legend Mean averages displayed samples, and Last may be an older non-null
  sample. Neither establishes current process health.
- Annotate deployments with revision, instance and configuration; exclude
  bootstrap/restart windows when comparing stable input workloads.

## Local maintenance and validation

JSON owns retained panel definitions. `dashboard.py` owns the explicit retained
panel IDs, supplemental panels, row layout and emitter-backed coverage index.
It rejects missing emitter references rather than silently dropping them during
regeneration. Its lightweight scan resolves unambiguous constants and the
inspected native gossip rejection match, excludes test modules (including ones
before production code) and excludes legacy snapshot entrypoints. This is not
a Rust call-graph proof; inspect new emitters and their native callers too.

```sh
python3 ops/grafana/dashboard.py --write
python3 ops/grafana/dashboard.py --check
# With promql-parser 0.10.0 available:
python3 ops/grafana/dashboard.py --check --promql
```

Checks cover JSON loading, unique IDs, panel bounds/non-overlap, idempotence,
emitter-backed panel/variable metric references, counter/gauge misuse, fixed
cadence, range-independent query windows and coverage-index freshness. Optional
PromQL validation parses every query. These local checks do not establish live
labels, samples or datasource mapping.

### Revision 24 → 25 cleanup record

- **91 old panels removed; 8 focused input/lifecycle panels added:** 122 → 39
  data panels, with rows reduced from 9 to 5.
- **146 old metric names removed from dedicated queries; 1 renamed native
  transport metric added:** 240 → 95 distinct referenced families.
- Queries reduced **407 → 119**. Coverage now lists emission sites instead of
  treating HELP declarations as evidence of runtime telemetry.
- Local validation passed with the existing isolated parser environment:

```sh
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/dashboard-check/bin/python ops/grafana/dashboard.py --check --promql
git diff --check -- ops/grafana bin/bm/src/metrics.rs
```

Result: revision 25, **44 panel/row IDs, 119 parsed queries, 95 emitter-backed
metric references**, valid layout and idempotent regeneration. No live Grafana
or remote-host validation was performed.

### Revision 25 → 26 boundary visibility

- Added **4 panels** and **4 metric families / 6 series**; no old metrics restored.
- Current artifact: **43 data panels, 5 rows, 129 queries, 99 referenced families**.
  Relative to revision 24: 91 old panels and 146 old names remain removed; 12
  panels and 5 names added (including the renamed native gossip transport).
- The same local dashboard command above passes with **48 panel/row IDs**, every
  query parsed, emitter references matched and coverage/idempotence checked.
- `cargo clippy --locked -p bm-replay -p bm --all-targets -- -D warnings` passed.
- Existing boundary regressions passed: `cargo test --locked -p bm-replay publication`
  (3 tests), plus the `failed_root_refresh_never_publishes_staged_account_updates_or_checkpoint`
  and `native_live_unified_scheduler_roots_and_joined_checkpoint` filters (1 each).
- Package format check found an unrelated existing `let ... else` wrap in
  `native_feed.rs`'s test at line 832; this is left to the parent's formatting
  pass. Changed emission files pass standalone rustfmt checking.
