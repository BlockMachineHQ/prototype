# lib documentation, reachability and pinned-Agave audit

## Outcome and provenance

Operator requested an exhaustive, multi-agent review of all `lib/` Rust sources,
their comments/tests, citation-anchored Agave comparisons, and metrics consumers
including `bin/bm` and Grafana. Operator then approved prose corrections and
observational changes (Tier 1+2), with behavioral/API cleanup deferred (Tier 3).

Initial source review started around `c0aca85`; other operator work advanced the
branch during research. Implementation began on a verified clean worktree at
`af879f3082ef067c01c8a47ba36a597b6e7b40e7`. Findings were rechecked before editing.
This report describes that base plus the accompanying uncommitted audit patch;
source-symbol references below avoid treating initial review line numbers as
stable after edits. No host operation or deployment was part of this patch.

Dependency authority is Cargo.toml/Cargo.lock, specifically Agave fork revision
`f03c7c3521c2fea0ca44507739ad7b1bf0afd374`. The matching source was found and its
HEAD verified at `~/.cargo/git/checkouts/agave-1f7b66ec7d5892f3/f03c7c3`.
The separate `~/Projects/Solana/agave` checkout at `3e516432e5` is an older export
branch above vanilla `c4b48df969`; it is useful history, **not the build pin**.
Earlier review claims that these trees differ only in snapshot unpacking are
withdrawn: the fork has additional runtime/consensus/scheduler exports and
adaptations. Each cited comparison must use the relevant pinned file.

This was a source audit plus local regression validation, not proof that every
comment is correct, every branch reachable, or bm independently matches Agave
on arbitrary inputs. No live performance/48-hour/parity acceptance is claimed.

## Corrections to preliminary conclusions

- **Hot hits are not impossible.** Active scratch and frozen-parent hits bypass
  the shared overlay, but rooted hot entries can be read during the interval
  between `commit_observer_bank` and asynchronous `complete_flush`. Calling the
  hot metric a current-slot read-your-writes measure was false. Calling the
  counter structurally dead was also too strong. It remains available.
- **Zero evictions is not dead code or proof of cache health.** Evictions are
  conditional on a watermark and asynchronous worker execution. A zero rate
  alone proves neither below-budget occupancy nor worker liveness. The new
  occupancy gauge supplies missing context, not an eviction-worker heartbeat.
- **`promote_scratch` is not the live write path.** Current retained replay writes
  durable selected state via `ObserverRootWriter` and `commit_observer_bank`.
  Compatibility/test promotion paths are not evidence of production routing.
- **The SLOT stage sequence was not inverted.** `post_execute` intentionally
  measures cache-sample emission/result propagation before `freeze`, whose
  documented scope includes finalization, vote projection and outcome creation.
  Array-label order is not a chronological contract; transitions were preserved.
- **Tower block IDs were not an Alpenglow mismatch.** The pinned
  `Blockstore::get_block_id` has mode-dependent behavior. Tower uses the terminal
  shred Merkle root; citing double-Merkle Alpenglow behavior as a Tower defect
  was a false positive.
- **`Prefilter::set_root` was not a broken monotone operation.** Downward handoff
  reanchoring via atomic `store` is intentional; the negative explanation of why
  `fetch_max` would be wrong needed clarification, not a behavior change.
- **Elapsed time is not CPU time.** The earlier dashboard v20 claim that mixed
  stage timers sum to CPU cores, and the related changelog claims of true
  utilization/unclosed-scope detection, are withdrawn by v21. Scopes overlap,
  timers include waits, and publication/scraping is not atomic.
- Initial counts such as “about 50 findings” or “230+ healthy metrics” were
  review summaries, not a mechanical proof of completeness or live health.

## Consolidated findings and disposition

Severity denotes operational impact, not the size of the edit. “Docs fixed”
does not claim the associated behavioral limitation was fixed. Grouped rows
combine duplicate reports from independent reviewers.

### Replay pipeline, state and telemetry

| ID | Class / severity | Evidence and discrepancy | Disposition |
|---|---|---|---|
| R01 | DOC / medium | `metrics.rs::OVERLAY_GET_HOT`, `callback.rs::get_account_shared_data`, `observer.rs::*::get_with_location`: shared hot was described as active-slot writes, which are served by scratch/frozen deltas. | Docs fixed; added shared `get_scratch` counter at actual hit sites, including tombstones; pinned preimages excluded. |
| R02 | Observation gap / medium | `read_cache.rs::take_stats`: hits/misses/evicts provided no current occupancy; zero evictions was overinterpreted. | Added accounted `data_size` gauge, sampled without reset; disabled cache reports zero. It is not total RSS. |
| R03 | DEAD / medium | `feed.rs::SlotProfile`: `oracle_reconcile_ns`, `housekeeping_ns`, `promote_scratch_ns` had accumulation/emission but no assignment. | Removed fields, emits, HELP/constants and affected dashboard targets. Existing exclusive wall scopes remain. |
| R04 | DEAD / medium | `metrics.rs::SPECULATIVE_HASH_AGREE/DISAGREE`: declarations/HELP outlived the removed canonical-vs-speculative emission. | Removed catalogue entries. No replacement comparison or parity guarantee invented. |
| R05 | MISMATCH / medium | `feed.rs::replay_slot`: `take_slot_ns` received literal zero from the live selection path. | Timed the `peek_slot_version` call supplying selected entries; carry time with entries into replay. Excludes discarded discovery peeks and failed/non-retained outcomes. |
| R06 | DEAD / medium | `shadow.rs::record_selection`: no live call updated the HSF transition field emitted by feed. | Sample before each live Tower selection attempt, including vetoes. Counts sampled head changes, not every internal HSF mutation. |
| R07 | DOC / high | `metrics.rs::CONFIRMED_VIOLATION` said fatal/extraction-poisoned; `feed.rs::sync_confirmed_chain` records nonfatal ambiguity. `confirmed.rs` cited nonexistent `confirmed_ambiguous_total`. | Corrected HELP and names: one counter increment per sync with new ambiguity; root application adjudicates. |
| R08 | DOC / medium | `feed.rs::check_reconcile` constructs `BankHashMismatch` in harness paths; live rooted mismatch becomes `RootWriteError::State` and fatal reason `observer_root_write`. | Corrected routing docs. Typed live mismatch/fatal-label redesign deferred. |
| R09 | DOC / medium | `metrics.rs::BANKHASH_RECONCILED`: emission uses matched + mismatched; “exactly reconciled” implied only success. | Described final comparison outcomes, not matches. Counter history/meaning preserved. |
| R10 | DOC / medium | `oracle.rs::pending`: partial-only cluster tallies excluded; HELP claimed inclusion. Lag HELP named retained execution while callers use processed serving/Tower state. | Corrected pending populations and actual lag bases. |
| R11 | Metadata gap / low | `feed.rs::emit_confirmed_chain_metrics` string-literal identity families; observer live gauges/program discovery lacked HELP. | Added seven identity constants/describes and missing observer/program HELP; names preserved. |
| R12 | DOC / low | Retained-owner HELP omitted program-cache owners; SVM timing HELP said all values were scaled upstream microseconds. | Listed actual owners; distinguished 13 scaled stages and native `call`/`account_lookup` nanoseconds. |
| R13 | DOC / low | `OVERLAY_GET_BASE` increments before cache lookup; `REPLAY_SVM_LOAD_NS` wraps scratch-first callback, not only store. | Corrected fallback/timing descriptions; no claim all fallback reads reach disk or base. |
| R14 | DOC / low | `MAX_BUFFERED_SLOTS` comment still said 8192; `last_advance_at` cited removed `replay_ready_slots`. | Corrected current capacity and live update path. |
| R15 | DEAD + DOC / low | `confirmed.rs::ConfirmedChainStats.evicted` unused; overflow asserts rather than evicts; `entries_between` unused. Phase-5 retirement was already shipped. | Removed unused field/helper; documented fail-loud overflow and current root retirement. |
| R16 | DOC / medium | `shadow.rs` claimed full ungated gossip; admission filters apply before parking. Veto/switch counters include missing context, zero stake, ambiguous progress as well as proof failures. | Broadened HELP/docs; documented hash-exact/purged-progress adaptation without changing selection. |
| R17 | DOC / low | `commitment.rs::tallies` claimed removal at crossing; code retains evidence for split detection until root/age-out. `stale_votes` also includes ahead-of-window drops. | Corrected both field contracts. |
| R18 | DOC / low | `observer.rs::MAX_DELTA_UNION_BYTES` is a test/compatibility alias, not independently enforced budget; `bytes()` is diagnostic. | Pointed at shared retained-budget enforcement including program/state/metadata owners. |
| R19 | DOC / low | Scratch location described only active speculative scratch; frozen deltas also produce it. `checkpoint_on_shutdown` rejected observer authority with inverted error text. | Corrected location and error message; authority condition unchanged. |
| R20 | DOC / low | `OBSERVER_BANK_COUNT` docs included separate dead ledger; branch-depth HELP claimed fixed512 despite runtime override. | Corrected population and configured-limit enforcement (512 default/minimum). |
| R21 | DOC / low | `lib/replay/src/lib.rs` internal-only banner preceded public observer modules; Cargo gloss overclaimed independently verified bit-identity. | Corrected visibility banner and pointed parity acceptance at STATUS. |

### Citation-anchored Agave comparisons

| ID | Class / severity | bm claim versus pinned source | Disposition |
|---|---|---|---|
| A01 | Stale architecture / medium | `driver.rs`, `callback.rs`, `bankhash.rs` named `inspect_account_for_accounts_lt_hash`, `calculate_delta_lt_hash`, foreground128-pubkey chunks. Pin `runtime/src/bank/accounts_lt_hash.rs` uses async enqueue/finish. | Rewrote as bm load-time first-seen capture/net-fold adaptation; removed nonexistent/verbatim citations. No claim of full equivalence proof. |
| A02 | Stale citation / low | `fees.rs` cited `Bank::check_collector_account`; pinned function is `collector_type_checked` in `runtime/src/bank/fee_distribution.rs`. | Correct symbol, document return/interface adaptation; math unchanged. |
| A03 | Stale citation / low | `rewards.rs` commission/inflation line ranges pointed at unrelated plumbing/sysvar code; `features.rs` activation and `stakes.rs` restore citations drifted. | Replaced with pinned symbol-based sources in bank rewards, `compute_and_apply_new_feature_activations`, and `Stakes::load_from_deserialized_delegations`. |
| A04 | DOC / low | Driver default cost rationale said48M; pinned `cost-model/src/block_cost_limits.rs` uses60M. | Retained historical observation as history, corrected present default. Per-slot override unchanged. |
| A05 | DOC / low | Reward stores-per-block prose enumerated only legacy/350ms despite further regimes; `RewardCommission` omission undocumented; sysvar lamport doc omitted `.max(1)`. | Pointed at pinned SlotParams source, documented omitted metadata and one-lamport floor. |
| A06 | Intentional divergence / low | `receiver.rs::TURBINE_COALESCE` 1ms claimed Agave default5ms (`core/src/shred_fetch_stage.rs`). `read_cache.rs`100ms claimed verbatim versus pinned10ms wait. | Explicitly documented bm choices; timing unchanged. |
| A07 | Stale symbol / low | Shred vote tally cited nonexistent `consensus::SUPERMAJORITY_THRESHOLD` and `threshold_stake`; upstream uses `VOTE_THRESHOLD_SIZE` and inline cutoff. | Corrected sources; numeric values and strict-crossing semantics unchanged. Parity test no longer claims exact argument order. |
| A08 | Stale provenance / low | Tower vendored origin `3e51643` called current pin; fixture comments suggested dependency unit tests run in bm. | Origin/current-pin distinction explicit; dependency tests stay upstream. Mechanically checked bodies unchanged. |
| A09 | Stale citation / low | Snapshot vote signer, archive ordering and epoch-stakes shim line ranges stale. | Corrected source symbols/ordering references; archive/manifest codecs unchanged. |
| A10 | DOC / low | Builtins/migration/feature/timestamp prose mixed historic release labels with current fork exports. | Reanchored applicable claims to actual pin and symbol; historical evidence remains historical. |
| A11 | DOC / low | `read_cache.rs` claimed native map key was `(pubkey, slot)` and comparable contention; pinned cache keys by pubkey with exact requested-slot validation, unlike bm. Sampling also differs on empty shards. | Documented key-versus-validation distinction, local mutex sharding, sampling/cadence adaptations; no unmeasured contention-equivalence claim. |

### Other libraries and diagnostic tools

| ID | Class / severity | Evidence | Disposition |
|---|---|---|---|
| L01 | DOC + dead branch / low | `window.rs::FecBatch::default` sets32; docs claimed num_data learned from incoming headers. | Documented pinned fixed-FEC admission; branch removal/representation cleanup deferred. |
| L02 | DOC / low | `decode.rs` called `SlotComplete`16bytes despite two slots plus32-byte hash. | Corrected to48bytes. |
| L03 | DOC / medium | Prefetch metric counts every primary spilled take, not only Zone-H race; repair range records first/last dispatch order, not extrema. | HELP and dashboard descriptions corrected; counts/dispatch unchanged. |
| L04 | Metadata / low | Six sibling-retention families lacked HELP; above-window describe contradicted continuous forward-window tracking. | Added describes and spam/tracking semantics. |
| L05 | DOC / low | `snapshot::verify::ImageFold` unconditionally counts data_len while zero-lamport guard excludes hash/lamports. | Corrected prose; normal merge excludes zero-lamport winners; behavior unchanged. |
| L06 | DOC / low | `bm_download_pct` synthetic100 local/reuse path looked like completed network download. | Added HELP caveat; synthetic behavior unchanged. |
| L07 | DOC / low | `store::fold_base_winners` described shard-major partials; `base.rs` folds per append-vec. Checkpoint status-cache prose future tense. | Updated fold identity/partial semantics and current persistence ownership. |
| L08 | DOC / low | Bridge AccountReader claims existing production installer; none found.64-batch capacity claimed minutes/size guarantee without workload basis. | Documented reserved legacy API and count-bound, not time/RSS guarantee. API remains. |
| L09 | DOC / low | Gossip wait docs named nonexistent constants and implied automatic public-IP selection; carve capture ports attributed to CLI defaults. | Described caller parameters/capture fixture configuration; decoding consumers now documented. |
| L10 | Diagnostic bug / medium | `parity::conflict` derived direction-aware stream but emitted source-port heuristic labels/counters in relevant branches. | Use direction-aware stream consistently; added source-port collision and misdirected-shred regressions. |
| L11 | Unused helper / low | `parity::gossip_decode::decode_gossip_packet` had no repository consumer; detailed decoder owns current behavior. | Removed convenience wrapper; tested detailed native Ping/truncated-wire behavior. |

### Dashboard findings corrected in v21

| ID | Impact | Correction |
|---|---|---|
| G01 | Mixed elapsed scopes represented as CPU cores and additive total | Unstacked recorded stage elapsed (`thread-s/s`); handler reference width is not total CPU capacity. |
| G02 | Partial handler timing advertised as true utilization; non-idle feed time advertised as saturation | Explicit partial elapsed occupancy including waits; 0.75/0.90 are operator display guides. |
| G03 | Per-slot/per-tx numbers advertised as workload-invariant latency/bottlenecks | Mean workload-normalized costs, handler-time versus wall-time labels, selected-overhead/dispatch overlap stated. |
| G04 | Closure `sum without(stage)` divided by unlabeled `sum` returned no matching vector | Both operands aggregate by scope; single target legends scope. Near100% validates published accounting, not absent/unclosed scopes or atomic scraping. |
| G05 | Hot/base mix omitted scratch; cache zeros lacked occupancy context | Scratch hit rate and current cache bytes, separate axes; fallback includes W2 and store and is not exhaustive SVM-only read population. |
| G06 | Retired zero-valued phase counters plotted as active work | Removed dead timing targets; selected payload-peek boundary documented. |
| G07 | Oracle accounting gap subtracted combined pending including cluster-only evidence | Subtract computed-pending only; preserve caveat for non-atomic samples. |
| G08 | Descriptions conflated ambiguity with fatality, wrong lag base, or spilled takes with mandatory sizing failure | Aligned descriptions with actual emitters; no protocol threshold changes. |

## Deferred behavior/API decisions (Tier 3)

1. **ForkAncestry identity:** `driver.rs::ForkAncestry::insert_edge` overwrites a
   slot's parent even though old prose promised first-version-wins. Docs now say
   what it does. Fixing identity semantics requires completion/sibling and
   program-cache ancestry regressions; do not casually replace with `or_insert`.
2. **Legacy write-delta stash:** `slot_write_delta` and `take_slot_write_delta`
   are bypassed by production root-delta publication. Additional retained
   containers are real, but the earlier “doubles RAM” claim was not measured and
   account payloads may be shared. Evaluate ownership/accounting before removal.
3. **Legacy production-looking surfaces:** `promote_scratch`,
   `publish_cluster_finalized`, `legacy_stake_weights` plumbing, unbound scratch
   constructors and raw repair convenience APIs need separate consumer/API
   review. No-current-repository-caller is not proof of safe public API deletion.
4. **`bm-carve --packets`:** CLI calls default `carve_file` with packets disabled
   and can only clear the already-empty list. Wiring `carve_file_opts` needs a
   CLI regression and bounded-output decision. Docs of capture ports were fixed;
   this flag behavior remains unresolved.
5. **Fatal taxonomy:** live rooted mismatch uses `observer_root_write` while
   harness paths expose `bank_hash_mismatch`. Docs now distinguish them; typed
   error/reason changes remain an operator decision.
6. **Runtime choices:** receiver coalescing1ms vs Agave5ms, read-cache eviction
  100ms vs native10ms, synthetic download100 and reserved legacy AccountReader
   remain explicit adaptations/limitations, not automatically repaired parity
   violations. Tip smoothing/clamping HELP can be expanded after checking the
   full publication contract; absence of a numeric constant in HELP alone was
   not established as a correctness defect.

## Coverage and verified-clean evidence

Eleven review scopes completed (two initial rate-limited agents were retried):

| Scope | Files/areas reviewed |
|---|---|
| Execution | feed, scheduler, callback, fees/governor + tests, locks, slot_params |
| Bank lifecycle | driver, frozen_banks, bank_evidence, wall_metrics, migrations, timestamp, compiled reuse/retention tests |
| State tiers | overlay, read_cache, observer, observer_root, status_cache, confirmed |
| Consensus | shadow, commitment, oracle, bankhash with live consumers |
| Aux | alt, stakes, rewards/integration/restart tests, sysvars, features, SVM/cache-admission metrics |
| Shred | all source files and embedded tests |
| Snapshot | all source files including verify/merge/bytes and status-cache integration |
| Infrastructure | store, bridge, carve, gossip and metrics source/tests |
| Metrics | catalogue/emitter/consumer sweep including bin/bm and dashboard |
| Parity | source, both binaries, vendored bodies, provenance manifests and integration fixtures |
| Residual | replay module catalogue/docs and repair-rejection tests; overlapping review deduplicated |

Agents reported full source coverage for assigned modules; ordinary metric
reachability was sometimes checked at module/caller level rather than proving
every path. Overlapping reports disagreed on some conclusions (notably slot
stages and hot-hit impossibility); the corrections above take precedence.

Notable pinned checks: account/bank hash byte order, appendvec136-byte metadata
layout, shred wire offsets and signed repair layout, fixed-FEC admission,
strict stake cutoffs and lockout/switch constants, fee/reward arithmetic,
status-cache ordering/root retention, and vendored Tower/HSF adaptations.
The parity provenance suite checks actual locked Cargo source and selected
function bodies/blob identities. Source consistency and local fixtures do not
establish independent live replay acceptance.

## Validation for this patch

- Targeted release/locked replay scratch-stat test: passed.
- Targeted retained-parent/selection test (payload timing + sampled HSF
  transition coverage): passed.
- Release/locked parity conflict suite:6 passed; gossip-decode suite:2 passed.
- `make gate`: passed on local macOS. Includes formatting, locked workspace
  check, all-target Clippy with warnings denied, release workspace tests and
  release workspace build. Replay:459 passed,2 ignored manual tests; shred:98;
  snapshot:55 plus16 status-cache integration; store:43. Other workspace suites
  and provenance tests passed. Expected injected panic output is tested.
- Existing dependency future-incompatibility notice for `proc-macro-error2`
  appeared; it was not a gate failure or introduced dependency change.
- Dashboard JSON parses;105 unique panel IDs retained, modified layout unchanged,
  removed counter references absent, override matchers/metric references checked.
  Independent diff review prompted G07 and final prefetch/depth HELP corrections.
  A validation-script assumption that every target has `refId` initially failed
  on an existing placeholder; the checker was corrected to validate present IDs
  and the final check passed. No dashboard target was rewritten for that error.
- Grafana live rendering and runtime overhead of the new relaxed atomic hit
  increments remain unmeasured. New families require the updated binary; a
  dashboard-only rollout may show no data for them. No host reuse/soak test was
  requested or performed.
