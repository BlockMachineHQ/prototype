# Replay iteration 4: ranked cache replacement with lifetime-safe release

## Decision and implementation

Operator authorized a bounded retention-policy fix after iteration-3 live
payload-refusal evidence. Base `ae5c909`, clean `v0.1-replay-perf` worktree.
Agave remains pinned to `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`.
Source review covers native `ProgramCacheEntry::retention_score` (access slot +
log recovery-cost × frequency), loaded-version export/cooperative insertion,
resolved-byte receipt validation and bm FrozenProgramCache/ActiveReuse/charge
owners. No dependency or store format changes.

Previously scores ordered allocation attempts but never excluded already-owned
lower-ranked entries. A higher-ranked allocation could fail against ancestor
ownership, then the lower-ranked owner would propagate again forever.

The smallest correction selects a desired per-bank set using the existing
payload quota, native score ordering and pubkey tie-break. Every eligible
candidate fitting remaining desired bytes consumes its place **even when its
lifetime reservation fails**. Lower-ranked entries exceeding that desired set
are not propagated. Oversized entries that cannot fit are skipped. Actual
reservations still enforce the unchanged global/owner quotas and publication
runway. Metadata capacity stays conservatively charged as before.

Deselection refunds nothing. Frozen ancestor/sibling banks retain their immutable
wrappers; rediscovered active leases retain them until private-processor teardown.
Only the real last-owner drop refunds the existing charge. Thus old readers may
delay admission indefinitely; the policy never revokes their pins or guesses
they are reclaimable. No additional registry or payload holder was introduced.
Current environment/deployment/ancestry/latest-version/idle fences are unchanged.
`ranked_out` counts desired-set exclusions and bytes, not frees or JIT savings.

## Real-SVM benchmark and regression evidence

New `ranked_cache_replacement_reclaims_only_after_last_bank_pin`: two sequential
policy arms from the same bank, identical signed inputs, 96 banks and a 32-bank
owner ring. Two genuine 9-MiB padded no-op ELF program accounts bind the 17.5-MiB
payload quota at a scaled 160-MiB global cap. The first program is called every
seven banks (within idle grace); the newly hot one is called in 64 distinct
transactions per later bank. Only noisy compilation-time EMA is fixed to 1 in
both test arms; access slots and native use/compilation counts are real. This
normalization makes ranking deterministic, not a mainnet cost model.

The test counts actual newly loaded native entries, excludes inherited and
verified-rediscovered pointers, and reads native compilation counts without
modifying them. Old policy: 96 loads, hot program never admitted. New policy:
43 loads, hot program admitted at index 33 after ancestor owner retirement.
Explicit assertions establish no refund during the first 32-bank lifetime,
original weak-owner expiration, quota bounds and zero residual payload charge
after each arm. All 96 bank hashes, payer/sink accounts and restored checkpoint
sections agree. ARM64 JIT counts are zero in both arms; x86 validation pending.

Initial fixture failures were diagnosed: 12-MiB account rejected by the native
rent data-length guard (corrected to legal 9 MiB); default fixture crossed its
short epoch at index 29/slot 32 (changed fixture to 1024-slot epoch). Neither
failure required a runtime rule change. Logs preserved in approved local temp
directory as `perf4-ranked*.log`.

Narrow compiled-cache and retention regressions passed, then full local `make
gate` passed (448 replay tests, one ignored manual benchmark), including native
input/owner/weak-receipt, sibling/deployment/environment, poisoned teardown,
quota accounting and production first-root runway tests. Full output:
`perf4-compiled-regressions.log`, `perf4-retention-regressions.log`,
`perf4-gate-local.log`. First-root proof is the existing real-ELF production
coordinator fixture; the new replacement benchmark alone does not apply roots.

## Limitations and rollout

Scores of cold reloads reset their native use history; this policy does not
invent persistent statistics. Desired sets can churn and temporarily be
underfilled while ancestors retire, increasing cold work in some workloads.
The benchmark proves one workload's actual replacement/load reduction, not
universal improvement or mainnet speedup. Same caps, root progress, mismatch
and unreconciled counters must be measured on P1 then A1 after clean-only stops.
The rollout below completes bounded live validation, not 3.333 advancement/s
acceptance.

## Exact candidate gates and clean rollout

Runtime commit `51cf342f4d858f00992f8b06fa784ef6207aa546`, pushed. Both hosts were
independently inspected at 18:28:47 UTC on clean `0d49e39` checkouts, exact
`/home/bm/prototype/target/release/bm` executables, expected command lines/tmux.
P1 unreconciled=52; A1 then=0 but reached 3 **before replacement**, as its shutdown
log records. Mismatch/prefetch/flush counters were zero.

Supported `make stop` from the unchanged checkout with explicit ledger/logs/
snapshot paths exited 0 on each host. After exit, independently checked no bm
process, no dirty/temp markers, nonempty resume marker and state, clean worktree
and exact old SHA. Checkpoint hashes were rechecked before launching:

| Host | Checkpoint | Clean publication UTC | state.bin SHA-256 |
|---|---:|---|---|
| P1 | 445902842 | 18:29:27.295 | `4491dfc4fffff69415dc96dfcdfad3091dbbe8b9e467500ef5b382c0c5a03f73` |
| A1 | 445944987 | 18:39:31.733 | `d6d92f235c4cf9e66e3af2b3794d3f41897a5967a767142c8642f9e38b08cf2c` |

Then `source ~/.cargo/env`, `git pull --ff-only`, exact candidate SHA check and
full `make gate`, with `set -o pipefail` and complete `tee` output in each owned
log directory at `perf4-51cf342-gate.txt`. Both passed: 448 replay tests, one
ignored manual benchmark, format/all-target check/strict Clippy/workspace tests/
doc tests/release build. No unknown gate failure was dismissed or bypassed.

Before launch P1 also ran the new test with `--nocapture` on x86_64:
`perf4-51cf342-benchmark.txt`. Old/new **actual load counts 96/43 and native JIT
compilation counts 96/43**; hot admission at index 33 and all outcome/lifetime
assertions passed. Single-pass elapsed 1.465/1.142 seconds is recorded only as
fixture timing, not a statistically established or mainnet speedup.

Launches use `make run` from `/home/bm/prototype` under new tmux sessions, with
`source ~/.cargo/env` and no extra flags/cap changes. Exact overrides:

```sh
# P1: tmux bm-p1-51cf342
make run LEDGER_DIR=/home/bm/.blockmachine/ledger LOGS_DIR=/home/bm/.blockmachine/logs SNAPSHOT_DIR=/home/bm/.blockmachine/snapshots
# A1: tmux bm-a1-51cf342
make run LEDGER_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/ledger LOGS_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/logs SNAPSHOT_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/snapshots
```

P1 PID 784825, log `bm-20260910T183258Z.log`; A1 PID 815835, log
`bm-20260910T184156Z.log` under those log directories. Logs confirm resume at
the selected slots, without re-extraction. P1 reached phase 9 by 18:35:11; A1
by 18:43:46. P1's initial live window passed before A1 was stopped/pulled/gated.
The old default A1 terminal ledger remains closed and untouched. No fresh
fallback, store rotation, signal escalation or host administration occurred.

## Fresh live samples

Read the default loopback `/metrics` endpoint on each host, preserving UTC and
monotonic timestamps, raw selected metrics and deltas in owned log files.
Counters/gauges have different existing publication cadences; readings are not
an atomic per-bank join. Slot advancement, frozen bank count, matches and new
load notifications are reported separately. No before/after causal comparison
with iteration 3 is supported by these different input windows.

P1 initial `perf4-51cf342-sample1.txt`, 18:35:35.083205–18:38:35.256513 UTC,
180.173 s: processed slot +241 (1.338/s), feed frontier +242, matched +241,
unreconciled unchanged at 52. 22,618 successful cold-load notifications, 22,607
ranked-out candidates, 15 payload-reservation refusals, **zero new admissions**.
Thus a smaller refusal counter alone demonstrably does not mean fewer loads.

Paired ten-minute sample, after A1 had already frozen at least 128 banks;
three fresh observations per host, five minutes apart. Complete output on both
hosts: `perf4-51cf342-paired.txt` in the selected log directory.

| Measurement | P1 | A1 |
|---|---:|---:|
| Start UTC | 18:45:45.385096 | 18:45:45.419156 |
| End UTC | 18:55:45.575260 | 18:55:45.573209 |
| Monotonic seconds | 600.188751 | 600.154053 |
| Processed slots | 445903693→445904494 | 445945207→445946509 |
| Processed advancement/s | **1.335** | **2.169** |
| Effective ms/advanced slot | 749.3 | 460.9 |
| Feed-reported frontier delta | +796 | +1305 |
| Frozen banks | +801 | +1302 |
| Computed / matched delta | +796 / +795 | +1305 / +1304 |
| Unreconciled | 52→52 | 3→7 |
| Pending | 15→16 | 21→18 |
| Lag | 51798→52894 | 10292→10893 |
| Candidates | 94711 | 137456 |
| Ranked out | 69682 | 69631 |
| Payload reservation refused | 283 | 2963 |
| New payload admissions | **0** | **182** |
| Newly admitted bytes | 0 | 181469924 |
| Inherited / rediscovered at freeze | 24724 / 13 | 63852 / 754 |
| Idle excluded | 9 | 74 |
| Successful cold-load notifications | 69931 | 71660 |
| Discovery hits | 13 | 997 |
| Payload owner start→end | 939489577→939489577 | 939429751→939420401 |
| Retained total start→end | 5118082874→5175489844 | 4855293700→4917383615 |
| Nested cache worker seconds | 461.183 | 493.598 |
| Nested JIT worker seconds | 233.906 | 237.036 |

Payload quota stayed 939524096 bytes and metadata quota 134217728. No metadata,
environment, future-deployment, ancestry, missing-receipt or new latest-version
exclusion counts appeared in this paired window. Mismatch, cluster disagreement,
prefetch-fault and flush-error counters were zero at all three observations.
Midpoint A1 unreconciled=4; no correctness closure is inferred from zero mismatch.
Root/frontier progress continued. These sparse resource snapshots do not prove
indefinite memory stability or a 48-hour pass.

## Result and remaining blocker

The fixed-input native-execution benchmark establishes the policy defect and a
real delayed-ownership fix, including fewer actual loads and JIT compilations.
A1's live admissions plus approximately flat payload ownership demonstrate
ongoing admission with lifetime turnover under the cap. They do not prove that
those admissions displaced precisely the least useful programs or caused its
observed throughput. P1 had no new admissions throughout the paired window.

**The throughput target is still unmet on both hosts.** Ranked-out code still
cold-loads frequently. Native scores omit size and cold reconstruction loses
native use history, while inherited entries retain it; these are source-level
constraints relevant to the next bounded-policy investigation, not proven
attribution of all residual live time. Do not raise caps, normalize native scores
silently, revive old pins, or count ranked-out bytes as released. Next work needs
a workload reproducing the persistent lower-score/reload population and should
compare native statistics continuity and byte-cap selection effectiveness before
another policy change. Existing protocol, first-root and weak-owner fences remain
mandatory. P1/A1 oracle age-out coverage is still independently open.

## Handoff

At **18:56:43 UTC**, both hosts were live on clean `51cf342` checkouts, same
named tmux/PIDs/paths. `/proc/<pid>/exe` and target binary SHA-256 agreed on both:
`6f375f684a8066df2336679059c6d69c4a149652c3abc02fb083d8aba7f69ae8`.
P1: 375 GiB disk available, MemAvailable 17500372 KiB; A1: 749 GiB and
50361672 KiB. Latest log windows still advance with mismatch zero,
unreconciled P1=52/A1=7. The processes remain running as the P1 diagnostic and
A1 soak; live stores are in-use, not newly clean checkpoints. Any subsequent
replacement requires another exact-path supported stop and clean verification.
No autonomous continuation is scheduled after handoff.
