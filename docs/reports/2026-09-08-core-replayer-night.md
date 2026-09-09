# Core replayer night: local candidate and host evidence

## Identity and scope

- Base bm: clean `40356b1fd6e3b7f10915093b17a9798ff0f3d060`.
- Agave: `3e516432e5d4029c16ee88c59a9bda02e997cb5a`, verified local Cargo checkout;
  tracked source clean, only Cargo's untracked `.cargo-ok` present.
- Runtime timestamps in this report use observed UTC (2026-09-08), rather than
  the session environment's calendar date.
- Operator selected core behavioral parity, verbatim checks for retained source,
  separate RPC visibility gate, parallel host lanes, and gate-green commit/push.
- No dependency pins, checkpoint formats, services or ingress endpoints changed.

## Implemented and reproduced

The production rolling-root test previously retained rooted views 32 through
157 despite a 32-bank inventory. Scratch charges rose from 21,840,445 to
33,029,373 bytes over 64 applications. Descendants strongly owned the old root
chain; replacing only the root record did not redirect them.

The fix shares immutable account deltas while rebuilding descendant metadata
parent-first against the durable root. Exact parent identity/hash and ownership
are authenticated. Raw stake state is reconstructed and recaptured against the
new baseline, preserving owner-history quirks and epoch state. Frozen snapshots
and ObserverForks handles are refreshed incrementally; external readers retain
their original immutable chains. Errors or panics after durable mutation poison
the writer and prohibit checkpoint publication.

The 128-root test passes with 32 banks, depth 31, and reclamation after old
reader release. Its 8-MiB transition-headroom constraint failed before incremental
registry replacement and passes afterward. Partial replacement followed by
capacity failure refuses checkpointing. Exact continuation, siblings, deletes,
stake history, rewards and clean reopen are covered locally.

ForkAncestry now walks a strictly decreasing path bounded by the edge inventory,
not 512 iterations. Tests cover 511/512/513/619 hops and malformed/missing edges.
This closes a concrete false-Unknown mechanism; it does not uniquely attribute
the historical 619-slot-separated deployment incident.

Pinned `blockstore_processor::get_first_error`, `execute_batch` and
`confirm_slot_entries` propagate outer processing and sanitation errors. bm's
former filtering/skipping did not. The candidate now rejects invalid banks
before freeze/publication while retaining processed instruction failure and
FeesOnly fee/rollback/status semantics. Tests cover missing payer, stale hash,
invalid compute budget, AlreadyProcessed, instruction failure, FeesOnly, missing
ALT and invalid ALT index with one/four handlers.

Completed errors have panic/shared-failure > transaction-rejection > retention
precedence. Transaction errors use first-observed completion order, corresponding
to the pinned unified scheduler, not a claim of Rayon's input-order reduction.
Post-rollback shared flush checks cover successful, rejected and refused attempts.
ALT evidence includes bank/block/version/parent identity and exact transaction
bytes in structured warnings. It is diagnostic log evidence, not a new fsynced
artifact, and cannot populate an unrelated sibling's first-fatal capture.

## Validation

- `cargo test -p bm-parity --release --locked`: passed (57 package tests,
  including three source-provenance tests).
- Final replay suite in the full gate: 365 passed.
- bm binary suite: 43 passed.
- `make gate`: passed formatting, locked all-target check/Clippy, complete release
  workspace tests and release build.
- First full gate failed two boundary tests because their successful streams
  included already-processed transactions. Fixtures were corrected, preserving
  dedicated exact-rejection probes against snapshot and reopened checkpoints.
- Existing negative panic-supervision tests emitted expected subprocess panic
  diagnostics; the gate succeeded. Existing proc-macro-error2 future-compatibility
  warning remains; dependency identity was not changed.

Local release synthetic rebase medians: one-voter replacement pass 0.265 ms at
32 banks and 1.175 ms at 128; distinct-key stake reconstruction 0.218/2.457 ms.
The latter touches 496/8,128 cumulative keys. This confirms depth-sensitive cost,
not mainnet speed. No live retention or throughput pass is claimed here.

## Host preflight and A1 disposition

Read-only samples 18:14-18:16 UTC found P1 `ab39725`, A1/D1 `73cc49f`, clean
and idle, with 907.28/673.53/933.35 GiB available respectively. Sahil's original
PID 198241 remained healthy on its pinned instrumented binary, SHA-256
`4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb`, epoch 1031.
Processed/finalized advanced 166 slots between samples with a 32-slot gap.
Free space was about 164.46 GiB; reference mutation was not selected.

Operator approved `A1-DEFAULT-PARTIAL-EXTRACT-RETIREMENT`: only default
`/home/bm/.blockmachine/ledger/extracted/{db,rows}` after exact checks and verified
evidence preservation. Both `tower-73cc49f-a1` and `night-4827c6a-a1` terminal
stores are excluded, as are shreds/logs and other state. A second explicit decision
allowed preserving the nested stake capture as an independent verified copy
before removing its original name with db.

Evidence root:
`/home/bm/fatal-evidence/20260908T213339Z-a1-default-partial-extract-retirement`.

| Artifact | SHA-256 |
|---|---|
| stake-capture.bin.tmp (67,104,432 bytes) | f3b4a3209e2a271220514d58e49e36aa62e53bc2d8efab9e467af57fc2556076 |
| bm-20260907T214139Z.log | e5f5a421bec06abc85c10c6681fa685c7aacda876c5373a805121acf2a714f5d |
| evidence.sha256 | 473aa4c0d51c5c42f40bba6c7355ffba3c26d49654933d3a621f954d0b144819 |

Independent SSH verification checked manifest, original hashes and byte equality.
Stake copy inode 1172760 differs from source 934880 (device 65027). Metadata,
component inventory, executable digest and checkout reflog were preserved. The
failed log identifies the default launch and exit 1; historical checkout 8357d8c
is supported by reflog, not an exact historical executable attestation.

No deletion occurred. Unprivileged process mapping inspection was incomplete;
the separately authorized exact `sudo -n /usr/bin/lsof -nP -Fpf +D .../db +D
.../rows` check failed because `/usr/bin/lsof` is absent. No substitute privileged
operation or package installation was attempted. Last measured free space after
evidence copies: 723,122,962,432 bytes. A1 fresh launch remains capacity-blocked.

## Remaining proof

Source provenance covers retained/adapted bodies, not every execution adapter.
No independent Agave Bank differential or strict reference transition run was
completed. Sahil's journal remains non-strict. Historical STRAND payer/rent and
oracle starvation attribution, active mainnet retention/throughput, long-program
restart, guarded commission support and 48-hour acceptance remain open. Root
publication still needs allocation headroom and fails closed on exhaustion.

## P1/D1 gate and failed fresh canary

Candidate `6476b3fafa1dbd1462b60c925dd5280180b66362` passed both Linux full gates,
705 top-level tests plus two nested subprocess passes. P1 gate 21:54:28-21:56:00Z;
D1 gate 21:54:07-21:55:25Z. Both release executables SHA-256:
`c233c704188eaa09b01226087566b045e6c87c638dc7117d8bb59d8c03f39c4f`.
D1 remained idle, gate log `/home/bm/.blockmachine/core-6476b3f-d1/gate.log`, hash
`d16bcf557387cee6adb0b758908ca697e2f21daf787c1d9da1568639b4d7f662`.

P1 fresh run 21:57:08Z, tmux `bm-core-6476b3f-p1`, root
`/home/bm/.blockmachine/core-6476b3f-p1`, default Makefile resource/ingress flags,
disk-backed tmp and bank-capture provenance for the exact revision. Store ready
22:08:27Z; initialization panicked after 22:09:40Z on the CCC guard. bm exit 101,
pane exit 2; final no-process check passed. No stop/signal or reopen occurred.

Normal discovery selected `84.32.186.102:8899`, identity
`7DG3VtHZLMmPu61CF9UHR5g8CoGA9Zi8C7xLFmJ4rNXM`. Full snapshot 445356016,
protocol hash `C85qsKCihwtSvKBX6rzxGxqzccHrxf1wWXf5FMUny2Pc`; incremental
refreshed to 445447490. Its refreshed hash was not logged; do not attach the
initial 445445890 hash to it. Compressed archives were streamed, not retained.
Final account count 1,165,331,605; epoch 1031; restored stake cache had 6,854 vote
accounts and 1,413,044 stake accounts, zero capture-location fallbacks.

Run log `logs/bm-20260908T215708Z.log`, SHA-256
`70501d595a4533c82450e8f86a21691a4333fe60a36a6169179f22ae3c20c01d`.
Three valid bootstrap metrics files remain in logs; the post-exit scrape is empty
and is not valid telemetry. No banks.ndjson was created. No computed/matched/root
or memory-retention proof was reached. Ledger allocation 567,645,626,368 bytes;
available disk afterward about 404,230,901,760 bytes. All state is preserved.
No state.bin, resume marker or dirty marker exists; failed initialization is not
a clean checkpoint merely because the dirty marker is absent.

Opaque sidecar hashes under `ledger/extracted/db`:

| File | SHA-256 |
|---|---|
| manifest.bin | 0113e34b92c480e14014ef7d26c2b6f11bcb4bdf2f705851c5608ba0a19ecc39 |
| bootstrap-status-cache-v1.bin | e3c45c6a97390d5ccea086fa59da5939ed9f80e1017a201307c646c3d7154fe1 |
| stake-capture.bin | efbe1c080d1e6c5783285c5ca40fb19801679f15f3670812e217aaf90fec7469 |
| stake-capture.capable | 0ac5d91ffb8b8a8067b68790cf6299b7af201e813e7ced871b64fd53d2bd64c9 |

## Collector fix-forward

The sole reward guard entry was custom_commission_collector. Its active state
is implied by this guard path, but neither its pubkey nor activation slot was
logged. The port implements the pinned `partitioned_epoch_rewards/calculation.rs`
accumulator (79-113), destination selection (569-685), payout/burn/capitalization
(284-350, 986-1101), and fee_distribution.rs collector checks (242-269).

Collector comes from the distribution vote state, independently of delayed rate
selection. Aggregate zero/nonzero records by destination with self-vote provenance;
external contributions to another self-collecting vote account burn in either
merge order. Reload current balances after VAT. Invalid/overflow amounts consume
EpochRewards but are never minted. Incinerator credits are real writes minted
before existing freeze-time burn. Successful writes retain hashing/stake-cache
effects. RAM-only commission metadata becomes optional; no format/pin change.
The unsupported Alpenglow guards remain. Active reward restore never repays
commissions and preserves unpaid stake distribution.

Independent source review found no blocking defect. Narrow driver/reward/fee/
feature tests passed (73), followed by full local make gate (367 replay tests).
The clean-reopen reward fixture was additionally strengthened: 25% historical
versus 75% current rate, distinct old/new collector, active reward sysvar and
nonzero unpaid stake portion at root 32, actual driver/store destruction and
reopen, then exact slot-33 hash/account/capitalization continuation without
commission repayment. This is local fixture evidence, not live or independent
Agave Bank execution.

Operator selected D1 as the next fresh-canary host because it has about 931 GiB
free, while P1's failed extraction and A1's protected state are preserved. This
explicitly substitutes the diagnostic host; it does not waive runtime gates or
claim that P1 passed. D1 clean-only checkpoint/reopen is selected only after a
healthy leg and supported verified clean stop.

## D1 fresh collector canary and clean stop

Revision `5d9d4c72b1363530e4584d81e899cf661e9a502e`, gate 22:46:36-22:47:51Z,
707 top-level tests plus two nested subprocess passes. Fresh launch 22:48:57Z,
PID 184444, tmux `bm-core-5d9d4c7-d1`, isolated root
`/home/bm/.blockmachine/core-5d9d4c7-d1`. Default flags/caps, F1/gossip, no peer
pin; snapshot `445455898` self-check passed 23:06:28Z. CCC startup blocker did not
recur. Supported stop 23:37:23Z, checkpoint 23:37:50Z, bm/stop exit 0. No escalation.

| Measurement | 23:07:50Z | Pre-stop (~23:37:23Z) |
|---|---:|---:|
| Computed / matched / pending | 62 / 62 / 0 | 2166 / 2164 / 2 |
| Rooted workspace frontier | 445455959 | 445458071 |
| Estimated tip | 445459270 | 445464849 |
| Gap | 3311 | 6778 |
| Retained bytes | 3859354491 | 5896212046 |
| Banks / live views | 32 / 66 | 32 / 66 |
| Anchor preimage bytes | 178394417 | 931093925 |
| Gossip bytes | 11545600 | 181830144 |

Final accounting: 2,212 computed = 2,210 matched + 2 pending, zero mismatch or
computed age-out. 2,207 root applications, mostly `path_len 1`, last root `445458117`
tower-authorized with supermajority `445458116`. No execution death, panic, prefetch
or flush failure. Estimated-cost warnings were non-fatal estimates, not actual
overcost deaths. bm capture has 4492 contiguous transitions, begin/end present;
this is not an independent-reference parity pass. No reopen occurred in this leg.

Ledger ~537 GiB; final available disk 421,122,945,024 bytes. Verified `state.bin`/resume
marker nonempty, dirty/tmp markers absent, no remaining runtime and clean checkout.
Checkpoint SHA-256 `b0034e7d0aa9c55a16e0ef2b0edbe9e7d1fff714155580962888ac078482362a`.
Executable SHA-256 `1e3358f3b4014d3a40d4f62b43fe603b2aba4665de6e18e30706c7efccf3bc65`.
Gate log SHA-256 `da45d9101b90c905f99e16fce5c1829c6e5ecf2edb9008095884f3311ecbb862`.
Artifacts: gate.log, stop.log, logs/bm-20260908T224856Z.log, logs/metrics-*.prom,
logs/metrics-prestop.prom, capture/fresh.ndjson, ledger/extracted/db/state.bin.

## Performance attribution and follow-up

Closed-log analysis: 1,876.708 s wall, 2,242 frozen banks (not identical to oracle
computed accounting), 1,564.406 s handler time (83.36% wall), 1,405.919 s execute
wall (74.91%), 1,220.457 s conflict-DAG critical path (86.81% execute), summed SVM
3,191.673 s and account lookup 640.446 s. Realized parallelism 2.270x versus measured
DAG ceiling 2.615x with 10 handlers. Root-start to next-handler-start totals 304.731 s
(16.24% upper bound including selection/retirement/flush). Eliminating that entire
interval would only reach ~1.43 banks/s, below tip 3.15 slots/s. Do not attribute the
throughput failure primarily to rebase or hardware without further measurement.

No archived process fault/reclaim counters exist; application prefetch faults = 0
does not establish absence of Linux faults. RSS samples 20.2-22.8 GiB do not prove
or exclude reclaim. 342669 TRACE-labelled WARN lines were emitted despite INFO
configuration; their cost is not isolated. Existing evidence logging is unchanged.

New diagnostic exports `bm_replay_svm_timing_ns_total{stage,mode}` and returned
batch count. Existing pinned timings distinguish ELF/verify/JIT/cache/load/execute,
VM/message/serialization and account lookup scopes. These overlap and are summed
handler elapsed times, not additive CPU categories or pure cooperative-wait time.
An exact `4.2.1` direct dependency uses the existing Agave patch; only the bm-replay
lockfile dependency edge changes. Private cache reuse remains unimplemented pending
measurement and exact sibling/program-ancestry semantics.

All D1 root-start records had supermajority <= prior applied root. Source review
identified the `> from` publication check excluding the previous root. Fixed exact
previous-root publication before retirement, including evidence catching up with
no further root change, and first publication of the fresh writer anchor where
applicable. Regression reproduced finalized 30 versus expected 31, now tracks 128
one-slot applications with 80 distinct writes and releases stale preimages.
No bridge identity semantics were loosened. Already-retired history under greater
cluster lag remains a known gap; do not fabricate older account state.

The operator then explicitly selected the above clean checkpoint for one diagnostic
reopen on the next gate-green pin/timing candidate, new logs/capture, no fresh
snapshot, >=128 new matches and timing samples followed by supported clean stop.
This is a diagnostic exception to the failed near-tip prerequisite, not acceptance
or permission to reopen any future failure.

Finalized/timing candidate full local `make gate` passed (369 replay tests).
The first tool invocation hit its 120-second wrapper deadline during doc tests,
after unit/integration suites passed; the unchanged full gate was rerun with a
300-second wrapper deadline and completed successfully. No tests were skipped.

## 2026-09-09 selected reopen and cache attribution

Exact `debd53394644e85ff27b1be250440b39c8ce2ccb` gated 00:23:27-00:24:55Z
(709 top-level tests), launched 00:25:58Z PID `217339`. Selected store reopened in
54,241 ms without extraction; replay/capture ready 00:27:59Z. Supported stop 00:40:22Z,
checkpoint 00:40:48Z, runtime/stop exit 0 at 00:40:56Z. New evidence root
`/home/bm/.blockmachine/core-debd533-d1`; ledger remained `core-5d9d4c7-d1/ledger`.
Full `BM_FLAGS` override omitted fresh snapshot, retained all other default settings.

Final checkpoint `445459033`: 3,128 computed = 3,125 matched + 3 pending, zero mismatch
and age-out. Added 915 matches, 947 frozen banks, 916 root applications; no deaths,
panic, capture/prefetch/flush failures. Capture 1,955 contiguous transitions with
begin/end. Final lag 17,808 slots: diagnostic, not at-tip acceptance. Passing 619
slots is not a captured program-deployment ancestry repro.

Three steady intervals 00:29:21-00:39:59Z: 1,045,847 returned SVM calls, 1,147.956 s
summed call time. Overlapping fractions of that denominator: execute 80.45%,
`program_cache` 54.58%, JIT 26.94%, ELF 17.92%, verification 5.03%, `process_message` 24.64%,
VM 18.93%, `account_lookup` 17.49%, load 17.16%. Cache fraction 51.81/54.81/57.35% across
intervals, consistently dominant. No pure cooperative-wait attribution is implied.
Major faults 333.5/316.2/289.2 per second, CPU 3.18/3.26/3.21 cores, memory PSI
some 0.376/0.330/0.308%, direct scan/steal counters unchanged; background reclaim
continued. RSS 20.46-22.79 GiB. Startup interval was materially different and excluded.

Finalized RPC `445458171` -> `445458967` tracked supermajority and stayed 32 behind
processed. Samples sequential, not atomic. Preimages 15.25 -> 19.85 MB, 17.29 MB before
stop; retained 3.53 -> 4.03 GB, 4.02 GB before stop. Banks/views/depth 32/65/31. Gossip
grew 2.24 -> 51.96 MB with lag. This supports bounded pin release for the sampled leg,
not indefinite memory acceptance.

Clean checkpoint SHA-256:
`33edb6edf4a250371a91346ee16349abc5c7d310206de78c071249a3ebf8b069`.
Executable SHA-256:
`12a09fe918dcfd85c7b76e2d3a3acacfeb6cf3ccff797620c5c80dd254f0dfe7`.
Gate log SHA-256:
`4ca36483255d2886bcefd1b961adab5cbaf611671347b23d19e407bda42da0e0`.
Evidence: gate.log, stop.log, logs/bm-20260909T002558Z.log, logs/metrics-*.prom,
logs/proc-*.txt, logs/rpc-*.json, capture/reopen.ndjson. Initial RPC batch parse
error was followed by successful individual requests. Schema 10/slot/resume marker
verified; no dirty/tmp markers, live process or worktree edits. Free 422,505,799,680 B.

## Bounded parent compiled-cache candidate

Only driver.rs changes runtime behavior. Frozen cache snapshots bind exact
StatusBankId plus bank hash. A child retains private cache maps, graph, waiters
and epoch preparation; compiled entries are shared only from that exact parent.
Selection uses latest cached version per key, not an older loaded version behind
a closed/unloaded/failed/incompatible barrier. Original deployment/effective slots
and environment Arcs are preserved; pinned assign/extract/account-loader checks
remain authoritative. Unexpected import conflicts fail loud.

Compiled allocation charges use pinned SBPF Executable::mem_size plus metadata;
descendants share charge lifetime with code. Snapshot/private-map metadata is
separately charged. Optional allocation preserves 1/16 budget headroom and falls
back to cold loading; no global accumulating cache. Retention bounded at pinned
MAX_LOADED_ENTRY_COUNT. Existing active compilation transient scope remains, so
this is not a hard bound on all SVM peak allocations. Cache is RAM-only.

Local production regression proves warm child zero misses and shared code/charge,
cold-control hash equality, different valid ELFs in same-slot siblings and their
descendants, delayed visibility, close, environment mismatch, foreign cache refusal,
pressure fallback, panic restoration and last-owner charge release. Independent
source review found no blocker; full `make gate` passed 370 replay tests. Remaining
proof gaps include explicit compiled root/rebase warm reuse, full latest-entry
barrier/epoch-consolidation matrices and sustained upgrade churn. No live speedup
claim is made before the benchmark.

Operator selected one 15-30-minute benchmark reopen of the new clean checkpoint
`445459033` above on the gate-green cache candidate, same ledger/new logs/capture,
default caps and no fresh snapshot, followed by supported clean stop. Failure ends
the leg without reuse. No further host cleanup or reference mutation was selected.

## Cache benchmark terminal result

D1 exact `4869d4cba1d23e183c20e1edf956fb610d66ad8d` gated 02:16:22-02:17:37Z
(710 top-level tests), launched 02:19:05Z PID `235946`. Reopen 51,325 ms, ready 02:21:00Z,
last freeze `445459064` at 02:21:48Z, `retained_wedge` fatal 02:24:48Z, bm exit 1/pane 2
by 02:24:54Z. No signal/retry or live checkout mutation.

At bank 30 retained 8,056,100,762 exceeded highwater 8,053,063,680. One root-progress
admission froze bank 31, retained 8,144,420,025; subsequent work waited for root
advance, but no first tower eviction had occurred. 180 s guard failed closed.
This was not hard-cap exhaustion/OOM/ENOSPC/hash mismatch. BankState including
compiled code 4,933,334,827 B, selection 1,806,106,624 B, other 717,885,738 B, scratch 599,546,596 B,
status 74,988,544 B, gossip 1,475,072 B, anchor preimages 0. Cold fallback refused new
reservations but could not reclaim earlier optional owners.

All 31 exact slot/version/hash identities match banks from the preceding `debd533`
leg. Same-bank handler means: first 10 old 527.8/new 424.8 ms; banks 11-30
old 514.7/new 274.8 ms (1.87x); pressured 31 old 503/new 676 ms; all 31 old 518.5/new 336.1 ms.
This is handler timing, not root throughput. Across 36,266 calls cache 17.71%,
JIT 9.43%, ELF 5.12%, verify 1.09% of 23.462 s summed SVM time; no steady interval.
Zero new roots/oracle matches. Restored 3,128 = 3,125 matched + 3 pending remained unchanged.
Capture 61 contiguous transitions has begin but no end, correctly incomplete.

Ledger `core-5d9d4c7-d1/ledger` is TERMINAL: delta/dirty present. Existing `state.bin`
hash `33edb6e` is historical and cannot authorize reuse. Quarantine:
`ledger/extracted/fatal-evidence-slot-445459033.txt`, 67,715,313 B. New evidence root
`/home/bm/.blockmachine/core-4869d4c-d1`, runtime
`logs/bm-20260909T021904Z.log`, gate.log, logs/metrics/proc/rpc samples,
`capture/reopen.ndjson`. Free 420,629,954,560 B, no data removed.

| Artifact | SHA-256 |
|---|---|
| Executable | 68dfbe059688bcbec25cfa713b675793760a8c16d6d21a1a5a2d4ed7648a1885 |
| Gate log | 7e53020b512c32b261ca2109e796ee40de639efc6a639706e4ae5f19f6938dd9 |
| Runtime log | a49da550391ade4d9a59c98c02d398427923c56358eb20d32f7cc1330c575e87 |
| Quarantine | 43e171563dc468b06c5808f2d33231bf12c411c300e6304ebe97a3fdd1a850a4 |

## Optional lifetime quota fix and A1 decision

All optional retained-cache owners now share a lifetime quota: payload 7/64 and
metadata 1/64 of global limit, totaling at most 1/8. Default 896 + 128 MiB leaves 6.5 GiB
non-cache room before unchanged 7.5 GiB high water. Atomic owner/global reservation
enforces both ceilings, refunds on global failure, shares charge clones and
releases only at final owner. Metrics expose both owners, quotas and refusals.
Unused inherited entries stop propagating unless freshly deployed; entry access
stats may conservatively retain a shared hot entry but cannot cross provenance.
No global cap increase, wedge relaxation or content-based speculative dedup.

Production 40-bank regression with 160 MiB global budget invokes a hot and a distinct
real ELF each bank. Payload quota binds, hot compiled Arc persists across roots,
metadata remains available, highwater is not crossed and durable Tower root reaches 10.
Independent review found no blocker; full local `make gate` passed 372 replay tests.
This bounds optional ownership, not transient compilation RSS or arbitrary
mandatory-state growth. Live quota validation remains open.

Operator approved A1 fresh diagnostic without deletion, superseding 700 GiB planning
allowance based on measured 530-537 GiB prior extractions against ~673 GiB free. New
isolated candidate root, actual preflight capacity verification, 64 GiB evidence/
shutdown reserve and bounded disk slope checks required. Stop via unchanged
checkout during replay on reserve breach; no bootstrap force/retry. All existing
stores and copies remain; no waiver of the blocked deletion reference check.

## A1 quota diagnostic and final handoff

Exact `7525bef6bd946b357a86ec9fd488e44bcfd47799` gated 03:35:21-03:36:38Z,
including 372 replay tests. Fresh launch 03:38:08Z PID `117536`, tmux
`bm-core-7525bef-a1`, root `/home/bm/.blockmachine/core-7525bef-a1` with independent
ledger/snapshots/logs/tmp/capture. Default Makefile settings and capture provenance;
no endpoint override, retry or existing-state mutation. Store ready 03:52:41Z,
self-check/capture 03:53:16Z. Supported stop request **04:24:23Z**,
checkpoint 04:24:43Z, verification 04:24:52Z; both runtime and stop
exited 0. No signal escalation occurred.

Discovery selected `Cm3pNKwc8d5LUhgUMdkyyFTcYnLgwS9zR6kyx5u7gUxY` at
`64.130.47.151:8899`. Full `445456098` protocol hash
`DU9eU7FNyGs61YrxzMYZ3tEsh38foAwsuEjFbFy67Z7B`, refreshed incremental `445512777`
(refreshed hash not established), restored bank
`CKz2kh2tTdvhz7AWjNoJMQBwp6vWMBtQmbX8PbQ7WpYt`. Compressed archives streamed.

Measured 03:54:56-04:23:58Z (1,742 s): matches 174 -> 3,742, 2.048/s; tip 3.144 slots/s;
lag 682 -> 2,590, growing 1.095 slots/s. Final drain 3,833 computed = 3,829 matched + 4 pending,
zero mismatch/computed-unreconciled. Final lag 2,641. RPC processed `445516555`,
confirmed `445516554`, finalized `445516523` (sequential calls). Clean checkpoint `445516609`.
No terminal/death/capture/prefetch/flush failure observed. Capture 7,769 contiguous
transitions, end sequence 7,770. Complete-ended bm capture is not independent parity.

Total sampled retention 4.59-6.05 GB, compiled payload 885.16-938.91 MB under 896 MiB
quota, metadata 124,200-155,480 B under 128 MiB. 263,294 payload refusals while thousands
of roots advanced. Banks/registry 32/32 in 27 samples; views 65-97, final 65;
preimages 13.03-28.88 MB; gossip 0-89,572 entries, final 0. Commitment ownership grew
~202 MB -> 1.095 GB and status also grew. Not all-owner plateau or indefinite-memory
proof. Warmup cache wedge did not recur.

4,222,247 returned calls averaged 832 us in the measured interval. Fractions of summed
call time: `program_cache` 54.78%, JIT 27.82%, ELF 16.75%, verify 5.48%, load 11.53%,
`account_lookup` 11.49%, execute 86.62%. Nested scopes, not additive CPU categories.
Quota-controlled reuse remains insufficient to remove the measured bottleneck.
The prior short same-bank speedup is not a matched sustained baseline for A1.

Process faults 268.3/s, final RSS 46.97 GiB (9.49 GiB anonymous), peak 48.92 GiB,
`MemAvailable` 52,529,262,592 B. No swap/OOM; final memory PSI averages 0, but small
cumulative direct reclaim occurred. Disk reserve never breached in samples:
minimum 126,200,500,224 B (117.53 GiB), final 150,289,158,144 B (~139.97 GiB), ledger
569,792,012,288 B (530.66 GiB). All old stores and original partial extraction remain.

| Artifact under `core-7525bef-a1` | SHA-256 |
|---|---|
| `ledger/extracted/db/state.bin` | `d6f1263f38301dbabd606238096e5c4b1fa225df685f3878f2624c84997a258f` |
| `logs/bm-20260909T033808Z.log` | `9686951c3afb9281f65ac0878db666f0c21554ce4d444a9b25499574233acb91` |
| `capture/banks.ndjson` | `f68e2782619b0e28c2bc7acf493820854b9762b44b4af74763aaf36b3b0d1a60` |
| `gate.log` | `11d929b78bd605956295b39c0e5481574ecf22bad689727a347bb6552e315035` |
| `stop.log` | `f25cbf498afa8d9944b2540215f446bef0143f25e0b495e177759fee7accbd53` |

Executable SHA-256 `eaf9b4759f1067698ed16fdd1fbbb5889ace4c02ad26c74380b8ec9a0ec1dcd8`
matched live `/proc`. Capture contains timestamped metrics/proc/disk/RPC and
`samples.sha256`, `sampled-ranges.txt`, `final-artifacts.sha256`, `capture-structure.json`.
Checkpoint/resume marker verified; dirty/tmp absent. No reopen selected.

Final read-only host check 04:30-04:31Z confirmed P1 clean checkout `6476b3f`/no bm,
failed init preserved, 377 GiB free; D1 clean checkout `4869d4c`/no bm, terminal ledger
dirty marker 02:24:48Z, 392 GiB free; A1 clean checkout `7525bef`/no bm, clean checkpoint
above, 140 GiB free. Sahil PID `198241` and original executable hash unchanged,
native health ok, processed/confirmed `445520367`, finalized `445520335`, 159 GiB free.
No credential, service, firewall, host package, historical-store or reference
changes occurred. Approved A1 evidence copies were the only old-state addition;
no data was deleted anywhere in this session.

## Remaining work, not acceptance

Next performance work must reduce repeat compilation of useful programs within
the bounded envelope; measure cache admission/working-set behavior rather than
raising the global cap. Preserve exact-parent/environment/version isolation and
failure semantics. Use the clean A1 checkpoint only after a new named selection.

Full core parity is still open: independent same-input Agave execution outcomes,
STRAND payer/rent and oracle coverage attribution, larger-lag finalized history
floor, incident-specific program deployment/restart, bootstrap cancellation and
mandatory-worker supervision. Existing source provenance covers selected copied
bodies, not every adapter. CCC local tests include a nonzero-reward clean reopen,
but a matched independent live boundary remains unproved. 48-hour acceptance and
fast near-tip sustained operation were not achieved. No promotion is selected.
