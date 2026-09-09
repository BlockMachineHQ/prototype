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
pin; snapshot445455898 self-check passed 23:06:28Z. CCC startup blocker did not
recur. Supported stop 23:37:23Z, checkpoint 23:37:50Z, bm/stop exit0. No escalation.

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

Final accounting: 2212 computed = 2210 matched + 2 pending, zero mismatch or
computed age-out. 2207 root applications, mostly path_len1, last root445458117
tower-authorized with supermajority445458116. No execution death, panic, prefetch
or flush failure. Estimated-cost warnings were non-fatal estimates, not actual
overcost deaths. bm capture has 4492 contiguous transitions, begin/end present;
this is not an independent-reference parity pass. No reopen occurred in this leg.

Ledger ~537GiB; final available disk421122945024 bytes. Verified state.bin/resume
marker nonempty, dirty/tmp markers absent, no remaining runtime and clean checkout.
Checkpoint SHA-256 `b0034e7d0aa9c55a16e0ef2b0edbe9e7d1fff714155580962888ac078482362a`.
Executable SHA-256 `1e3358f3b4014d3a40d4f62b43fe603b2aba4665de6e18e30706c7efccf3bc65`.
Gate log SHA-256 `da45d9101b90c905f99e16fce5c1829c6e5ecf2edb9008095884f3311ecbb862`.
Artifacts: gate.log, stop.log, logs/bm-20260908T224856Z.log, logs/metrics-*.prom,
logs/metrics-prestop.prom, capture/fresh.ndjson, ledger/extracted/db/state.bin.

## Performance attribution and follow-up

Closed-log analysis: 1876.708s wall, 2242 frozen banks (not identical to oracle
computed accounting), 1564.406s handler time (83.36% wall), 1405.919s execute
wall (74.91%), 1220.457s conflict-DAG critical path (86.81% execute), summed SVM
3191.673s and account lookup640.446s. Realized parallelism2.270x versus measured
DAG ceiling2.615x with10handlers. Root-start to next-handler-start totals304.731s
(16.24% upper bound including selection/retirement/flush). Eliminating that entire
interval would only reach ~1.43banks/s, below tip3.15slots/s. Do not attribute the
throughput failure primarily to rebase or hardware without further measurement.

No archived process fault/reclaim counters exist; application prefetch faults=0
does not establish absence of Linux faults. RSS samples20.2-22.8GiB do not prove
or exclude reclaim. 342669 TRACE-labelled WARN lines were emitted despite INFO
configuration; their cost is not isolated. Existing evidence logging is unchanged.

New diagnostic exports bm_replay_svm_timing_ns_total{stage,mode} and returned
batch count. Existing pinned timings distinguish ELF/verify/JIT/cache/load/execute,
VM/message/serialization and account lookup scopes. These overlap and are summed
handler elapsed times, not additive CPU categories or pure cooperative-wait time.
An exact4.2.1 direct dependency uses the existing Agave patch; only the bm-replay
lockfile dependency edge changes. Private cache reuse remains unimplemented pending
measurement and exact sibling/program-ancestry semantics.

All D1 root-start records had supermajority <= prior applied root. Source review
identified the >from publication check excluding the previous root. Fixed exact
previous-root publication before retirement, including evidence catching up with
no further root change, and first publication of the fresh writer anchor where
applicable. Regression reproduced finalized30 versus expected31, now tracks128
one-slot applications with80 distinct writes and releases stale preimages.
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

Exact debd53394644e85ff27b1be250440b39c8ce2ccb gated00:23:27-00:24:55Z
(709 top-level tests), launched00:25:58Z PID217339. Selected store reopened in
54241ms without extraction; replay/capture ready00:27:59Z. Supported stop00:40:22Z,
checkpoint00:40:48Z, runtime/stop exit0 at00:40:56Z. New evidence root
`/home/bm/.blockmachine/core-debd533-d1`; ledger remained core-5d9d4c7-d1/ledger.
Full BM_FLAGS override omitted fresh snapshot, retained all other default settings.

Final checkpoint445459033:3128 computed =3125 matched +3 pending, zero mismatch
and age-out. Added915 matches,947 frozen banks,916 root applications; no deaths,
panic, capture/prefetch/flush failures. Capture1955 contiguous transitions with
begin/end. Final lag17808 slots: diagnostic, not at-tip acceptance. Passing619
slots is not a captured program-deployment ancestry repro.

Three steady intervals00:29:21-00:39:59Z:1045847 returned SVM calls,1147.956s
summed call time. Overlapping fractions of that denominator: execute80.45%,
program_cache54.58%, JIT26.94%, ELF17.92%, verification5.03%, process_message24.64%,
VM18.93%, account_lookup17.49%, load17.16%. Cache fraction51.81/54.81/57.35% across
intervals, consistently dominant. No pure cooperative-wait attribution is implied.
Major faults333.5/316.2/289.2 per second, CPU3.18/3.26/3.21 cores, memory PSI
some0.376/0.330/0.308%, direct scan/steal counters unchanged; background reclaim
continued. RSS20.46-22.79GiB. Startup interval was materially different and excluded.

Finalized RPC445458171 ->445458967 tracked supermajority and stayed32 behind
processed. Samples sequential, not atomic. Preimages15.25 ->19.85MB,17.29MB before
stop; retained3.53 ->4.03GB,4.02GB before stop. Banks/views/depth32/65/31. Gossip
grew2.24 ->51.96MB with lag. This supports bounded pin release for the sampled leg,
not indefinite memory acceptance.

Clean checkpoint SHA-256:
`33edb6edf4a250371a91346ee16349abc5c7d310206de78c071249a3ebf8b069`.
Executable SHA-256:
`12a09fe918dcfd85c7b76e2d3a3acacfeb6cf3ccff797620c5c80dd254f0dfe7`.
Gate log SHA-256:
`4ca36483255d2886bcefd1b961adab5cbaf611671347b23d19e407bda42da0e0`.
Evidence: gate.log, stop.log, logs/bm-20260909T002558Z.log, logs/metrics-*.prom,
logs/proc-*.txt, logs/rpc-*.json, capture/reopen.ndjson. Initial RPC batch parse
error was followed by successful individual requests. Schema10/slot/resume marker
verified; no dirty/tmp markers, live process or worktree edits. Free422505799680B.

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
separately charged. Optional allocation preserves1/16 budget headroom and falls
back to cold loading; no global accumulating cache. Retention bounded at pinned
MAX_LOADED_ENTRY_COUNT. Existing active compilation transient scope remains, so
this is not a hard bound on all SVM peak allocations. Cache is RAM-only.

Local production regression proves warm child zero misses and shared code/charge,
cold-control hash equality, different valid ELFs in same-slot siblings and their
descendants, delayed visibility, close, environment mismatch, foreign cache refusal,
pressure fallback, panic restoration and last-owner charge release. Independent
source review found no blocker; full make gate passed370 replay tests. Remaining
proof gaps include explicit compiled root/rebase warm reuse, full latest-entry
barrier/epoch-consolidation matrices and sustained upgrade churn. No live speedup
claim is made before the benchmark.

Operator selected one15-30-minute benchmark reopen of the new clean checkpoint
445459033 above on the gate-green cache candidate, same ledger/new logs/capture,
default caps and no fresh snapshot, followed by supported clean stop. Failure ends
the leg without reuse. No further host cleanup or reference mutation was selected.

## Cache benchmark terminal result

D1 exact4869d4cba1d23e183c20e1edf956fb610d66ad8d gated02:16:22-02:17:37Z
(710 top-level tests), launched02:19:05Z PID235946. Reopen51325ms, ready02:21:00Z,
last freeze445459064 at02:21:48Z, retained_wedge fatal02:24:48Z, bm exit1/pane2
by02:24:54Z. No signal/retry or live checkout mutation.

At bank30 retained8056100762 exceeded highwater8053063680. One root-progress
admission froze bank31, retained8144420025; subsequent work waited for root
advance, but no first tower eviction had occurred.180s guard failed closed.
This was not hard-cap exhaustion/OOM/ENOSPC/hash mismatch. BankState including
compiled code4933334827B, selection1806106624B, other717885738B, scratch599546596B,
status74988544B, gossip1475072B, anchor preimages0. Cold fallback refused new
reservations but could not reclaim earlier optional owners.

All31 exact slot/version/hash identities match banks from the preceding debd533
leg. Same-bank handler means: first10 old527.8/new424.8ms; banks11-30
old514.7/new274.8ms (1.87x); pressured31 old503/new676ms; all31 old518.5/new336.1ms.
This is handler timing, not root throughput. Across36266 calls cache17.71%,
JIT9.43%, ELF5.12%, verify1.09% of23.462s summed SVM time; no steady interval.
Zero new roots/oracle matches. Restored3128=3125matched+3pending remained unchanged.
Capture61 contiguous transitions has begin but no end, correctly incomplete.

Ledger core-5d9d4c7-d1/ledger is TERMINAL: delta/dirty present. Existing state.bin
hash33edb6e is historical and cannot authorize reuse. Quarantine:
`ledger/extracted/fatal-evidence-slot-445459033.txt`,67715313B. New evidence root
`/home/bm/.blockmachine/core-4869d4c-d1`, runtime
`logs/bm-20260909T021904Z.log`, gate.log, logs/metrics/proc/rpc samples,
capture/reopen.ndjson. Free420629954560B, no data removed.

| Artifact | SHA-256 |
|---|---|
| Executable | 68dfbe059688bcbec25cfa713b675793760a8c16d6d21a1a5a2d4ed7648a1885 |
| Gate log | 7e53020b512c32b261ca2109e796ee40de639efc6a639706e4ae5f19f6938dd9 |
| Runtime log | a49da550391ade4d9a59c98c02d398427923c56358eb20d32f7cc1330c575e87 |
| Quarantine | 43e171563dc468b06c5808f2d33231bf12c411c300e6304ebe97a3fdd1a850a4 |

## Optional lifetime quota fix and A1 decision

All optional retained-cache owners now share a lifetime quota: payload7/64 and
metadata1/64 of global limit, totaling at most1/8. Default896+128MiB leaves6.5GiB
non-cache room before unchanged7.5GiB high water. Atomic owner/global reservation
enforces both ceilings, refunds on global failure, shares charge clones and
releases only at final owner. Metrics expose both owners, quotas and refusals.
Unused inherited entries stop propagating unless freshly deployed; entry access
stats may conservatively retain a shared hot entry but cannot cross provenance.
No global cap increase, wedge relaxation or content-based speculative dedup.

Production40-bank regression with160MiB global budget invokes a hot and a distinct
real ELF each bank. Payload quota binds, hot compiled Arc persists across roots,
metadata remains available, highwater is not crossed and durable Tower root reaches10.
Independent review found no blocker; full local make gate passed372 replay tests.
This bounds optional ownership, not transient compilation RSS or arbitrary
mandatory-state growth. Live quota validation remains open.

Operator approved A1 fresh diagnostic without deletion, superseding700GiB planning
allowance based on measured530-537GiB prior extractions against~673GiB free. New
isolated candidate root, actual preflight capacity verification,64GiB evidence/
shutdown reserve and bounded disk slope checks required. Stop via unchanged
checkout during replay on reserve breach; no bootstrap force/retry. All existing
stores and copies remain; no waiver of the blocked deletion reference check.
