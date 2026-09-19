# bm v0.1 project tracker

**D1 throughput campaign: sustained 1.2–1.3 slots/s, execution floor re-confirmed as the binding constraint (2026-09-19/20):**
nine gated iterations under the operator's 2–3 slots/s directive lifted
catch-up from 0.47 to **1.17–1.29 sustained slots/s (2.6×)** and removed
every coordinator-side and supply-side bottleneck: frontier-first bounded
hint scan, same-tick re-gather, settle/admission overlap with pre-parent
slot preparation, batched roots, idle-step skipping, parallel admission
signatures, and repair tuning (512 concurrent targets, redundancy 2,
per-peer 0.8, 512-slot deep frontier probing — the window now holds
2,000+ completed slots as runway). In-flight duty reached 65%, zero
dropped attempts, clean checkpoints on every stop; D1 holds a clean
resumable store. **The 2–3 target is not reachable with these levers**:
worker `process_single_slot` is p50 554 ms (unchanged by all coordinator
work), of which ~30% is random ~86 KB index reads on handler paths
(acc-seam storage stalls), capping linear replay at ~1.5–1.8/s.
Remaining levers are two separate workstreams: (1) acc-seam
index/read-pattern work to cut execution-storage stalls, and (2) the
native preparation/verification seam (pinned-fork change) to overlap
per-slot work further. Repair supply is no longer a constraint.
[Full iteration table and measurements](docs/reports/2026-09-19-d1-throughput-campaign.md).

**Depth-2 pipeline validated live on a fresh near-tip run; supply-bound verdict, live fix landed (2026-09-19):**
a live bug in the pipeline was found and fixed: a duplicate-version or
re-emitted completion hint for a still-executing slot fatally errored the
session on the first worker completion (`Driver(Identity)`, D1 fresh run);
`Feed::step` now defers in-flight-slot candidates until settlement
(`d64711a`/`03ef2d5`, regression-covered, local + D1 gates green). The
subsequent fresh depth-2 run (jito ingress, 12 GiB view, pinned peer) was
healthy end to end: execution floor unchanged (511–614 ms/slot), zero
dropped attempts, clean stop with published checkpoint — D1 holds a clean
resumable store at root ≈ 448,427,65x. **Measured verdict: catch-up is
supply-bound** — steady 0.47–0.48 slots/s across two 10-minute windows,
in-flight never reached 2 (jito forwards only the live tip; repair fills
the backlog frontier sequentially), and the gap grew against ~3.8/s cluster
production. Depth ≥2 cannot change the rate until frontier supply reaches
the ~1.5–1.9/s execution ceiling. The >3 slots/s gate is open on both legs:
shred supply (repair/turbine gap fill) and the per-slot floor (native
preparation/verification seam decision). The operator's parallel depth-1
default run died on the known 4 GiB view-budget exhaustion (run-9 class);
its artifacts and the pre-fix failed run's unclean ledger were removed
within the authorized fresh-run task.
[Full sequence and measurements](docs/reports/2026-09-19-d1-pipeline-depth2-fresh-run.md).

**D1 pipeline-depth-2 resume run: structural pass, repair starvation, dirty store (2026-09-19):**
`4cd2126` (concurrent slot pipeline, below) was deployed on `bm-eu-d1`: D1
`make gate` green, then the clean run-17 store was resumed with the turbine
profile plus `--replay-pipeline 2`. The pipeline ran correctly (workers
engaged, zero dropped attempts, roots/refresh/publication clean, per-slot
execution floor unchanged), but **throughput could not be measured**: the
resumed root was ~115k slots behind the tip and repair completes frontier
slots at only ~0.02–0.06 slots/s (pending hints sit at the live tip; the
backlog fills via scattered repair). The 1.2–1.3/s baseline came from a ~15k
gap. `make stop` then failed with the documented crawl symptom
(`native confirmed-root drain timed out`, exit 1) and **no checkpoint was
published: the D1 store now carries a dirty marker and is excluded from
reuse**; replacing it (e.g. fresh near-tip bootstrap, which is also the only
practical depth-2 measurement configuration) needs an operator decision.
At large gaps repair supply, not replay, is the binding constraint; the
>3 slots/s gate remains open.
[Full evidence and options](docs/reports/2026-09-19-d1-pipeline-resume-starvation.md).

**Concurrent slot-pipeline implemented, default-off (2026-09-19, local):**
`lib/replay` now splits native replay into admission, thread-safe execution
and coordinator settlement, with slot-keyed vote/status captures, bounded
`bmSlotReplay{slot}` workers, in-flight capacity and ledger-prune guards,
drop-without-publication for attempts a concurrent root application pruned
off the rooted lineage, quiescence-gated replacement retirement, and a
pipeline-drained checkpoint gate. Depth is `--replay-pipeline`/
`REPLAY_PIPELINE`, **default 1 = the historical fully-serial path** (inline
execution, zero behavior change; all pre-existing suites unmodified). Full
local `make gate` green. Structural boundary from the approved plan: attempts
require frozen parents, so a linear catch-up chain still serializes on the
measured ~525–790 ms `process_single_slot` floor; depth >1 overlaps sibling
forks and preparation/settlement only. The **>3 slots/s catch-up gate stays
open**: depth ≥2 throughput is unmeasured on live hosts (the D1 resume run
above validated the structure but was repair-starved), and exceeding the
gate on a linear chain would additionally require a native
preparation/verification seam decision. No runtime store beyond the D1
resume above was operated.

**D1 first live Linux/turbine validation of the native cutover (2026-09-18/19):**
`bm-native-driver-cutover` (`eab2ef0`) ran live mainnet replay on `bm-eu-d1`
in turbine ingress (ShredStream/F1 unavailable; repair drove catch-up from
3,000 verified peers). Four live bugs were fixed on the branch: spawn-window
flock false conflicts (bounded WOULDBLOCK retry + startup RLIMIT_NOFILE
raise), fatal missing public-IP advertisement for wildcard `--gossip-host`,
O(all-views) account-view byte accounting serializing scheduler handlers
(~47 tasks/s), and per-load mmap re-decode (bounded decoded-read LRU in the
seam). Replay sustained **~1.2–1.3 slots/s** from ~15k slots behind
(~60x faster than the initial 0.02/s crawl); duplicate confirmations track
execution, roots/publish/refresh are clean, and `make stop` verified clean
checkpoints on every healthy run (the earlier drain-timeout was a crawl
symptom). The **>3 slots/s catch-up gate remains open**: `process_single_slot`
holds a ~525–790 ms latency floor at ~1.5k tx/slot (scheduler dependency
round trips; `BM_EXECUTION=rayon` measured 1.12/s, so the engine choice is
not the regression), and the serial one-slot-at-a-time feed converts that
1:1 into replay rate. Overlapping slot pipelines across pooled scheduler
sessions is the identified structural path. D1 launch profile: 12 GiB view
budget (4 GiB exhausted during fast catch-up), 32/256 MiB index/base Linux
prefetch, pinned snapshot peer, TVU UDP 8000-10000 opened in nftables
(applied on D1 only). A clean resumable store remains at
`~/.blockmachine/ledger` (root ≈ 448235,4xx). Local and D1 `make gate` both
green at the tip.
[Full evidence, floors and deviations](docs/reports/2026-09-18-d1-turbine-native-cutover-live.md).

**D1 restored as an active test/diagnostic host (2026-09-18, operator
decision):** `bm-eu-d1` now has the same standing access as P1 (read-only
inspection by default; checkout/gate/run/stop in `/home/bm/prototype` for tests
and non-soak diagnostics). Sustained soaks remain on A1. The special historical
D1 store-closure carve-outs are removed: D1 stores are governed by the ordinary
clean-only data-state rules. The SSH alias `snapshot` remains historical; use
the canonical name. Machine facts were re-observed read-only on 2026-09-18
(Netcup RS 4000 G12, 12 vCPU EPYC 9645, 31.34 GiB RAM, 1-TiB ext4 root,
kernel 6.12.107; checkout present, no runtime directory). No D1 runtime state
was changed.

**A1 fatal `Error: Terminal` exit diagnosed and fixed locally (2026-09-15):**
the a1 soak (`1b68c78`) died ~4 s after entering live replay at root
447102266 (~1,651 slots behind tip): the post-restart CRDS vote backlog
overflowed the 262,144-key parked-evidence caps, and the capacity refusal
latched the driver/feed terminal while the live runner swallowed it, so the
next feed call exited with a cause-less bare `Terminal`. Gossip-intake
capacity is now droppable pressure (never a latch, with a throttled warn),
and both parked sets are bounded caches that evict highest-slot entries for
nearer evidence instead of refusing; native confirmation logic is unchanged.
New series: `bm_votelistener_parked_evicted_total{set}`,
`bm_votelistener_retained_keys`, `bm_votelistener_pending_gossip_keys`.
Driver/feed/live regressions reproduce the exact a1 sequence; full local
`make gate` passed **373 tests, 2 ignored** (one known-flaky genesis loopback
timeout on the first run; focused retry and full gate passed). The a1 store
from the fatal exit is interrupted (no checkpoint published) and stays
excluded from clean reuse; A1 disposition and live retry are the next step.
[Diagnosis, fix and validation](docs/reports/2026-09-15-a1-gossip-capacity-terminal.md).

**Incremental archive inventory fix locally gated (2026-09-15):** operator log
through `2026-09-14T20:58:42Z` ended after merge with `native archive storage slot
outside supported snapshot interval`. Production-order fixtures reproduce that
error: Agave serializes storage metadata before pruning incremental archive files
at/below the full slot; BM incorrectly rejected those metadata references. The
verifier now selects archived inventory using that native boundary and retains
future-slot and exact file/account-image rejection. Full local `make gate` passed
**369 tests, 2 ignored**, including local/loopback acquisition and checkpoint
restore. Initial gate hit a genesis loopback read timeout; focused retry and the
subsequent full gate passed (details in `CHANGELOG.md`). Exact incident archive,
offending slot and running revision remain unknown from the excerpt; live retry
is unverified. No remote host or existing runtime store was operated; failed
extraction output remains outside clean reuse.

**Post-cutover cleanup locally gated (2026-09-15):** one Agave-backed replay
path remains under `lib/replay/src/{execution,driver,feed,live}.rs`.
`bm-acc-seam` owns Agave account-backend views, root handoff and snapshot/checkpoint
integration; `bm-store` retains the unchanged low-level database. Experimental,
carve/parity, orphaned vote-tally and old snapshot reconstruction implementations
are removed. Unique storage/replay/snapshot safety coverage now lives with its
production owner. Source provenance is checked by `make provenance` and `make gate`.
Use `--account-view-bytes` / `ACCOUNT_VIEW_BYTES` (unchanged 4-GiB default).
Replay boundary metrics use `bm_replay_*`; active consumers/dashboard are updated.
Full local gate passed **368 tests, 2 ignored**, strict Clippy and release build.
Agave identity, checkpoint encoding, resource defaults and the two genesis commits
through `92497a6` are preserved. Rust source shrank **54,253 → 44,400 lines**,
including relocated tests. No cleanup blocker remains; Linux/live cutover,
sustained catch-up, 32-GB serving and network timing gates remain open. No remote
host or runtime-store operations were performed.
[Audit, coverage decisions and actual validation](docs/reports/2026-09-15-post-cutover-cleanup.md).

**Genesis peer fallback/error fix locally gated (2026-09-15):** operator startup
log at `2026-09-14T20:37:58Z` showed acquisition exhausting its candidates after
Agave masked a download failure as missing staged `genesis.bin`. The underlying
HTTP/transport error was lost, so its specific cause remains unknown. BM now
preserves native download/unpack errors and tries other gossip RPCs after snapshot
peers, unless `--snapshot-peer-only` applies. Selected snapshot discovery is
retained. Loopback 404/fallback/pinned-only regression and full `make gate` pass
(467 tests, 2 ignored); live retry remains unverified.

**Automatic genesis acquisition implemented (2026-09-15, local):** mainnet startup
defaults to the independently pinned genesis hash and a hash-keyed cache. Missing
genesis uses the existing RPC candidates and pinned Agave download/hash helper;
network bootstrap retains discovery and gossip for snapshot/transport reuse.
Cached genesis verifies locally, and invalid existing genesis remains refused.
Account-store admission still follows genesis verification. Focused genesis
fixtures and full local `make gate` pass (466 tests, 2 ignored). Network timing
remains unproved:
Agave's archive downloader exposes no request deadline/cancellation hook here;
BM checks cancellation between attempts and before publication, and bounds the
separate JSON-RPC hash request. Startup usage belongs in `README.md`/`bm --help`.

**Native executable cutover implemented and locally gated (2026-09-15):**
`main.rs` now runs native Bank bootstrap/resume, installed scheduling, production
Agave HSF/Tower selection, confirmation/duplicate checks, BM fanout and joined
native checkpointing. The legacy SVM-direct engine, adapted Tower and separate
executed-vote oracle are deleted. `lib/replay/src` shrank from 68,561 to 8,577
physical lines (including tests). Agave's published immutable pin is `ff6499c632`;
BM cutover is based on `16d144a` on `bm-native-driver-cutover`. Full local
`make gate` passed **461 tests, 2 ignored**, strict Clippy and release build.
Dashboard v26 validates 129 queries
against 99 emitter-backed metric families. This supersedes earlier bootstrap
deferral and executable-cutover-pending entries below.

The operator chose **native checks instead of BM executed-vote verification**;
historical oracle-coverage gates are retired, not satisfied by confirmation
metrics. Startup requires verified genesis (automatically acquired when missing).
Clean resume requires the native-checks application marker and native identity; legacy SVM/oracle
checkpoints and interrupted stores are refused and preserved. BM retains account
storage/views, shred ingress/spooling/transport, bootstrap orchestration and fanout.

**Remaining boundaries:** failed execution stops the session rather than running
Agave's dead-bank/ancestor-hash recovery loop. Frozen-bank duplicate replacement
is integrated and fixture-tested. Exact cross-fork notification arrival timing,
Linux/live cutover, sustained catch-up, 32-GB RSS with serving, and network bootstrap
timing remain unproved. Full `solana-core` is a deliberate build dependency; its
validator/voting services are not instantiated. No hosts or existing runtime
stores were operated in this cutover.
[Implementation, review fixes, validation and limits](docs/reports/2026-09-15-native-executable-cutover.md).

**Native installed scheduler integrated locally (2026-09-14):** driver/feed
construction can now install the pinned production scheduler with explicit handler
count. Native Rayon and unified execution share bounded persistent vote/status
collectors; native execution plus verification completion fences each capture.
Idle late messages, unfinished captures and collector failures refuse checkpoint;
pool teardown precedes collector shutdown. Full `make gate` passed (replay
524/2 ignored), including unified execution/root/checkpoint and rejection/overflow
fixtures. Bootstrap remains operator-deferred, so main's legacy constructor/feed
and full old-engine removal remain open. Agave stays at `54461e5`; no host/live or
32-GB acceptance is claimed.
[Implementation and validation](docs/reports/2026-09-14-native-scheduler-capture.md).

**Native steady-state runner validated locally; bootstrap deferred (2026-09-14):**
the operator explicitly deferred bootstrap during driver wiring. `NativeLive`
now consumes completion hints and verified gossip, revalidates exact window
versions, publishes native root-derived ingress authority, handles explicit
replacement requests and drains the served-confirmed obligation before worker
joins. A joined-only persistence wrapper commits native Bank/status state and
the existing executed oracle plus native identity together. Full local `make gate`
passed (replay 518/2 ignored; shred 103), including eleven new native-runner fixtures.
The executable still constructs `ReplayDriver` and invokes `spawn_feed`; replacing
those callers and removing the old engine remain open. Shared gossip verification
and forward-window calculation have moved out of legacy ownership. Execution uses
Agave's verified Rayon path; installed unified-scheduler notification fencing is
still open. No host/live or 32-GB acceptance is claimed.
[Scope, validation and exact remaining boundary](docs/reports/2026-09-14-native-live-runner.md).

**Native repair/publication integrated locally (2026-09-14):** archive acquisition
is committed at `e446d52`. The continuation wires native HSF/window-generation
repair projection into feed steps and root refresh, including bounded retired-
version exclusions and attested descendant repair targets. Feed-owned processed/
confirmed/finalized Bank publication and budgeted root-account receipts now drive
the existing bridge; failed root refresh cannot emit staged account batches.
Served confirmed lifetimes protect root/dump operations and a stopped-serving
drain cannot chase newly published confirmations. Local `make gate` passed,
including 507 replay tests/2 ignored and native-store receipt tests. A 100-slot
fixture covers repeated publication, old readers, root batches and shutdown drain.
The executable still uses legacy bootstrap/feed/shutdown; native genesis input,
live loop/admission/gossip ownership, worker joins and same-generation native
root/oracle persistence must be adopted before legacy removal. No live or 32-GB
acceptance is claimed.
[Implementation, validation and remaining boundary](docs/reports/2026-09-14-native-repair-publication.md).

**Native archive acquisition validated locally (2026-09-14):** baseline native
integration is committed at `d532e29`. The continuation adds native local and
discovery-selected streaming acquisition over BM scatter/merge, with production
inventory decoding and landed file/winner provenance verification. Native Bank
restore, checkpoint/reopen and child execution pass finite fixtures; loopback
HTTP full/incremental acquisition also passes. Native extraction omits legacy
stake capture and refuses existing/failed output. Full local `make gate` passed,
followed by focused checks for the extended network/base-pairing fixture. The
executable still uses legacy bootstrap/feed/shutdown: genesis input, live repair/
publication and lifecycle adoption, then legacy deletion, remain open. No live
or 32-GB acceptance.
[Scope, checks and remaining integration](docs/reports/2026-09-14-native-archive-acquisition.md).

**Native replayer library integrated; application/legacy cutover still open
(2026-09-14):** `NativeFeed` now owns exact original-shred admission, native Bank
execution/verification, existing HSF/Tower selection, root-qualified commitment,
executed-status oracle accounting, native storage rooting, ledger pruning,
authorized duplicate replacement and consuming checkpoint-root/oracle handoff.
The bridge adapter uses frozen external pins and native blockhash validity.
Final local `make gate` passed **955 top-level tests, 4 ignored**, including
**502 replay tests, 2 ignored**, strict Clippy and production release build.
Real-shred fixtures continue through 100 slots with repeated roots and bounded
ledger payloads; review fixes cover fork-local epochs, restart re-admission and
non-simple/v0 executed oracle votes. Final focused review found no concrete blocker.
`bin/bm` still calls the SVM-direct `spawn_feed` and legacy bootstrap/shutdown;
those modules and dependencies have **not been removed**. Completing live repair
projection, bridge/fanout publication and application lifecycle adoption remains
necessary before deleting them. This is the replayer-first slice, not completion
of all native wiring/legacy removal or a live/32-GB acceptance claim.
[Integration, validation and remaining work](docs/reports/2026-09-14-native-replayer-integration.md).

**Explicit native duplicate replacement validated locally (2026-09-14):** the
native feed now accepts revalidated operator/policy replacement proposals bound
to actual commitment duplicate-confirmed hashes, exact stale BankIds/descendants,
replacement parent and original shreds. Retirement preserves rooted/confirmed
history, HSF invalid ancestry/rollback votes and persistent oracle evidence;
exact executable captures, progress, ledger and window versions retire together.
Staged oracle roots refuse retirement. Replacement publication requires the
authorized frozen hash, with repair refresh before replay. Seven new regressions
cover branching retirement, old pins, stale proposals/lifetimes, refusal and
fresh capture semantics. Local checks are recorded in `CHANGELOG.md`; live
cutover and sustained resource acceptance remain open.

**Native driver oracle-capture review fix (2026-09-14, local):** oracle votes now
come from bounded, concurrently drained native transaction statuses, accepting
every successfully executed pinned-parser vote, including non-simple legacy/v0
transactions. Fresh serial attempt channels and native execution/verification
completion bind slot-only batches to the exact returned frozen BankId; commitment
still consumes only native simple-vote consensus notifications. Failed execution,
fees-only, signature/PoH rejection and evidence overflow cannot publish captures.
Native scheduler installation remains outside this driver. Validation is recorded
in `CHANGELOG.md`; no live acceptance is claimed.

**Native bridge adapter validated locally (2026-09-14):** exact frozen external
account pins now adapt to bridge snapshots with native metadata and native-owned
blockhash validity. The old bridge constructor remains compatible. Recency pins
retain the native Bank and its resources for the serving snapshot lifetime;
bounded serving-memory acceptance remains open. Live publication wiring and root
account-write fanout are separate integration work.
[Scope, validation and limitations](docs/reports/2026-09-14-native-bridge.md).

**Native storage/checkpoint promoted; full cutover still unfinished (2026-09-14):**
`bm-native-store` is now a production workspace crate, with its native replay,
snapshot and backend fixtures included in the ordinary gate. Native Bank/status
checkpointing and clean reopen work through existing production serializers;
the replay coordinator has a consuming, scheduler-draining root handoff.
Production Agave pins now use published `54461e5`, including the approved native
snapshot decoder export and production metadata accessors. Final local
`make gate` passed914 top-level tests/4 ignored, including43 native-store tests
and the release build. Repeated full/incremental attachment checkpoint tests
continue through145 against independently restored native AccountsDb controls.
Archive acquisition still lacks native inventory/provenance integration;
`main.rs`, live feed/root/oracle/bridge integration and old SVM-direct driver
removal remain open. No live native cutover or32-GB acceptance is claimed.
[Implementation, failed attempts, validation and next boundaries](docs/reports/2026-09-14-native-store-checkpoint.md).

**Full native cutover authorized; branch started (2026-09-14):** operator
approved native-only live replay, bootstrap and clean checkpoint/restart,
required production Agave dependency updates, and old SVM-direct driver removal.
Existing work is committed at `630b4f8` on `bm-agave-boundary`; continuation is
on `bm-native-driver-cutover`. Native parent/root selection now has exact
slot/BankId/hash checks, and native leaf retirement supports explicit same-slot
replacement after descendants retire. Paired replay12 and focused production/
paired strict Clippy pass. Live feed adoption, production storage adapter/pins,
bootstrap/restart and old-driver deletion remain unfinished; this is not the
full cutover. Production pins remain63bca54 and paired Agave remains clean at
d87c816. [Changes, validation and remaining boundaries](docs/reports/2026-09-14-native-replay-identities.md).

**Native replay scheduling/events and metric retirement validated locally
(2026-09-14):** operator approved continued `lib/replay` slimming and removal of
metrics for Agave-owned internals. NativeReplay now accepts the native scheduler
pool and native vote/status/entry sinks, drains execution plus verification on
rejection, and refuses reuse after native unwind. Paired replay10 and full
experiment37 passed; strict Clippy and BM gate871/4 ignored passed. Four BM
cache/VM-internal metric families and their sampling adapter are removed;
dashboard v24 drops five panels and validates240 referenced metric families.
Net replay-source reduction since the first slice is411 physical lines
(approximately169 non-test); the proposed ~8k non-test endpoint remains a sizing
target, not achieved integration. Native pool ownership and idle Bank-context
retention are now tested. Live feed/driver replacement, same-slot identities,
ingress, selection/commitment, native checkpoint/bootstrap and32-GB acceptance
remain open. Production pins remain63bca54; paired Agave d87c816 is unchanged.
[Scope, failures, exact validation and reduction](docs/reports/2026-09-14-native-replay-scheduler-metrics.md).

**Native replay first slice implemented locally (2026-09-14):** operator set
`lib/replay` as the primary boundary target. New `native::NativeReplay` uses
Agave's existing production `process_single_slot` and BankForks over admitted
native Blockstore data; verification/commit/freeze remain native. Paired tests7
cover real entries, sibling isolation, selected roots, next-child continuation,
fee/status handling, malformed input, admission and terminal partial-root abort.
Whole experiment34 passed; strict Clippy and full BM gate874/5 ignored passed.
Production pins remain63bca54; paired external-storage tests use unchanged
Agave d87c816. This is a compiled replay API, not the live feed cutover. Next is
driver/feed Bank-lifetime and ingress integration, then selection/commitment and
native checkpoint/bootstrap wiring. Native Blockstore is a finite integration
choice, not a measured32-GB ledger decision. Same-slot replacement, unified
scheduler integration, live vote/oracle publication, restart and performance
acceptance remain open. [Implementation and exact validation](docs/reports/2026-09-14-native-replay-first-slice.md).

**Boundary source committed for publication (2026-09-14):** the paired Agave
implementation is `d87c81640020fe23dd77db3d1848a20f39621fb9` on
`bm-4.2.1-storage-boundary`. BM's `bm-agave-boundary` experiment documents that
exact sibling-checkout revision. Runtime source matches the P1 snapshot-validation
candidate; publication adds no acceptance claim. Production Cargo pins remain
at63bca54; the isolated experiment uses the paired checkout.

**Paired snapshot attachment passed P1 (2026-09-14,06:00UTC):** all11 approved
Linux steps passed against2,003 hash-qualified working-source files: experiment27,
native snapshot10, native file decoding3, backend7, BankForks14, read-only pin
doctests2 and Linux pristine-prefetch1 (64 focused passes); store/experiment/native
strict Clippy and native production runtime check passed. Full/incremental
attachment and finite epoch continuation through145 are covered. Native decoding,
reconstruction and complete-file validation are shared with production callers.
The attached target constructs no AccountsDb; the finite conversion proof still
uses an independent native source Bank and is not a scalable archive pipeline.
Native-state checkpoint/reopen, active-reward restore, production acquisition,
full-core compatibility, 32-GB RSS and sustained catch-up remain open. P1 is idle,
default checkout521cdab preserved, default runtime directory absent; new and prior
test evidence retained. No mainnet deployment or production pin change.
[Exact commands, source hashes, results and limits](docs/reports/2026-09-14-native-bank-snapshot-p1.md),
[native seam and remaining integration](docs/reports/2026-09-14-native-snapshot-seam.md).

**Pristine Linux prefetch configuration corrected (2026-09-14):** pristine base
loading now retains the registry iff the account-prefetch budget is nonzero.
Local pristine tests4, store strict Clippy and formatting passed; the new
Linux-gated budget/read regression passed on P1 as recorded above. Ordinary-open refusal
is not guaranteed for an I/O failure/crash before dirty marking, although pristine
reattachment refuses the leftover artifacts. No native Bank/account mutation has
occurred at that boundary. [Small follow-up and P1 command](docs/reports/2026-09-14-pristine-prefetch-config.md).

**Snapshot attachment review fixes validated (2026-09-14 follow-up):** the
earlier supported-attachment claims below missed index-key/jump binding,
modification-slot provenance, a pristine-open race and unbounded fold scratch.
The experiment now uses a store-owned lock-before-classification pristine opener,
complete lookup-structure validation and an index-order constant-scratch scanner.
A separate, budgeted proof captured from an independent frozen native AccountsDb
Bank verifies the **distinct BM conversion** against actual source values/latest
modification slots and a preplanned file inventory; it is not native snapshot
storage-inventory extraction or archive authentication. Equal-content rewrites,
incremental tombstone nonresurrection and registry renames have regressions.
Native snapshot restore supports **zero initialization writes**; the old nonempty
initialization-delta claim is withdrawn and such stores now poison the adapter.
Experiment27 passed, strict Clippy/formatting passed, focused store4 passed, full
BM `make gate`874 passed/5 ignored including release build. A20,000-extra-account
fixture verifies early budget refusal and zero allocations in the store scanner.
These are finite fixture checks. Production acquisition integration, attached-Bank
checkpoint/reopen, active-reward restore, RSS and throughput acceptance remain open.
Existing evidence is preserved unchanged; the new report supersedes its affected
support claims. [Follow-up contract, corrections and validation](docs/reports/2026-09-14-native-bank-snapshot-review-fixes.md).

**Native Bank pristine disk snapshot attachment validated locally (2026-09-14):**
the isolated `experiments/native-bank-store` now attaches actual native AppendVec
base/winner images to the paired Agave snapshot seam. Borrowed native account
hashing verifies the real disk image; prior-runtime/checkpoint/delta input is
refused, the lifecycle lock stays held, and native restore errors poison the
adapter before publication. Full slot3 and full3/incremental7 fixtures pass child
transfer, account/modification-slot/hash/capitalization parity, selected roots and
pinned old readers; both continue through slot145 with finite epoch transitions.
Whole experiment22 passed (existing14 + snapshot8), strict all-target Clippy and
formatting passed. Controls are live fixture parents, not independently restored
AccountsDb Banks: the native reconstruction helpers are private. Attached-Bank
checkpoint/reopen, active partitioned-reward snapshot restoration, archive
acquisition integration and production/performance acceptance remain open.
Production dependency files and native sources were not changed by this work.
[Implementation, failures, exact validation and limits](docs/reports/2026-09-14-native-bank-snapshot-attachment.md).

**D1 resumed with explicit preparation and root diagnostics (2026-09-13,15:07UTC):**
operator clean-stopped `6473117` at446727345, then authorized same-store resume.
PID1092630 now runs that revision from `/home/bm/prototype`, tmux
`bm-base-io-4:3`:128MiB index +128MiB payload preparation,3.75GiB account cache
(4GiB combined), wait attribution1. Environment, enable logs and emitting flush
timings verified; selected446727475,99 roots applied, mismatch/flush errors0,
inherited oracle age-outs21. Warmed root/throughput comparison remains open.
[Checkpoint, command, launch retry and live handoff](docs/reports/2026-09-13-d1-prefetch-resume.md).

## Product direction — operator clarification, 2026-09-13

Target **32-GB machines** and **bootstrap under 30 minutes** to make Agave's
Solana read layer accessible and horizontally scalable. This supersedes the
earlier 64-GB product target, not its historical measurements or host roles.
BM owns bootstrap, bm-store, shred spooling and fanout; Agave owns remaining
behavior by default under the ownership rule in `CLAUDE.md`.
The durable bm-store stays single-version: one current rooted value per account.
Competing Bank writes and old-reader preservation belong to bounded RAM views,
not persistent per-bank account histories.

Sub-30-minute bootstrap to self-check has dated evidence; near-tip serving,
sustained 32-GB operation with serving load, coverage and restart acceptance
remain open. Record bootstrap-to-self-check and time-to-tip separately; the
precise product readiness endpoint and workload still need definition.

**Native Bank/single-version storage experiment implemented and P1-tested
(2026-09-13):** paired working branches BM `bm-agave-boundary` from `6473117`
and Agave `bm-4.2.1-storage-boundary` from `63bca54` now have a genesis-based
external account backend and root barrier before publication. Corrected-source
P1 validation passed: BM adapter14, native backend7, BankForks14, read-only-pin
doctests2, native strict production Clippy. Initial P1 lint failure is preserved;
only an equivalent let-chain correction was needed. Single-version rooted writes,
bounded RAM views, old readers, partial-root abort and dirty refusal are covered.
Roots are fixture-selected: consensus selection, snapshot/epoch/restart support,
32-GB RSS, throughput and production cutover remain open. Local full native-core
compilation is blocked in RocksDB C++ dependencies; runtime-level checks passed.
Production Cargo pins and live runtime are unchanged. Operator ended the prior
P1 run and removed its default runtime directory; verified P1 idle with that
directory absent, original checkout `521cdab`, isolated validation evidence kept.
[Implementation and limits](docs/reports/2026-09-13-native-bank-root-experiment.md),
[corrected P1 results and exact source hashes](docs/reports/2026-09-13-native-bank-p1-retry.md),
[original boundary audit](docs/reports/2026-09-13-agave-boundary.md).

**Selective catch-up performance integration validated locally (2026-09-13):**
patch on `52b171f` in `bm-replay-storage-integration` imports same-placement delta
reuse from `84ee9ba` and shard-locked cache accounting from `c640bf4`. Current
storage preparation/checkpoint sync and native cache remain in place. Full local
gate868 passed/5 ignored; paired disk-backed benchmark improves slab write median
14.94% against this branch's deferred-sync baseline. Cache negative control
reproduced unpublished accounting. Linux/live validation of this patch and
sustained catch-up/coverage remain open.
[Scope decisions, contracts, validation and paired measurements](docs/reports/2026-09-13-delta-reuse-integration.md).

**Combined replay/storage build validated (2026-09-13,12:01 UTC):** committed
storage `b1f5c9d`, night replay `fa1620f` and oracle diagnostics `2688966` are
combined at `10d03a5` on `bm-replay-storage-integration`, Agave `63bca54`.
Local gate863 passed/4 ignored; isolated D1 gate871/4 (replay461/3, store55).
Linux prefetch+wait-enabled SVM checks and local full wait-enabled replay passed.
Both release binaries are built. D1's original PID782212/executable remains;
the combined binary is in `/home/bm/prototype-replay-storage-integration`.
Combined live performance/coverage acceptance remains open; storage stays opt-in.
[Exact source, commands, binary hashes, build delays and handoff](docs/reports/2026-09-13-replay-storage-integration.md).

**Latest D1 storage state (2026-09-13,05:51 UTC):** explicit index and immutable
payload preparation is deployed opt-in on d2a4fd4+source diff4b070556 (not a commit
ID), PID782212/tmux `bm-base-io-4`. Combined configured budgets remain4GiB:
128MiB index,128MiB payload staging/metadata, remainder account cache. Latest
completed five-minute sample3.032/s, gap15303→15340, zero new mismatches and two
unreconciled age-outs: catch-up/coverage still fail. The subsequent profile has
execution paging wait0.009s/10s versus4.223s before; flush paging wait0, with
remaining explicit-I/O and CPU/root costs. Main paging stall is reduced, but
storage/full-engine acceptance remains open. Latest Linux gate passed449 replay
(2 ignored),55 store. No perf recorder remains; the next long sample was
interrupted. Fresh store is live, `/tmp`4KiB, root disk available442.3GB.
[Exact identity, measurements, limitations and handoff](docs/reports/2026-09-13-d1-base-prefetch/root-required/README.md).

**D1 explicit read preparation under validation (2026-09-13):** after the fresh
bootstrap, address-qualified profiling attributed3448/4110 major faults to the
snapshot index. Bounded io_uring/O_DIRECT preparation reduced execution index
faults3337→3 in short captures, but index-only throughput later fell to1.306/s;
account-data faults then dominated. Payload preparation plus guarded cache refill
removed execution account-data faults in a later capture, but root-index faults
remained. An initial root-cap adjustment was wired to the wrong caller; corrected
`commit_slot` routing now has a72MiB required-index regression. Full D1 gate passed
(replay449/2 ignored, store55). Candidate `4b0705` diff on d2a4fd4 is launched in
`bm-base-io-3`, using32MiB index +128MiB payload budgets taken from the original
4GiB cache allowance. All prior transitions clean-stopped/checkpoint-verified.
Storage-performance, coverage and full-engine acceptance remain open.
[Index results](docs/reports/2026-09-13-d1-index-prefetch/README.md),
[payload results](docs/reports/2026-09-13-d1-base-prefetch/README.md),
[corrected root path and exact identity](docs/reports/2026-09-13-d1-base-prefetch/root-required/README.md).

**D1 cleaned and bootstrapping fresh (2026-09-13,00:22 UTC):** operator retired the
large-gap run and requested maximum cleanup. PID598458 clean-stopped/checkpointed
at446527555. Removed old ledger/base/spool, raw profiling/debug/benchmark artifacts
and build caches:612.4GB disk reclaimed,1.025TB available before bootstrap.
Found and removed6.85GB of stale test stores on RAM-backed `/tmp`; MemAvailable
then32.56GB. Local fixture cleanup fixes and full gate pass (replay448/2 ignored,
store46); no runtime behavior change from those fixes. Fresh PID616245 in
`bm-storage-fresh-1` runs the already-gated d2a4fd4+identified storage patch with
`--fresh-snapshot`, tracing off. Streaming/extraction advanced normally; verification
and fresh replay baseline remain open. Only compact D1 evidence remains; earlier
raw-profile paths were deliberately removed. [Cleanup receipt, memory attribution,
validation and fresh identity](docs/reports/2026-09-12-d1-storage-clean-bootstrap/README.md).

**Explicit-I/O transport measured (2026-09-12,22:40–22:43 UTC):** real rooted-write
shapes with synthetic contents passed current-store and io_uring/O_DIRECT readback.
Current-store commit1.44–1.50s/120 roots; direct depth1 12.08s, depth32 2.21–2.62s,
depth64 2.08s. Empty initial state and hot cache do not reproduce live paging;
direct control has no persistent index/reclamation. Batching is supported by this
measurement; replacement/replay speedup is not. Next: representative account reads,
cache pressure and write coalescing. Existing package pins unchanged.
[Experiment and limits](docs/reports/2026-09-12-d1-storage-io-experiment/README.md).

**Storage investigation in progress (2026-09-12,22:05 D1 UTC):** operator selected
a staged full io_uring/O_DIRECT engine, required evidence-backed decisions, and
delegated D1 operation. Branch `bm-storage-uring` starts atd2a4fd4. Measured
segment-create fsync waits disappeared after moving syncs before clean checkpoint
publication; populated-store clean shutdown verified. Byte-at-a-time checkpoint
reads were profiled and buffered; successive reopen246.402→15.674/15.455s is a
startup observation, not a replay speedup. Latest full D1 gate passed (store46,
replay447/2 ignored). A bounded real-write capture completed:389,872 writes/120
roots,70% repeated keys; naive4KiB record padding models2.002x bytes. At22:05,
PID584566 in `bm-storage-shape-1` remains live on identified d2a4fd4+patch,
default ledger, capture finished. Post-capture2.096/s, gap23,640→23,674,
flush-barrier46.44ms/advanced slot; storage and catch-up acceptance remain open.
Full explicit-I/O implementation and same-input mechanism comparisons are pending.
[Baseline/authorization](docs/reports/2026-09-12-d1-storage-baseline/README.md),
[candidate validation](docs/reports/2026-09-12-d1-storage-sync-candidate/README.md),
[write shapes and live identity](docs/reports/2026-09-12-d1-storage-write-shape/README.md),
[next-slice constraints](docs/design/storage-explicit-io.md).

**Final verified handoff (2026-09-13,06:36 UTC):** A1 remains live/clean on
`32329a2`, PID2822765; latest independent ~15min provider gap17→22, max96,
1080 successful observations. P1 remains live/clean on `521cdab`, PID1830635,
independent gap14231→14539 and still losing ground. A1 oracle coverage remains
open:72880=72781 matched+91 age-outs+8 pending; age-outs are12 higher than the
initial zero-new-cohort diagnostic endpoint. Mismatch/prefetch/flush0 on both.
Oracle expiration diagnostics `2688966` passed local gate857/4 ignored and are
published separately, not deployed. Both finite telemetry collectors and the
supervised Yellowstone probe remain active; no perf was observed. Storage/page-
fault work remains with the separate unmerged io_uring WIP.
[Exact processes, paths, resources, provider evidence and deadlines](docs/reports/2026-09-13-final-host-handoff.md).

**Latest supplied mainnet state (2026-09-13,06:20:59 UTC): bounded A1 near-tip
progress succeeds, but later post-cohort oracle coverage fails.** At06:20:37,
A1 selected446632924/BM gossip tip446632944 (gap20), P1 selected446618686/
tip446632942 (gap14256); frozen32 each. At06:20:59 A1
**69946 =69848 matched +86 age-outs +12 pending**, floor446624757,
oldest pending446625674, mismatch0/disagreement0. Age-outs rose **79→86**
after the05:59:40 floor446620691 endpoint: seven post-fix new-cohort expiries,
not inherited pending. The earlier first2000-position zero-new-age-out result
remains bounded to its endpoint. P1 55784=55705+67+12, floor446610495,
mismatch0. Source is primary live-read tool output relayed by the operator;
no preserved raw fixture or new integration host observation. The15-minute
Yellowstone evidence remains valid through06:05; **no new provider interval
verified at06:20**, only BM gossip. A newly diagnostic candidate is being
prepared, not deployed. Coverage, attribution, sustained stability/RSS and P1
catch-up remain unresolved. [Latest follow-up and counter boundaries](docs/reports/2026-09-13-post-cohort-followup.md).

**Current supplied mainnet state (2026-09-13, as of06:05 UTC):** corrected A1
`32329a2`/PID2822765 held a sampled Yellowstone gap9→19, maximum62, over the final
15-minute window. P1 `521cdab`/PID1830635 still fails catch-up, ending gap14225.
The separate A1 oracle diagnostic ended05:59:40: new cohort10192 computed=
10179 matched+13 pending+0 new age-outs, after exactly2000 new-cohort slot-number
positions became expiry-eligible. The persistent79 historical age-outs remain;
they were not cleared or reclassified as matches. These are session bounded
diagnostics, not user-specified numerical acceptance criteria or full MVP acceptance.
Healthy A1 runtime/collector and supervised provider capture continue under their
existing finite collection bounds; provider output grew through06:05 UTC.
This is an evidence integration, with no new host observation. Longer-run
stability, RSS, pending reconciliation and independent bankhash fidelity remain open.
[Oracle accounting and source](docs/reports/2026-09-13-corrected-cohort/README.md);
[independent tip comparison](docs/reports/2026-09-13-yellowstone-post-restart-thirty-minute.md);
[earlier valid-tip evidence](docs/reports/2026-09-13-valid-tip-hold/README.md).
[Final night report and exact handoff](docs/reports/2026-09-13-replay-night-summary.md).

The dated entries below preserve earlier integration and observation state;
their launch/deployment-pending language is superseded by the current entry.

**A1 post-restart near-tip window measured (2026-09-13,06:05UTC):** supplied A1
PID2822765/rev32329a followed an excluded restart/observation-loss interval; P1
remains suppliedPID1830635/rev521cdab. Final15min:1092 successful observations,
provider/P1/A1 within-leg pace3.196523/2.725763/3.183143 slots/s. A1 sampled
gap1–62(p50=14,p95=46), ending19; P1 ending14225. Client rotated cleanly to
leg2/PID13793; growing output through06:05UTC, nominal overall deadline12:50UTC.
Separate oracle evidence is joined in the current entry; no bankhash proof.
[Segmented rates, restart gap and provenance](docs/reports/2026-09-13-yellowstone-post-restart-thirty-minute.md).

**Supervised mainnet comparison measured (2026-09-13,05:02UTC):** primary-launched
TLS leg1 at locald1e3b34 grew throughout600.739s of read-only monitoring. All726
observations in121 rounds succeeded. Provider processed/P1/A1 advancement over
600.232s was3.1888/2.9189/3.1804 slots/s; P1 gap12482→12644(max12647), A1
16→21(max67). A1 had107/121 samples within31 slots. Supplied P1 identity521cdab,
A1a5769c; no host revalidation. Root/oracle age-out coverage remains unmeasured
in that provider report; no bankhash proof.
[Measured evidence](docs/reports/2026-09-13-yellowstone-supervised-ten-minute.md).

**Historical local integration validation (2026-09-13; deployment superseded above):** verified
base521cdab; integrated published acea77b and local Yellowstone branch tip
d1e3b34f574dfeeb969406fb9222e32ca12e07e6. Runtime/tests/build/pins equal
acea77b, whose full gate passed855 tests/4 ignored. Integration oracle28 and
wait3 passed in each default-off/enabled mode, provenance5, profiler19 and
supervisor10 passed; formatting passed. Full gate was not repeated for unchanged
runtime. At that local validation, A1 deployment and live oracle coverage were
pending; the supplied deployment update is above, with final coverage still open.
[Integration scope and evidence](docs/reports/2026-09-13-oracle-supervisor-integration.md).

**Earlier supplied host observations (2026-09-13, pre-deployment handoff):** P1
PID1830635 on521cdab, reuse04:22 UTC, gap11187 and still below tip. A1
PID2755473 ona5769c7 was near tip, validated only through04:10 UTC; current
liveness is not inferred. These supersede the earlier session identities below.
No host operations or new host measurements were performed by this integration.
Sustained catch-up, RSS and oracle-coverage acceptance remain open.

**Primary Yellowstone supervisor launch (2026-09-13, local manifest):**
run_start04:50:15.160552 UTC, child_started04:50:15.162984 UTC/PID9189,
two sources,8h total/1h legs/16 attempts/256MiB cap. Inspected event prefix has
no leg_end or run_end; launch is established, current health, completed coverage
and bankhash comparison are not. Secret inputs and raw leg contents were not read.
This supersedes the earlier report's launch-pending status.

**Post-fix oracle age-outs established; expiry diagnostic candidate (2026-09-13):**
operator's A1 `32329a2` samples show age-outs79 at05:59:40 →86 at06:20:59,
establishing7 additional post-fix expirations despite zero in the initial2000-slot
post-fix cohort. Latest computed69946=matched69848+age-outs86+pending12,
floor446624757, oldest pending446625674, mismatch0. Cause remains unclassified.
Local candidate adds actual-expiry slot/hash and bounded tally summaries, capped
at8 details plus suppression accounting per retention advance. Full gate passed
(857 tests,4 ignored); diagnostic deployment is for the primary operator to decide.
[Operator evidence, fields, parser/source limits and validation](docs/reports/2026-09-13-oracle-expiration-diagnostics.md).

**Late executed oracle evidence fixed (2026-09-13, local):** deterministic
production-root-writer negative control on521cdab reproduced retained computed
slot2 staying pending after root3 despite a successfully executed completing
vote on the later selected lineage. Intake now uses the persistent oracle floor
through the new root. Full local gate passed (855 tests,4 ignored); sibling
exclusion, single crossing on rescan, floor rejection and terminal late mismatch
with checkpoint refusal are covered. Retention remains8192 slots. Live oracle
coverage and attribution of historical age-outs remain open.
[Reproduction, production semantics and validation](docs/reports/2026-09-13-oracle-late-evidence.md).

**Native sharing + bounded retirement integrated (2026-09-13, local):** combined
`395ba27c13db6a69592baf6a469d3580cd8df188` merges9150ab5 andcad7ecc with
unchanged candidate runtime/tests and75 immutable Agave63bca54 pins. Actual-parent
tick state and native validation are shared; ordered retirement retains every
root-slot sibling and final-owner charge semantics. Full combined gate passed:
853 top-level tests,4 ignored (replay456/3, binary60/1). Focused tick9,
retirement1 and explicit RAM-only benchmark1 passed. Deployment, sustained
catch-up, RSS and oracle coverage remain open; no live speedup claimed.
[Exact identity, source review and gate hashes](docs/reports/2026-09-13-native-retirement-integration.md).

**Historical session source (2026-09-13, 02:48 UTC handoff):** A1 was on fixed
`a5769c786ac289a782082e81ac42f92b3ebc80c8`, PID2755473, resumed02:48 UTC.
First five minutes:3.945 processed slots/s, gain234 slots against tip, parked
gossip8347→307724, one oracle age-out. P1 remains the same revision/PID1767955
and is not at tip. These operator-supplied observations supersede earlier A1
7e0679d/PID2689309 liveness; they are not observations of the native-sharing or
retirement candidates. Sustained catch-up and oracle coverage remain open.
This integration performs no host work. Earlier paired monitor evidence is
preserved in [frontier live](docs/reports/2026-09-13-frontier-live/README.md).

**P1 bounded vote-pressure profile (2026-09-13, 02:22–02:36 UTC):** clean
`a5769c7`/PID1767955, wait attribution1. Completed five-minute meter2.894/s
versus tip3.164/s; gap7009→7090, optional commitment rejects+107109.
Earlier20s49Hz CPU: resolved vote evidence2.191%, reservation0.209%, native
cache1.200%, execution pool38.758%, unresolved leaves14.137%; interior sampled/
process CPU89.264%. Execution214.844ms/advanced slot; task dispatch37.529µs,
completion136.044µs mean (overlapping).10s switch stacks identify Rayon parking,
not commitment-lock ownership. Commitment/gossip charges667.85/201.33MB are not
RSS. Initial meter aborted on decoder-created bytecode; artifact removed and full
meter-only rerun passed.22 raw files hash-verified locally; samplers/perf exited,
BM unchanged/live and checkout clean. No A1/D1 or storage profiling. Catch-up and
readiness/lock attribution remain open.
[CPU, wall boundaries, limitations and raw provenance](docs/reports/2026-09-13-vote-pressure-profile/README.md).

**Production-shared native tick validation candidate (2026-09-13, local):**
`night/replay-verification-import` from `a5769c7` imports published Agave
`63bca54a15bd12de505a11aa6f0f5258356db537`. Ledger and BM call the same entry
helper; actual manifest heights survive bootstrap and exact-parent restoration.
Original-anchor clean resume preserves manifest identity/state; advanced applied
roots derive completed heights from existing validated full-bank provenance.
No checkpoint-format change or Alpenglow support expansion. Native entry28 and
ledger335 passed (3 ignored); production check and Clippy passed. BM's immutable,
no-override full gate passed:852 top-level tests,3 ignored, including replay455
and binary60. Live integration/deployment and performance acceptance remain open.
[Implementation, source review, tests and publication evidence](docs/reports/2026-09-13-shared-tick-validation.md).

**RAM-only gossip retirement candidate (2026-09-13, local):** on parent a5769c,
replaced FrozenBanks' gossip full scan with bounded ordered range extraction,
preserving root-inclusive exact-hash/voter keys and RAII charge leases. Four-method
alternating benchmark at 0/50k/200k/393216 entries passed; largest no/partial-expiry
medians retain5.204/5.359ms versus range0.000333/0.154ms per root, zero range
allocations. Empty costs negligible; full expiry roughly unchanged. Native already
splits its separate cache; no useful helper extraction or budget migration.
Range avoids split's possible retained-tree recount. Full local gate passed
(replay455 passed,3 ignored). P1 vote-profile~2.2% CPU is not dominant-lock or
root-cause evidence; live performance/catch-up acceptance remains open.
[Absolute timings, allocation constraints, tradeoffs and validation](docs/reports/2026-09-13-evidence-retirement/README.md).

**Frontier integrated for P1 deployment (2026-09-13, local):** merged candidate
`ddfc803` after separate compact-evidence commit `001daee`. Only tracker/changelog
conflicts required resolution, preserving both histories. All runtime/build/pin
files equal the frontier candidate, whose full gate passed. Integration release
frontier tests3 and wait tests3 passed in both default-off and enabled modes;
formatting and source-identity checks passed. Full gate repetition was unnecessary
for this documentation-only divergence. Deployment and restored-admission live
cost/coverage remain pending. [Validation and handoff](docs/reports/2026-09-13-frontier-integration.md).

**Applied-root vote frontier fixed (2026-09-13, local):** production-path
regression advances real feed/SVM roots beyond the bootstrap+8192 ceiling and
reproduces rejection of an unfrozen future vote. Applied-root notification now
advances the committed frontier monotonically after successful root application;
the bounded horizon and evidence retirement rules remain. Negative control
failed, corrected tests and full local gate passed (replay454 passed,2 ignored).
Agave remains930d26a. Sustained admission cost, live catch-up and oracle coverage
remain unmeasured; no historical performance cause is claimed.
[Proof, sequencing and risks](docs/reports/2026-09-13-replay-frontier-fix.md).

**Fresh P1/A1 actual state (2026-09-13, agent evidence + operator handoff):**
both old runs clean-stopped; reclaimed P1 **595.07 GiB**, A1 **579.01 GiB**
(operator-reported lifecycle completion). Fresh clean `7e0679d` runs are now
replaying: P1 PID **1734615**, A1 PID **2689309**, after image verification and
bank-hash self-check. Both Linux gates passed **847 top-level tests, 3 ignored**;
851 includes four nested subprocess results and is not a different gate count.
Initial paired five-minute pace P1 3.362/s, A1 3.604/s shrank gaps; subsequent
transition windows lost headroom. A1 later recovery is confounded by the fixed
snapshot+8192 vote horizon; sustained catch-up, RSS and oracle coverage remain open.
[Fresh bootstrap and evidence locations](docs/reports/2026-09-13-fresh-replay/README.md);
[A1 transition and admission boundary](docs/reports/2026-09-13-a1-transition/README.md).
Independent Yellowstone reference TLS connected at **01:06 UTC**, ongoing at
operator handoff; primary secret was not supplied. Connection alone establishes
no comparison result. This integration makes no host observation or change.

**P1 transition profile (2026-09-13, 00:36–00:46 UTC):** verified7e0679d,
PID1734615, wait attribution1. Ten-minute5s sampling measured2.235/s versus
tip3.165/s, processed gap2574→3132. Execution313ms/advanced slot dominates
feed cost; root flush barrier35ms, hot-lock acquisition0.194µs/flush. CPU pool/
handlers45.6%, verification29.1%, identified JIT0.203%, unresolved leaves16.5%.
Anonymous RSS+0.481GiB while total RSS fell; allocator ownership unresolved.
3214 computed=3208 matched+6 pending, mismatch/age-out/flush errors0. Profilers
and this sampler exited; final P1 checkout clean and binary unchanged. All294
raw files locally hash-verified. Observer overhead/readiness/255 cause remain
gaps; sustained catch-up fails this window. No A1/D1 observation in this task.
[Costs, raw provenance and deviations](docs/reports/2026-09-13-p1-transition/README.md).

**Historical integration-only blocker (2026-09-13, superseded by fresh evidence above):** operator
requested fresh bootstrap and reclamation of old runtime data; neither was
performed because SSH/network access is unavailable. No host work is being
performed by this integration; current remote process/store state is unverified.
Native account selection, wait attribution and profiling tools are integrated on
`night/replay-integration`; combined local gate passed on `5860bed` (replay452
passed,2 ignored), wait-enabled focused tests3 and profiler tests19 plus both
self-tests passed. Product Agave remains `930d26a`. Live correctness, overhead,
catch-up and RSS acceptance remain open. Historical observations below are dated
evidence, not current liveness.
[Combined validation and source review](docs/reports/2026-09-13-night-integration.md).
Standalone Yellowstone probe is integrated at `a91f37f` (six unit/two subprocess
tests passed separately); provider connectivity timed out, so no mainnet comparison
is claimed. P1/A1 telemetry completion is unverified; D1 remains deferred.
[Exact session, cleanup and collector handoff](docs/reports/2026-09-13-night-handoff.md).

**Native account-selection integration (2026-09-13, local):** BM imports Bank's
existing selector from published Agave `930d26a`; all75 Cargo patches/lock entries
and source provenance now track that immutable revision. No-override focused
write/real-SVM/rejection/stake9 and provenance5 tests passed. Full locked
`make gate` passed:844 tests,3 ignored, including replay449 passed,2 ignored.
Existing native loader suite passed; targeted cooperative panic reproduction
not attempted. Performance acceptance remains open.
[Evidence and commands](docs/reports/2026-09-13-native-account-selection.md).

**Wait-attribution candidate (2026-09-13, local):** opt-in fixed-stage
boundary sums cover execution dispatch/returned completion, flush service versus
handoff/cleanup/ack, and sampled shared-overlay account sources. Exact readiness,
historical degradation cause and RSS ownership remain unknown. Focused tests3
passed; enabled replay suite450 passed,2 ignored; full local gate passed with
default-off release replay450 passed,2 ignored. Default-off propagation costs were
reviewed and hot-lock metric emission moved after lock release. Cold-build
timeouts were followed by successful bounded reruns. Live overhead and runtime
attribution remain unmeasured.
[Metric boundaries and validation](docs/development/replay-wait-attribution.md).

**Profiling lifecycle handoff (historical 2026-09-13, superseded above):** separate
lifecycle agents were assigned P1/A1 stops for user-directed fresh bootstrap. The profiling
observations below are historical, not current running-state assertions.
Clean-stop/bootstrap completion and final collector status are not verified by
this profiling workstream; no further host access was made during finalization.
[Evidence retention and export gaps](docs/reports/2026-09-13-p1-a1-night-profiling/EVIDENCE.md).

**P1/A1 profiling follow-up (historical 2026-09-12,22:35 UTC):** valid nonfinite metrics
now make only their series unavailable; finite canary/baseline comparisons work.
19 tests and both self-tests pass. Old-run20s CPU attempts failed perf255 with
empty logs; no accepted CPU-stack attribution. Separate10s scheduler captures
completed: handlers55.91%/52.16% of observed BM running time, all blocked time
stack-unattributed. Raw perf remains root-owned on hosts; summaries exported.
At that observation no perf remained; the same BM/telemetry PIDs and clean
revisions were present. This does not describe the subsequent lifecycle handoff.
[Comparison reports, scheduler attribution and blockers](docs/reports/2026-09-13-p1-a1-night-profiling/COMPARE-AND-SPARSE.md).

**P1/A1 telemetry launch (historical 2026-09-12, 22:01 UTC):** independent eight-hour,
15-second, 2-GiB collectors observed exact P1 PID295233/8f09ea1 and
A1 PID1173544/f48f415; both clean checkouts and initial samples verified.
Collectors exit on target end, without reattach. Live canaries exposed/fixed proc
sysctl oversized-read ENOMEM;18 tests and both self-tests passed at launch.
Raw collection succeeded; the initial comparison failure on infinite catch-up
ETA was fixed in the follow-up above. Selected finite rates1.308/1.557 slots/s,
increasing lag, were observational only. Perf was disabled at this launch.
[Review, raw evidence, paths and handoff](docs/reports/2026-09-13-p1-a1-night-profiling/README.md).

**Overnight profiling tools (2026-09-13, local):** standalone P1/A1-only finite
raw metrics/proc/cgroup collection and explicit sparse CPU capture are implemented
on `night/replay-profiling-tools`. Offline comparison retains interval/reset/
missing-source quality and separate wall scopes; arbitrary CPU capture names are
supported. Initial synthetic validation preceded the historical host observations
above. Full-duration results and sustained collection overhead remain unmeasured.
[Launch commands, evidence contract and limits](ops/profile-replay-night.md).
**Bounded Yellowstone supervisor implementation (2026-09-13, local):** stdlib wrapper now
supports independent legs across transient failures with8h/1h/16-attempt bounds,
capped backoff,256MiB aggregate output cap and explicit observation discontinuity.
Ten network-free tests passed; primary launch was pending at that report. Existing leg2
prefix through03:43:09UTC has provider processed/finalized3.1721 slots/s over5min,
but all2346 BM scrapes failed HTTP: BM rates/gaps unavailable. No terminal record
in that prefix, no bankhash proof. [Implementation and evidence](docs/reports/2026-09-13-yellowstone-supervisor-and-leg2.md).

**Yellowstone reference stopped early (2026-09-13, local):** operator-started
eight-hour TLS capture ended at01:19:52UTC after798.640s with
`provider_poll_failed`; the final round had four provider RPC errors and two BM
HTTP errors. Output showed zero growth over60.003s at01:26–01:27UTC. Last
five-minute recorded provider/P1/A1 advancement was3.1786/2.4223/4.8041 slots/s;
P1 gap4166→4393, A1 gap1556→1068. These are historical observations, not current
liveness or eight-hour acceptance; source identity is operator-supplied. No
bankhash proof. [Read-only evidence](docs/reports/2026-09-13-yellowstone-reference-monitor.md).

**D1 soak degraded (2026-09-12, 19:47 UTC):** same clean f9bb453/PID408418
survives, but processed gap12464/reported lag12492. Bounded degraded profile
measured1.915/s versus earlier3.971/s; execution139→368ms and flush-barrier
40→62ms per advanced slot. Identified JIT remains0.329% of sampled CPU. Anonymous
RSS15.5–15.6GiB replaces file residency; available host memory~9GiB, BM-cgroup
OOM kills0. Memory ownership and increased unresolved futex waits are unattributed.
59558 computed=59458 matched+82 age-outs+18 pending; mismatch/prefetch/flush0.
Recording/export complete; no profiler remains. Sustained catch-up and oracle
coverage fail this observation; no imminent OOM established.
[Degraded stacks, memory evidence and comparison](docs/reports/2026-09-12-d1-degraded-profile/README.md).

**D1 native-cache profile (2026-09-12, 14:31 UTC):** attached CPU/scheduler
profiling completed on clean f9bb453/PID408418. Unprofiled windows4.127/4.391/s;
identified JIT0.486% of sampled CPU weight, verification threads33.735%.
Root flush-barrier40–56ms/advanced slot remains exposed; pool parking/futex time
does not identify dispatch readiness. Unresolved CPU leaves16.498%; matched
sample/process ratios91.945%/94.310%. Last processed gap15 slots, reported lag51;
12402 computed=12388 matched+4 age-outs+10 pending, mismatch/prefetch/flush0.
No perf process remains. Oracle coverage/sustained acceptance remain open.
[Flamegraphs, provenance and limits](docs/reports/2026-09-12-d1-native-cache-profile/README.md).

**Native program-cache replacement (2026-09-12, local):** operator selected
Agave's count-based eviction and removal of BM cache policy, rather than moving
that policy into the fork. Processors now share the native cache; exact-parent
continuation stays warm, while bank switches/rejected execution discard unrooted
entries through native pruning. Upcoming-epoch selection remains bank-local.
Removed cache byte tiers, ranking/discovery/receipt machinery and freeze-time
retained-code sets. Program memory is outside BM's retained-account/bank byte
budget; native count eviction is not an RSS ceiling. Full local gate passed
(447 replay passed,2 ignored), including real-SBF sibling/rollback and native
eviction/root tests. Agave remains39fe69b; live performance/RSS acceptance open.
[Replacement, validation and tradeoff](docs/reports/2026-09-12-native-program-cache-replacement.md).

**Shared-read integration (2026-09-11, local):** merged committed base4e122fd
into88c794a, including the previously deferred stake-rebase candidate and cold-run
evidence. Extended the pressure regression to execute/rebase/execute on one
persistent pool, with successful transfers and equal serial/parallel bank hashes.
Focused checks and full local gate passed (470 replay passed,4 ignored).
Dashboard rebase tooltips now identify overlapping worker time and retry counts.
Agave remains39fe69b. Combined-revision live validation remains open. Last D1
observation was88c794a at04:57UTC, tier1,2.012/s with increasing lag; no host was
changed by this integration. [Evidence](docs/reports/2026-09-11-shared-read-worker-integration.md).

**Catch-up integration (2026-09-11, local):** merged committed base0d11fd6 into
the storage-independent line atda9345a: opt-in cache tiers, immediate post-root
repair refresh, dashboard v23 and host evidence. Persistent workers and pinned
Agave39fe69b remain integrated; full local gate passed (467 replay passed,
3 ignored). Shared-read stake rebasing was deferred at that integration;
catch-up requires positive gain against observed tip and shrinking lag.
[Integration and checks](docs/reports/2026-09-11-storage-independent-catchup-integration.md).

**D1 operator-selected monitoring (2026-09-11, 04:20 UTC):** clean `05e83e9`
on `bm-storage-independent-replay`, PID15806 in tmux `0:1.1`, completed snapshot
verification at446060409 and entered replay. First five-minute replay sample
(04:14:44–04:19:44 UTC) measured1.547 processed slots/s, lag2900→3385, below
3.333/s. Mismatch/prefetch/flush errors0; pending computed attestations0→2,
aged-out unreconciled0. RSS20.709→22.409GiB; CPU2.748 logical CPUs. Process was
still advancing at04:20:15. This explicit D1 observation does not change standing
host policy or historical-store clearance. Early-run, different-host/revision
evidence establishes no causal speedup; sustained acceptance remains open.
[Run identity, bootstrap, sample and handoff](docs/reports/2026-09-11-d1-storage-independent-replay-monitor.md).

**Storage-independent replay slice (2026-09-11, local):** operator requires BM's
low-memory account store; AccountsDb/native Bank account ownership is excluded.
Task branch `bm-storage-independent-replay` reuses the existing execution pool
and imports shared native lazy/unblocked-first selection from published Agave
`39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`. Full local gate passed (replay465
passed,3 ignored); native logic55/pool28 passed serially. Same-pool real-SBF
success/rejection/success preserves tested outputs and restoration. Native
parallel cleaner-test race remains documented; snapshot test-server framing
was fixed after gate failures. Throughput/RSS benefit and sustained acceptance
remain unmeasured. [Implementation and validation](docs/reports/2026-09-11-storage-independent-replay-workers.md).

**Shared-read rebase candidate (2026-09-11):** independent review and full local
gate passed (469 replay passed,4 ignored). Optional preparation now declines
poisoned/unavailable state without overtaking required serial errors. Shared
historical guards permit immutable parallel stake transformations on the existing
execution pool; scratch is reserved before allocation and publication remains
ordered, with capacity fallback. P1 canary selected; live benefit pending.
Fresh04:43–04:48UTC baseline: P1 3.024/s, A1 3.113/s, lag+45/+17, zero mismatch,
unreconciled age-out, prefetch and flush errors. Cache settings remain fixed.
[Rebase evidence](docs/reports/2026-09-11-shared-read-rebase.md).

**Cold-run monitoring (2026-09-11, through 04:28 UTC):** both fresh bc2f8ef
runs passed snapshot image verification and bank-hash self-check, then entered
replay. Two roughly ten-minute samples measured P1 2.444→2.570 slots/s and
A1 2.755→2.721 slots/s; both remain below observed tip pace and lag is growing.
Latest lag P1 5,999/A1 5,395. Computed/matched/pending: P1 3472/3465/7,
A1 4089/4079/10; mismatch, unreconciled age-out, prefetch and flush errors zero.
Retained allocation stabilized around 7.1–7.4 GB inside the 8 GiB ceiling;
memory PSI subsided. Both remain live in their cold-run tmux sessions, unchanged.
Sustained catch-up acceptance remains open. This sample predates the published
rebase candidate above. [Monitoring evidence](docs/reports/2026-09-11-cold-run-monitoring.md).

**Fresh cold runs launched (2026-09-11, 03:40 UTC):** operator ended the
large-gap runs and authorized clearing their current stores. Both bc2f8ef legs
clean-stopped; checkpoint identity evidence and all logs/profiles retained.
The two default ledgers (~539 GiB each) were removed; snapshot directories were
already absent. Fresh `--fresh-snapshot` runs now use the same clean bc2f8ef
checkouts, multiplier3 within8GiB; P1 retains opt-in byte ranking, A1 default.
PIDs1490920/1817106, tmux `bm-p1-bc2f8ef-cold`/`bm-a1-bc2f8ef-cold`.
At03:41:54UTC both were actively downloading/extracting the full snapshot;
selected incremental slot446056509. Bootstrap verification/replay pending.
This handoff predates the published shared-read rebase candidate above.
[Fresh-run handoff](docs/reports/2026-09-11-fresh-cold-bootstrap-handoff.md).

**Operator dashboard and pace interpretation (2026-09-11):** operator reports
300 ms mainnet slots active and 200 ms scheduled for future gate activation.
The historical >=3.333/s target is now approximately nominal pace, not sufficient
catch-up headroom. Catch-up requires sustained positive advancement gain against
the observed tip and shrinking lag, alongside existing fidelity/coverage gates.
Future 5/s is a readiness reference, not a current activation claim. Dashboard
v23 source separates those references and provides question-led replay, repair,
storage and trust views. Local synthetic validation passed; Cloud publication and
live datasource/label validation remain pending. Ready-work/starvation attribution,
repair-to-unblock joins and automatic build/restart identity remain evidence gaps.
See [operator guide](ops/grafana/README.md).

**Post-root repair outage fixed and deployed (2026-09-11):** root pruning left repair
selection on the previous root across candidate execution, suppressing requests
and responses. Both maintenance sites now rebuild authoritative selection after
pruning; old tickets still fail. Negative-control coordinator regression and
full local gate passed (466 replay passed,3 ignored). Both hosts subsequently
passed Linux gates on bc2f8ef. The 02:51–03:01 UTC sample measured P1 2.754/s,
A1 2.903/s, lag+240/+143, mismatch/prefetch/flush errors0 and unreconciled+3/+2.
These runs were later retired for the fresh bootstraps recorded above; sustained
catch-up and causal performance attribution remain open.
[Evidence](docs/reports/2026-09-11-catchup-continuation.md).

**Cache allocation experiment authorized (2026-09-11):** operator selected
reallocation within the existing8GiB retained ceiling: compiled payload tier2
1.75GiB or tier3 2.625GiB, default896MiB unchanged. New strict opt-in
`BM_PROGRAM_CACHE_MULTIPLIER=1|2|3` uses budget-specific quotas for admission,
selection and telemetry; metadata/publication reserve unchanged. Full local
gate passed (466 replay passed,3 ignored). Both hosts gated/resumed38fa528 with
multiplier3. First five-minute samples measured P1 2.439/s, A1 2.609/s, increasing
lag; subsequent repair-fix and fresh-run observations are recorded above.
See [continuation](docs/reports/2026-09-11-catchup-continuation.md).

**Catch-up scheduler candidate (2026-09-11):** paired01:14:35–01:19:35 UTC
sample still below target: P1 b319bbd opt-in byte ranking2.149/s, A1 aa378be
2.093/s, lag+305/+319. Mismatch/prefetch/flush errors0; unreconciled+1/+3.
Native scheduler review reproduced ready dependency chains waiting behind the
whole-slot independent backlog. Incremental ledger-ordered admission with
unblocked-first dispatch passed full local gate (464 replay passed,3 ignored)
and real-SVM output/cleanup regressions. Live throughput pending.
[Continuation evidence](docs/reports/2026-09-11-catchup-continuation.md).

**Three-host resource sample (2026-09-11, 01:12:20–01:13:20 UTC):** P1 was
replaying on clean `b319bbd` after an intervening restart; A1 remained clean
`aa378be`. Concurrent 60s observations measured P1 1.72/s, A1 2.35/s and external
Agave4.2.1 5.68/s, occupying 3.39/3.37/11.15 logical CPUs respectively. bm lag
increased; Agave's reported lag shrank. Different revisions, slot ranges and
P1 cache warm-up prevent a controlled comparison. Sustained acceptance remains
open. [Resource evidence](docs/reports/2026-09-11-p1-a1-agave-resource-sample.md).

**Catch-up continuation (2026-09-11 UTC):** live inspection found both hosts on
clean `aa378be`, default paths, P1 PID1071136/A1 PID1257538. Short independent
samples measured P1 2.115/s (120s), A1 2.246/s (60s), increasing lag. Fresh CPU
profiles confirm JIT/verifier work; root work consumes ~21% of feed wall.
Bounded ranking-history effectiveness diagnostics passed full local `make gate`
(462 replay passed,2 ignored). Deployment and >=3.333/s acceptance remain open.
[Continuation evidence](docs/reports/2026-09-11-catchup-continuation.md).

P1 clean-stopped aa378be, passed Linux gate and resumed on0dbc965. History is
active (46,725 used, zero native reloads), but cold loads remain high. Next
opt-in byte-aware ranking experiment passed local full gate and real-SVM
differential (77→59 cold loads, identical hashes; modeled costs, ARM no JIT).
No production-default change or live speedup is claimed. A1 remains aa378be.

**lib honesty audit Tier3 (2026-09-11, local):** deferred audit decisions resolved;
full `make gate` passed (replay461 passed,2 manual tests ignored). Conflicting
slot-parent hints now remain ambiguous; exact private ancestry is preserved.
Production legacy delta stash/mutable bridge reader removed, carve `--packets`
fixed, rooted mismatch errors typed with original failure ordering, receiver
coalescing aligned to pinned5ms, and dashboard v22 distinguishes skipped download
from actual network progress. Required cross-crate harness seams and100ms local
cache eviction cadence remain documented choices. Live performance/acceptance
remain open. [Tier3 dispositions and validation](docs/reports/2026-09-11-lib-honesty-tier3.md);
[original audit evidence](docs/reports/2026-09-11-lib-honesty-audit.md).

**Catch-up night in progress (2026-09-10/11):** operator authorized sudo profiling,
patch/commit/push and clean-stop/gate/resume iterations on P1/A1 using branch
`0.1-replay-perf-catchup`. Fresh f48f415 baselines reached replay but measured only
P1 2.015/s and A1 2.047/s versus ~3.13/s tip; >=3.333/s sustained remains open.
Bounded CPU profiles confirm compilation work. Opt-in birth tracing passed the
local gate; P1 clean-stopped and is gating79dcede before its selected clean reopen.
A1's original f48f415 run remains live. Bounded exact-identity ranking history
passed the local gate and an independent review after native-merge suppression
was hardened; real-SVM differential loads121→77 with identical hashes/accounts.
Live benefit is unmeasured. [Night evidence](docs/reports/2026-09-11-catchup-night.md).

**Latest — iteration 4 live (2026-09-10, `51cf342`):** ranked desired-set selection now stops
propagating lower-ranked compiled owners while preserving every ancestor/private
lease and its charge. Same quotas and protocol fences. Real-SVM 96-bank fixture
reduces cold loads 96→43 only after actual old-owner release, identical hashes
and accounts; x86 actual JIT compilations also fall 96→43. Full local/P1/A1 gates
passed (448 replay tests). Both hosts clean-stopped `0d49e39`, gated and resumed
their selected existing stores; old default A1 terminal ledger stayed untouched.
The fresh paired ten-minute sample (18:45:45–18:55:45 UTC) measured **P1 1.335/s,
A1 2.169/s** processed-slot advancement, increasing lag, below **3.333/s**.
A1 admitted 182 new payloads/181.47 MB with near-flat ownership under the same
quota; P1 admitted zero. Cold-load notifications remained 69,931/71,660 alongside
large ranked-out populations; these counters are not a per-program join.
No causal live speedup or throughput acceptance is claimed.
Mismatch/prefetch/flush errors stayed zero; unreconciled P1 held 52, A1 grew 3→7.
At 18:56:43 UTC both processes were advancing on clean `51cf342` checkouts in
`bm-p1-51cf342`/`bm-a1-51cf342`, default P1 and existing perf-4d22b6a-a1 paths.
Next investigation: persistent lower-score cold reloads, native statistics
continuity and effective selection under the byte cap. Target/oracle coverage
and sustained gates remain open.
[Evidence](docs/reports/2026-09-10-ranked-cache-replacement-iteration4.md).

This file is the project manager's tracker for current state, targets, urgent
blockers, known problems, and milestone gates. Agent policy and source routing
live in `CLAUDE.md`; landed changes and validation events live in
`CHANGELOG.md`; revision-specific evidence lives in `docs/reports/`. Runtime
behavior is defined by Rust code and tests.

**Iteration 3 historical handoff:** 2026-09-10, cache-admission iteration 3 (`0d49e39`) gated locally
and on P1/A1, then resumed on both after successful exact-path clean stops. The
18:07–18:12 UTC sample measured processed-slot advancement **P1 1.239/s, A1
1.796/s**, below the **300 ms/slot (3.333/s)** target, with increasing lag.
Payload admission refusals dominate measured freeze exclusions: P1 28,145 and
A1 39,475 in five minutes, while payload ownership stays near its unchanged
939,524,096-byte quota. New admissions were only 7/17. No speedup is claimed;
next work is ranked payload replacement under lifetime ownership, not a cap
increase. Both processes were live on clean checkouts at 18:12:45 UTC; P1 uses
the default paths, A1 `/home/bm/.blockmachine/perf-4d22b6a-a1/`. P1's inherited
unreconciled count grew 47→51 during this diagnostic; A1 stayed zero. Mismatch,
prefetch-fault and flush-error counters stayed zero in measured windows.
The old default A1 ledger remains terminal/closed after the prior root-drain
timeout. No fresh fallback is selected. Explicit corrections withdraw the prior
causal-speedup, execution-concurrency and no_work/root-evidence claims.
[Iteration-3 evidence and handoff](docs/reports/2026-09-10-cache-admission-iteration3.md).
Live throughput, correctness coverage and sustained acceptance remain open.
Historical host observations below are not current host clearance.

**Stop-input hardening (2026-09-10, local):** accidental SIGINT now requires timed
confirmation; lifecycle signals request the existing graceful path and repeated
handled signals never escalate. The launcher keeps its log pipeline alive across
foreground-group SIGINT; scripted stop bypasses confirmation. Operator behavior:
[stop inputs](docs/development/hosts.md#stop-inputs). Full local `make gate` and
production-handler/Makefile subprocess fixtures passed on macOS. Linux `/proc`
stop verification and live signal-to-checkpoint/reopen acceptance remain open;
no host run was changed. This fixes input routing, not existing long-running
bootstrap cancellation or root-drain completion limits, and does not make abrupt
termination reusable.

**Base verify-fold wedge (2026-09-10, fixed + live-validated):** the first live
mainnet-scale exercise of the account-image verification gate wedged both hosts
at `58ce2e2` in a multi-hour silent phase-5 fold (shard-major page thrash,
SIGINT-uninterruptible; A1's wedged run was OOM-killed by the kernel).
`5a22784` folds winners append-vec-major with identical results and bounded
progress logs. P1 (rotated with operator approval) passed the full Linux gate,
verified the image in ~9.5 min end-to-end (slot 445862023, 1,166,087,541
winners, capitalization and data length matched) and entered replay with
zero-mismatch accounting. A1 was relaunched by the operator on `43311d8`.
`Base::scan_owned` still walks shard-major (epoch recompute risk, unexercised
live). Evidence:
[verify-fold wedge](docs/reports/2026-09-10-base-fold-verify-wedge.md).

**Vote-admission audit fixes (2026-09-10, local):** supermajority publication now
retains per-hash stakes, consumed voter allowances and the tally reservation until
the applied root advances past the slot; terminal intake entries still release at
publication. This closes false conflicting confirmations and missed crossings
caused by rebuilding a tally after >2/3. Checkpoint deserialization reconstructs
allowances from persisted voter sets, preserving the existing wire layout and
oracle version. A persisted voter under more than two hashes is refused because
original admission order cannot be recovered. Local regressions reproduce both
audit defects and cover pressure, bootstrap budget binding, root release and
oracle restart equivalence. Full `make gate` passed; live performance and historical
incident attribution remain open. Evidence:
[vote-admission audit fixes](docs/reports/2026-09-10-vote-admission-evidence-lifetime.md).

### Runtime imports branch note (2026-09-09)

**Builtin activation metadata (2026-09-10, fixed locally):** the shared
`register_builtins` helper now preserves each enabled builtin's feature activation
slot, matching pinned Agave `Bank::add_active_builtin_programs`; ungated builtins
retain slot zero. Initialization and private-processor reconstruction use this
helper. The epoch-transition registration already used the native activation-slot
lookup. This closes the metadata gap noted in the
[July audit, L-2](docs/reports/2026-07-15-replay-agave-parity-compat.md#l-2-low-future-rebase-hazard-documented--register_builtins-lacks-agaves-builtin_is_bpf-skip),
which had lacked current tracker ownership. A focused cache regression covers
inactive exclusion, nonzero deployment/effective slots at activation and later
reconstruction, and ungated slot-zero metadata; full local `make gate` passed
(440 replay tests). No transaction-output divergence
was established; this closure is limited to activation metadata.

The operator approved the paired full exports/imports plan:
[Agave runtime imports](docs/design/agave-runtime-imports.md). bm branch
`v0.1-agave-runtime-imports` starts at `eb3e388`; Agave branch
`bm-4.2.1-runtime-exports` starts at `3e516432`. Published export revision is
`f03c7c3521c2fea0ca44507739ad7b1bf0afd374`; bm imports timestamp/slot parameters,
Tower reward points/redemption, rent adjustment, stake dispatch, native VAT and
shared consensus/HSF. Six local consensus copies (2,480 lines) are deleted;
native core and bm use the same runtime implementations without adding core's
validator-service dependencies. Core-BPF checked inputs/synthesis and snapshot
archive admission now also use shared native implementations. Shared sysvar
inheritance/funding and ordered rent transitions are integrated; the latest full
local gate stages passed 822 top-level tests (439 replay). The prior consensus slice's
14 leaf tests moved upstream and nine grouped consumer tests replace their public
coverage; that slice's native tests passed separately. All 75 Agave patch
sources move coherently; no package versions change and the production runtime
dependency enables no dev-context features. Source provenance checks inspect the
selected dependency, not the old cached source.

The reward import adopts native migration-credit marker termination, fixing a
source-level difference in the removed copy; it is not an Alpenglow-support or
historical-incident claim. Fresh/restored plans pass real feature/rent inputs;
CCC payout and checkpoint ownership remain local and tested. Native VAT filtering
adds an O(N) shallow map clone at the existing boundary; no speedup is claimed.
The shared HSF lookup preserves epoch selection, missing-stake behavior and
update order; bm retains pending-epoch deferral, pubkey normalization and its
adapted Tower/progress projection. This is implementation sharing, not closure of
gossip admission or duplicate/dead-bank recovery gaps.

Core-BPF synthesis now uses native Bank's one-lamport rent floor, closing the
zero-rent account funding difference. Snapshot consumption requires supported
version contents, accepts native sparse entries, bounds logical AV/manifest/status
payloads to 512 MiB each before allocation, and rejects duplicate storage slots
without overwriting landed files. **Supported-input restrictions:** native-valid
larger files and overlapping full/incremental storage slots are refused; bm has
not implemented native whole-slot replacement or file-streaming ingestion. The
entry limit is not a global memory bound or tar-extension bound.

**Gossip admission contract (local):** the pinned producer contract now gates
evidence end-to-end — two-distinct-hashes-per-voter-per-slot cap (third hash
dropped pre-tally), per-hash one-shot 52%/2/3 crossings (latch-independent),
root+50,000 future bound on gossip intake, is_new+positive-stake exactly-once
shadow forwarding, and a typed fail-closed `RetainedInvariant` fatal on a second
distinct hash crossing 0.52 for a slot (post-2/3 flips included; three tests
that codified silent survival now assert the pinned fatal). Confirmed-slot
re-observation cannot exhaust the terminal intake quota; the shadow channel is
bounded with counted drops. The cap now also binds the oracle/bank-evidence
paths, matching the pin. Local-gate-only evidence; independent runtime
reproduction (STRAND, restart incidents), dead-bank repair transitions and
performance gates remain open. Evidence:
[first slice](docs/reports/2026-09-09-runtime-imports-first-slice.md),
[reward/stake slice](docs/reports/2026-09-09-runtime-imports-rewards-stakes.md),
[shared consensus](docs/reports/2026-09-09-runtime-imports-consensus.md),
[Core-BPF/archive](docs/reports/2026-09-09-runtime-imports-core-bpf-snapshot.md),
[account-lock/snapshot verification](docs/reports/2026-09-09-account-locks-snapshot-verification.md),
[gossip admission](docs/reports/2026-09-09-gossip-admission-contract.md),
[sysvar/rent/rewards](docs/reports/2026-09-09-sysvar-rent-reward-corrections.md),
[fee/environment and rejection repair](docs/reports/2026-09-09-admission-migration-rejection-repair.md),
[useful-idle cache retention](docs/reports/2026-09-09-useful-idle-cache-retention.md),
[verified compiled rediscovery](docs/reports/2026-09-09-verified-compiled-rediscovery.md),
[native transaction scheduling](docs/reports/2026-09-09-native-transaction-scheduling.md).

**Correctness closures (local):** transaction admission now enforces the pinned
account-lock limit/uniqueness (block-rejecting, pinned first-error order) after
ALT resolution; snapshot bootstrap folds the pinned lattice hash over the final
merged winner image, compares capitalization, and binds the selected
(slot, hash) identity to extracted content on all three inputs (network full,
incremental, local), bailing fail-closed before any store stamp. A tampered
account byte, wrong capitalization, or wrong content under a content-addressed
name now aborts bootstrap instead of surfacing later as replay mismatches.
Independent runtime reproduction (STRAND, restart incidents), dead-bank repair
transitions and performance gates remain open; that slice
needed no Agave change (both APIs were already public at the pin).

**Sysvar/rent/reward corrections (local):** recurring sysvar account fields now
come from the current branch view, not snapshot templates. A sysvar-only store
accounts for wrapping capitalization deltas before staging, without double-counting
reward issuance or fee/migration effects. Every rent transition is staged/funded
in native order, preserving intermediate peak funding even when final rent falls.
EpochRewards close-out with block_revenue_sharing burns actual account excess to
the current rent/one-lamport floor; intermediate updates and feature-off close-out
retain excess. Missing historical commission maps use native fallback; malformed
present accounts still fail. Production-path tests include retained siblings and
clean reopen with unpaid stake rewards and no repeated commissions.

These fixes do not establish complete epoch parity: logical sysvar data is still
branch-cached and Alpenglow stays unsupported. Snapshot reuse verification,
bootstrap cancellation/retry policy and the remaining plan gates are not altered
by this slice. No live throughput or historical incident resolution is claimed.

**Fee governor correction (2026-09-10, local):** the operator's A1 run exited at
2026-09-09T16:33:01Z because snapshot admission required static fees while the
manifest reported current=5000, target=10000, target signatures/slot=20000. BM now
restores the native governor and derives each child from its exact parent's
signature count with the pinned SDK implementation. Nonce execution uses the
parent blockhash's registered fee; freeze registers the child governor fee in
RecentBlockhashes. Ordinary FeeStructure pricing remains distinct. Retained forks,
rollback and clean resume preserve governor state. The mandatory `fee_governor_v1`
checkpoint section includes the current fee (skipped by native governor serde),
signature count and last-blockhash fee; older checkpoints require a fresh snapshot.
Local coverage includes the reported manifest tuple, changing fees on retained
siblings/descendants, real nonce writes and dynamic-fee epoch-boundary restart
equivalence. All local gate stages passed; no host was accessed for this fix and
live bootstrap/replay acceptance remains open.

**Migration and rejection repair (local):** migration now runs against the
native epoch-selected environment before current-environment installation, while
cache merging retains native inherited-current semantics. Independent native Bank
and bm real-ELF fixtures establish the named ten-case loader-v2 migration matrix,
not all migration/preparation histories or whole-bank parity.

Never-frozen protocol rejection now retains validated hashless candidate metadata
and reconciles accepted exact-slot duplicate confirmation with the existing repair
intent/window generation. Successful matching freeze, not completion or a Merkle
claim, satisfies repair. Mandatory tombstones are capped/charged and never silently
evicted; root retirement releases them. Full-cap production rejection fails closed
after rollback. Local-confirmed sibling precedence and shared-prefix retention
remain. Native ancestor sampling/service, required dead-slot evidence headroom,
and full Blockstore/purge recovery are not implemented; the forced-OverCost full
repair lifecycle still lacks a dedicated fixture. These remaining recovery gates
must not be inferred closed from direct-confirmation repair progress.

**A1 remains protected.** The latest original worktree
`prototype-v0.1-fanout/STATUS.md` records A1 resumed on `7525bef` at
**2026-09-09 04:48Z**. We have not live-verified that state. Its uncommitted resume
documentation is operator-owned and has not been copied into this branch. The
04:31Z idle observations below are historical and do not authorize host work.
This local branch session performs no host work, stop, pull, build, restart or
store operation; leave the running A1 leg and original worktree untouched.

**Compiled retention, first performance slice (local):** eligible exact-parent
code propagates across up to eight idle slots, without refreshing access on
propagation. Native retention scores rank optional admission; output indices
remain private and pubkey-sorted. Latest-version close/unloaded/verification,
environment, deployment and ancestry fences are unchanged. Payload/metadata
quotas and global publication runway remain unchanged; temporary selection
metadata is now charged.

Fixed 48-bank workloads reduce alternating-use loads from 24 to 1 and rotating
A/B/C loads from 48 to 3, with identical cold-control account state and bank
hashes. The existing 40-bank quota fixture still reaches durable root 10 at its
unchanged scaled cap. ARM64 no-op timing medians show no speedup, and no x86 JIT
or sustained at-tip gain is claimed. Original before-source was not separately
archived; the report states that benchmark provenance limit. Pinned payloads are
not reclaimable merely by deselection, and longer one-off retention can worsen
quota pressure. Measured live performance remains open.

**Verified compiled rediscovery (local):** a native per-call loader hook computes
an identity from authoritative resolved program/ProgramData bytes and loader
metadata. Only native-issued verified weak receipts can recover code, with exact
environment checks and normal cooperative insertion/visibility still applied.
bm's bounded weak registry discovers only already-charged wrappers; active leases
outlive the private processor, and freeze reuses their original payload charge.
Registry and active tables each cap at 512 records; all discovery metadata fits
inside 1/32 of the existing cache-metadata quota and the unchanged global runway.

The sparse-use fixture with a gap beyond the eight-slot grace loads once versus
five times with discovery disabled, despite five native private-index misses in
both arms. Hashes/accounts agree; source-owner drop races, poisoned abandonment,
quota/count saturation, native input barriers and root-runway regressions pass.
No ARM/x86 JIT speedup or sustained throughput acceptance is inferred. This does
not retain never-admitted payloads, revoke old bank pins, persist code across
restart, or discover deployment-only entries without verified load provenance.
Identity hashing and bounded registry locking add work; resource accounting is
conservative rather than an exact allocator/RSS proof.

**Native transaction scheduling (local):** the copied entry FIFO is replaced by
Agave's transaction scheduler. Original-entry duplicate-message and resolved-key
validation still precede dispatch; same-entry account conflicts are admitted
unconditionally as in this exact pin, removing bm's obsolete feature-off rejection.
A fresh scoped coordinator initializes native tokens once; per-address queues
start with zero blocked capacity and are not shared between coordinators. Workers
commit before returning the same task for descheduling; failures stop dispatch,
join workers and drain/clear native state before candidate restoration.

Ten-task real-SVM tests demonstrate A-dependent progress while an independent
same-entry B completion is held, ordered votes under reverse completion, and
matching serial/parallel accounts, statuses, fees and bank hashes. Program/stake
cache effects before a later same-entry outer failure roll back, and the parent
and sibling remain usable. Task/entry/within-entry failure coordinates are visible
at INFO through explicit WARN fields. Transaction-specific DAG metrics and the
repository dashboard avoid mixing historical entry-granularity series.

No throughput gain is inferred: singleton SVM calls, additional coordinator
spawn/join and metadata work are measured as work, not assumed free. Reservations
are conservative metadata allowances, not RSS/thread-stack limits. Whole-slot ALT
sanitation, bank-boundary shutdown and existing actual-cost error timing remain;
OS spawn/channel failures are source-reviewed but not fault-injected. Independent
same-input native execution and live at-tip/48-hour acceptance remain open.

Current target: publish immutable tested export/import SHA pairs, replace local
protocol copies with shared production Agave functions, then address correctness
and measured throughput under unchanged caps. STRAND, deployment/restart
reproduction, status/commitment growth, late-oracle coverage, pressure liveness,
independent same-input parity, at-tip hold and 48-hour acceptance remain open.

## Current state

### Iteration 3 correction and admission diagnosis (2026-09-10)

**Correction to the opening iteration-2 summary:** the claimed causal speedup,
1.75x execution concurrency, and no_work/high-water root-evidence attribution are
withdrawn. Unequal workload samples and nested elapsed counters do not prove
those claims. The old sample values remain historical observations only.
See the explicit correction in the iteration-1/2 report and
[iteration-3 evidence](docs/reports/2026-09-10-cache-admission-iteration3.md).

Landed candidate adds freeze-boundary admission counts/bytes and a real-SVM
quota-pressure workload under unchanged caps, to distinguish never-admitted
payloads from expiry and metadata/visibility exclusions before changing policy.
No cache speedup is claimed. The selected P1 default and A1 perf-4d22b6a-a1 legs
were clean-stopped on `0a3324f`, gated and resumed on `0d49e39`. Old default A1 ledger is
terminal, closed and excluded; no fresh fallback is selected. 3.333 advancement/s
and all sustained acceptance gates remain open.

### 2026-09-09 04:31Z night wrap: core advances, speed gate still open

Five gate-green commits are pushed: `6476b3f` retained-chain/rejection parity,
`5d9d4c7` active inflation collectors, `debd533` finalized pins/SVM timing,
`4869d4c` exact-parent compiled reuse, `7525bef` optional lifetime cache quotas.
Latest local full gate passed; A1 gated the exact runtime candidate.

**A1 `7525bef` live result:** fresh self-check and approximately 31 min replay,
clean checkpoint `445516609` at 04:24:43Z; **3,833 computed = 3,829 matched + 4 pending**,
zero mismatch/unreconciled/prefetch/flush failure. Thousands of roots advanced
while cache quota refused optional reservations, so the 31-bank warmup wedge did
not recur. Banks/registry 32/32; views 65-97; preimages 13-29 MB. Retained bytes 4.59-6.05 GB
were not globally flat: commitment/status ownership grew. No indefinite-memory
or 48-hour acceptance claim.

**Binding speed gap:** matched 2.048/s versus tip 3.144 slots/s; lag 682 -> 2,590 in
1,742 s. Program-cache work still 54.78% of summed SVM calls (JIT 27.82%, ELF 16.75%)
with 263,294 payload quota refusals. Optional 1 GiB retention controls capacity but
does not retain enough useful compiled state in this workload. Next work is
source-correct useful-code retention/admission or recompilation avoidance under
the same bounded envelope, measured against the recorded counters; do not raise
the global cap or declare the earlier short handler speedup an at-tip pass.

**Safe host handoff, verified 04:30-04:31Z:** P1 idle `6476b3f`, terminal extraction
preserved (377 GiB free); D1 idle `4869d4c`, `core-5d9d4c7-d1` ledger terminal/dirty
(392 GiB free); A1 idle `7525bef`, new clean closed ledger at
`/home/bm/.blockmachine/core-7525bef-a1/ledger`, checkpoint SHA-256
`d6f1263f38301dbabd606238096e5c4b1fa225df685f3878f2624c84997a258f`
(140 GiB free). No checkpoint is selected for another reopen. No cleanup was
executed; approved A1 evidence copies remain. Sahil original PID `198241` healthy,
processed `445520367`/finalized `445520335`, 159 GiB free, unchanged non-strict reference.

Core behavioral parity is NOT complete. Open: sustained speed/memory, independent
same-input Agave execution proof, STRAND payer/rent and oracle-coverage attribution,
greater-lag finalized serving floor, program deployment/restart incident-specific
reproduction, bootstrap cancellation and remaining supervision gaps. The pinned
source audit and negative/differential-style fixtures establish only their named
scope. RPC source-visibility parity remains separate. Evidence and next actions:
[core night report](docs/reports/2026-09-08-core-replayer-night.md).

### 2026-09-09 cache benchmark failure, quota fix and A1 selection

D1 `4869d4c` passed 710 tests but wedged before first root after 31 banks:
optional compiled retention drove total 8.14 GB above high water, then the
one-root-progress valve waited for a root that required another bank. The typed
180 s fatal fired 02:24:48Z. **The `core-5d9d4c7-d1` ledger is now terminal/dirty;
the unchanged old checkpoint hash does NOT authorize reuse.** Full store, logs,
61-transition incomplete capture and 67.7 MB quarantine remain preserved.

Same-bank handler comparison showed 1.87x speedup for warm banks 11-30, but ZERO
new durable roots/oracle matches. This is not sustained throughput acceptance.
The fix bounds all optional cache ownership to 1/8 of global retained limit:
7/64 payload and 1/64 metadata (896/128 MiB at 8 GiB), atomically lifetime-charged
separately from bank state. Unused inherited entries stop propagating; hot exact
parent entries retain shared code/charge. Cold fallback and all global/wedge
limits remain. A 40-bank real-ELF regression saturates quota, retains hot code,
and reaches durable root 10. Source review and full local gate passed 372 replay
tests; live validation pending.

Operator explicitly selected A1 fresh validation WITHOUT CLEANUP, superseding
the conservative 700 GiB starting allowance with measured 530-537 GiB prior-leg
sizing against ~673 GiB available. Preserve all existing stores/evidence; use a
new candidate-qualified root, 64 GiB evidence/shutdown reserve and bounded growth
checks. Recheck actual disk/inodes/idle revision before launch; no fresh leg if
measured headroom no longer fits. Use supported stop during replay on reserve
breach; no forced bootstrap stop, restart loop, failed-store reuse or deletion.
The failed lsof cleanup decision remains unexecuted, not silently waived.

### 2026-09-09 00:40Z: clean diagnostic; compiled-cache bottleneck measured

D1 `debd533` passed 709 tests, reopened the selected checkpoint, added 915 exact
matches and clean-stopped at `445459033` (3,128 computed = 3,125 matched + 3 pending;
zero mismatch/age-out/fault). Finalized RPC tracked supermajority, banks/views/depth
held 32/65/31, preimages fluctuated 15-20 MB rather than approaching the prior 931 MB.
This is a bounded live validation of finalized-pin release, not tip acceptance.

Returned SVM-call timings attribute 54.58% to program cache, including 26.94% JIT,
17.92% ELF loading and 5.03% verification (nested scopes, not additive CPU costs).
Steady memory PSI was about 0.3%, no direct reclaim-counter increase; real major
faults remained 289-334/s. Private-cache reconstruction is now the primary measured
optimization target, rather than a hypothesis or assumed hardware limitation.

The next candidate seeds fresh child-private cache indices from only the exact
frozen parent's compiled entries. It preserves environment/deployment/ancestry
checks, never shares mutable sibling indices, bounds optional retained payloads
and metadata, and falls back to cold loading under pressure. Source review and
full local gate passed (370 replay tests), including different valid ELF upgrades
in same-slot siblings, close/delayed visibility, wrong environments and charge
release. No pin/patch/checkpoint-format change; no live speedup claim yet.

Operator selected ONE 15-30-minute benchmark reopen of the new clean D1 checkpoint
`445459033`, state SHA-256
`33edb6edf4a250371a91346ee16349abc5c7d310206de78c071249a3ebf8b069`, same
`/home/bm/.blockmachine/core-5d9d4c7-d1/ledger`, on the next gate-green cache
candidate with new logs/capture, default caps, no fresh snapshot, then supported
clean stop. Any failure ends the leg; old selections are consumed, not reusable
authorizations. A1 remains blocked; P1 and sahil are unchanged.

### Core night: D1 live result and selected diagnostic reopen

`5d9d4c7` passed the local/D1 full gates (707 tests), fresh snapshot self-check,
and epoch-1031 startup with CCC active. D1 replayed about 31 minutes, then
clean-stopped at `445458117`: **2,212 computed = 2,210 matched + 2 pending**,
zero mismatches, age-outs, prefetch faults or flush failures. Frozen banks/views
stayed 32/66, closing the old view-count ratchet in this leg. Tip hold FAILED:
about 1.19 slots/s versus 3.15 tip cadence; lag grew 3,311 to 6,778. Retained
bytes grew 3.86 to 5.90 GB, including preimages and future gossip. Not acceptance.

Measured handler time consumed 83.36% of wall; root/inter-bank work is at most
16.24%. Entry-conflict critical path explains 86.81% of execute wall. Cold
private-program-cache cost is a hypothesis, not measured attribution yet.
New pinned-SVM timing counters split existing load/JIT/cache/execute scopes;
the direct svm-timings dependency adds only an edge to the already pinned crate.

Source review found finalized serving excluded supermajority == previous applied
root, stranding an old bridge pin while tower advanced. The follow-up fixes exact
previous-root publication, including catch-up without another tower eviction,
with rolling distinct-write/preimage-release tests. Greater finality lag requiring
already-retired historical banks remains a serving-floor parity gap; old valid
bytes are preserved instead of guessing current-root state.

Operator selected ONE diagnostic reopen of the clean D1 checkpoint on the next
gate-green finalized-pin/timing revision, explicitly waiving near-tip prerequisite
for this diagnostic only. Path `/home/bm/.blockmachine/core-5d9d4c7-d1/ledger`,
state SHA-256 `b0034e7d0aa9c55a16e0ef2b0edbe9e7d1fff714155580962888ac078482362a`.
Recheck identity/clean state before opening; new logs/capture, no fresh snapshot,
then at least 128 new matches/timing samples and supported clean stop. No
failed-store reuse, new format, automatic restart or A1 launch is selected.
P1 failed extraction, A1 protected state and sahil reference remain untouched.

### 2026-09-08 core night follow-up (active CCC initialization blocker ported)

`6476b3f` passed full local and P1/D1 Linux gates (705 top-level tests).
P1's fresh canary extracted snapshot `445447490`, epoch 1031, then failed
initialization on the unported inflation commission-collector guard. No replay
or checkpoint/capture was reached. The failed 529-GiB extraction and logs remain
closed and intact at `/home/bm/.blockmachine/core-6476b3f-p1`; P1 now has about
376 GiB free. D1 did not launch the old candidate. A1 cleanup remains blocked.

The follow-up ports pinned Agave CCC accounting rather than bypassing the guard:
distribution-state destination, independently delayed rate, destination collision
burns, post-VAT reload, invalid/overflow burns, incinerator writes and separate
minted/consumed totals. Active stake-reward restoration never repays commissions.
Source review and local tests cover current-versus-historical collector/rate and
actual clean checkpoint/reopen with unpaid stake rewards. Alpenglow guards and
all dependency/checkpoint identities remain unchanged. Runtime validation is pending.

The operator explicitly selected D1 for the next gate-green fresh canary and,
if healthy, verified clean-stop/checkpoint/reopen cycle, without claiming a P1
pass. This avoids deleting failed stores; use a new revision-qualified root.
The [core night report](docs/reports/2026-09-08-core-replayer-night.md) records
the failed canary and collector source/validation evidence. STRAND, oracle
coverage, sustained retention/throughput and independent parity remain open.

### 2026-09-08 core-replayer night (local gate green; host validation pending)

The operator approved executing the parallel core-behavioral-parity plan,
gate-green commit/push, P1 fresh validation, D1 clean checkpoint/reopen, then
A1 soak. The candidate based on `40356b1` fixes the reproduced retained-view
chain: surviving descendants are rebased onto the applied root with exact
account/stake/ancestry state and incremental registry replacement. The production
128-root regression now releases old views with a fixed 32-bank inventory and
31-deep account chain, including limited replacement headroom and historical
reader pins. Complete ancestry no longer falsely returns Unknown after 512 hops.

Pinned Agave block verification rejects outer processing/sanitation failures;
the previous ALT transaction-filtering policy was not block-replay parity.
The candidate removes that filtering, rejects invalid candidates before freeze,
preserves processed instruction-failure/FeesOnly effects, and makes shared
failures dominate candidate rejection and pressure. Bank-qualified rejection
evidence is logged without contaminating another sibling's fatal capture.
Full local `make gate` passed after invalid duplicate-bearing boundary fixtures
were separated into explicit rejection probes. This is local/source-based proof,
not independent Agave runtime acceptance or historical STRAND attribution.

P1/D1 were idle with approximately 907/933 GiB free. A1 is idle with about
673 GiB free; the approved default partial-extraction retirement remains BLOCKED:
evidence was copied and hash-verified, but the separately approved privileged
reference check could not run because `/usr/bin/lsof` is absent. No original
data was deleted and no package was installed. Both terminal stores stay closed.
Sahil's original pinned reference remains healthy and unchanged (epoch 1031,
about 164 GiB free); its journal remains non-strict. Details and evidence:
[core night report](docs/reports/2026-09-08-core-replayer-night.md).

Remaining gates: live default-cap retention/throughput, long-deployment restart,
STRAND/oracle coverage, independent reference outcomes, guarded commission
support, and 48-hour acceptance. Descendant stake reconstruction remains
depth-sensitive and must be measured on mainnet; post-root allocation failures
still fail closed rather than retrying partial durable mutation.

### 2026-09-08 tower-split session (audit fix item 1 executed; fix-forward live)

The operator approved and the split-root architecture landed through five
gate-green revisions (73cc49f, 11c0466, 065709d, b64e4bc, ab39725 — all pushed;
699 local tests, host gates green): durability/retirement apply at the higher of
the cluster supermajority root and the simulated tower's 31-lockout local root
(agave `handle_votable_bank` parity), while the served finalized pin,
cluster-finalized view and Confirmed republish stay supermajority-gated. Full
session evidence:
[tower-split report](docs/reports/2026-09-08-tower-split-roots-and-ratchet.md).

**Live-proven on P1:** the unrooted span collapses to 32 banks at tip
(bm_replay_unrooted_span_slots/frozen_bank_count held 32 through every leg);
applications fire per eviction (+1 slot, path_len 1, tower-authorized,
supermajority tracking 1 behind); Rooted/account updates follow the applied
root; serving follows the supermajority root. The catch-up-lag capacity wall —
last night's binding economics — is gone.

**Ratchet attribution (the remaining tip-hold blocker), by instrumented
stages:** per-owner budget gauges exonerated the preimage capture (0.38 GB at
tip; audit item 2 is NOT the tip-regime holder — scratch_write dominates); the
application-log trajectory showed a perfectly linear +35 MB per application;
live-view/registry counters caught one leaked ObserverForks bank + view per
application — root-caused to the replaced root record's cleared version tag
skipping `mark_dead`, FIXED in `ab39725` (registry now holds flat at 32;
default-cap life extended from ~2 to ~18 minutes). **Residual: exactly +1
FrozenAccountView (~25-35 MB) per application outlives its registry entry** —
writer-anchor holder chain is the suspect; next instrument is a holder-side
probe. Secondary recorded residuals: 4.45 GB of untagged "other"-owner sites,
and the known `pin_current_bank` RetentionExceeded propagation gap.

**Hosts at wrap:** P1 idle on `ab39725` (908 GiB free; six towersplit evidence
sets under /home/bm/fatal-evidence/20260908-towersplit-*; one evidence artifact
lost to an ENOSPC'd copy — the P1 `73cc49f` canary quarantine; lesson recorded:
evidence copy and store removal must be separate verified commands). A1 idle on
`73cc49f` with its dirty canary store preserved in place (674 GiB free). D1
idle on `73cc49f` (934 GiB free; ENOSPC'd bootstrap log preserved; last
night's terminal store body removed after evidence verification). sahil's
reference healthy throughout. Next: the single-view leak fix, then the standard
lanes (P1 default-cap canary -> A1 soak -> D1 cycle).

### 2026-09-08 audit close-out (verbatim Agave comparison + machine wrap)

The requested 1:1 verbatim audit of bm (`377215f`, clean) against the pinned
fork `3e51643` (= upstream v4.2.1 `c4b48df` + the shred::recover export) is
complete: [audit report](docs/reports/2026-09-08-agave-verbatim-replay-audit.md).
**The root stall is root-caused, not vote-processing-bound:** bm releases
retained execution only at cluster-supermajority cadence (vote-account states
in newly frozen banks), so during catch-up the applied root trails the frontier
by the full lag (~2,400 slots) and the whole span must stay charged — while
Agave roots at its local 31-lockout tower's cadence (self-paced, identical for
non-voting observers) and merely keeps supermajority-root ancestors as a
read-side floor. Multiplied by bm's per-(key,anchor) preimage capture and
~8-10 MB/bank selection/state reservations (Agave: deduped written bytes only,
metadata-only squash, async prune/flush), this is the whole capacity wall; the
high-water valve then locks execution to the starved root cadence. The report
also confirms verified-parity for gossip-vote handling, HSF weight sources,
and thresholds, and records the fix direction — top item: split the
retirement/pruning root (ShadowTower cadence) from the served
Finalized/checkpoint root (supermajority cadence). **That item changes the S7
cutover contract and awaits an explicit operator go.**

Machine close-out verified read-only at 12:01-12:05Z (nothing running, nothing
to stop, no store touched; lanes stand as last night: P1 gate/canary, A1 soak,
D1 checkpoint cycle, sahil read-only reference): P1 idle at `ed8c76b` (clean;
**corrects the night-wrap claim of `4827c6a`** — P1 never pulled the last
night rev), 908 GiB free, four fatal-evidence sets intact; A1 idle at
`4827c6a` (clean), 1.2 TiB free, the ancestry-panic terminal store
`night-4827c6a-a1` (533 GiB) preserved in place; D1 idle at `4827c6a` (clean),
403 GiB free, the cycle terminal store `night-4827c6a-d1` (531 GiB) preserved;
sahil reference healthy (processed 445,333,413, epoch 1030; disk at 92% —
watch on future rotations). Terminal stores remain closed; disposition needs a
separate operator decision.


### Night session 2026-09-08 wrap (retention capacity)

Four gate-green fixes landed on `v0.1-observer-cutover` (each full local
`make gate`, pushed): `a6d520b` (high-water deferral + `BM_MAX_RETAINED_BYTES`
+ 180s wedge fatal + release regression), `5bc53e0`/`b203e4a` (root-progress
admission), `ed8c76b` (one root-progress admission per applied-root advance),
`4827c6a` (`BM_MAX_BRANCH_DEPTH`). Every host fatal was the designed typed
fail-closed with quarantine/log evidence preserved under
`/home/bm/fatal-evidence/20260908-*` on the producing host. Full evidence:
[night report](docs/reports/2026-09-08-retention-capacity-night.md).

**Validated live:** catch-up-to-tip (P1 ed8c76b canary reached the live tip
on default caps); root cadence is capacity-bound, not vote-processing-bound
(A1 28-GiB leg held root == frontier throughout); the persistence contract's
first half — `make stop` clean checkpoints (3x D1, 1x A1) — and the reopen
half — 32.6-s resume, live replay, 426 new exact matches zero-mismatch
post-reopen on D1.

**The 30-60-minute tip hold was NOT achieved.** Binding economics: a fresh
bootstrap's catch-up span (~2,400 slots × ~10-15 MB) exceeds any budget that
fits the 62.8-GiB A1 envelope, and throttling below cluster cadence
permanently starves the supermajority root (vote evidence is transient).
The viable path — early-stop checkpoint + reopen (small span; A1 proved it:
root tracking at 14.8-18 GiB) — is blocked by the next blocker.

**New top blocker (restart contract):** the resume-path program-deployment
ancestry panic — `driver.rs:218` strict `ForkAncestry` returned `Unknown`
for a program deployed AFTER the resume point when used 619 slots later
(A1, 02:47:29Z; the fatal consumed the clean checkpoint store). Then, in
order: the per-anchor preimage ratchet (`overlay.rs:848-900`, the largest
reducible span-cost term); `pin_current_bank` RetentionExceeded should defer
like the other arms; SIGINT/SIGTERM are masked during streaming bootstrap;
`make run` hardcodes `--fresh-snapshot` in BM_FLAGS (reopen needs a full
override; an interrupted fresh leg consumes a clean checkpoint in the same
root — per-leg roots mandatory).

**Hosts at wrap:** A1 idle on `4827c6a` (1.2 TiB free; the ancestry-panic
terminal store preserved in place); D1 idle (cycle terminal store preserved);
P1 idle on `4827c6a` (908 GiB free; tip-reach log + quarantine preserved);
sahil untouched (read-only reference throughout). The fast snapshot peer
`EozXzcbmbvspyRnC7ZUfJ3s977Mhb7JxbojzzR1vfW5R @ 185.189.45.78:8899`
(probe 58 MB/s) is recorded in the report for future `--snapshot-peer` pins.

### Latest handoff (2026-09-08 night — night-agent instructions)

The operator selected a big-bang cutover branch — remove the 52% latch, land
the remaining S7 coordinator wiring, fix forward on failures — explicitly
waiving the divergence-window and S6-capture prerequisites for this branch
only. `v0.1-observer-cutover @ 8357d8c` (base `5d03552`) is landed and
pushed: the feed acquires `ObserverRootWriter` before replay, all execution
is retained, roots apply through the writer at supermajority-root cadence
with exact ancestry, and shutdown drains the served confirmed obligation.
The latch, raw vote harvest, `ConfirmedGate`/`Committed`, listener/repair
fork-choice plumbing, gate metrics and dashboard panels are deleted.
[Cutover report](docs/reports/2026-09-08-s7-cutover-latch-removal.md).

**P1 gated the exact tree (full 693-test gate) and ran the first live
cutover canary.** Every new mechanism worked: authority acquired, retained
execution with HSF-consistent selection, exact-hash >2/3 confirmations, and
**152/152 bank hashes reconciled with 151 slots writer-rooted, zero
mismatch**. It then halted typed-fail-closed on `retained account budget
exceeded` (8 GiB cap) — the pre-cutover near-cap fatal at
`lib/replay/src/feed.rs:2080`, which must become high-water deferral now that
retained execution is the only engine and root application drains the
budget. P1-class throughput (1.55 slots/s vs 2.9 tip) cannot close a large
catch-up gap. [Canary report](docs/reports/2026-09-08-s7-cutover-p1-first-canary.md).
The failed store and logs were removed after evidence extraction.

**Host state (all verified 2026-09-08T22:15Z):** P1 idle on the branch,
empty `~/.blockmachine` (914 GiB free). A1's `8ac2764` leg was ended by the
operator; A1 is idle on the branch with `~/.blockmachine` removed (1.8 TiB
free) — the sustained-soak host for this line. D1 was reactivated by the
operator (checkout to this branch; `~/.blockmachine` reduced to empty after
the superseded `headroom-5d03552-d1` root was removed; 944 GiB free) — this
supersedes D1's historical-evidence-only status for this line. Sahil
continues unchanged: healthy pinned reference, near tip, non-strict journal,
not an S6 source.

**Night session plan (in order):**

1. **Fix + regressions (local)**: replace the near-cap fatal in
   `run_speculative_step` with high-water deferral (stop selecting retained
   work near the cap while roots/retirement drain; resume automatically);
   keep a typed fatal only for a sustained true wedge (at cap, no pending
   root evidence, no retirement progress). Settle charge release: shrunken-
   budget repro in the production coordinator test asserting `retained_bytes`
   falls after `apply_root` + retire; fix the release path if it ratchets.
   Verify the payload-sized per-slot reservation (observer.rs:312) matches
   the actual retained footprint. Full `make gate` before any host work.
2. **P1 gate + fresh canary** with bank-capture and driver/observer debug
   logging; pass = near-tip hold with a bounded retained-bytes sawtooth
   (roots must drain it). Catch-up closure is not expected on 12 vCPU.
3. **A1 fresh soak** with capture: the real throughput validation. Targets:
   zero mismatch, applied root tracking, bounded retained bytes, no OOM or
   prefetch fault. A healthy soak may remain running into handoff.
4. **D1 writer-checkpoint cycle**: supported clean stop → writer checkpoint
   → reopen the same store → at least 128 new exact matches → clean stop.
5. **Records**: update STATUS/CHANGELOG and a dated report with results.

Stop conditions: any typed fatal → preserve quarantine + logs, the store
stays closed, fix forward (operator standing call); clean-only reuse;
`make stop` only from the unchanged checkout; no signal escalation.
STRAND remains blocker 1. Open operator decision recorded inline: the
retained cap may be made env-tunable (`BM_MAX_RETAINED_BYTES`, default
unchanged) for the diagnosis/ops surface.

S6 independent capture, oracle coverage, STRAND payer/rent attribution, and
S8 48-hour acceptance remain open; the cutover is an architecture change,
not independent-reference parity.

### Host handoff (2026-09-07 17:50Z — superseded by the night handoff above)

P1's `dd409f6` fresh canary passed its 730-test gate, real snapshot/status
initialization and self-check, then failed after 887 exact matches with required
confirmation evidence at capacity. Its store is terminal/dirty and its valid
1,767-transition bm capture prefix correctly has no `end`. Do not reopen it.
[P1 evidence](docs/reports/2026-09-07-observer-root-p1-canary.md).

The priority failure is reproduced: optional future votes could exhaust the
524,288-entry quota before required frozen-bank evidence arrived. The next
candidate reserves entry and atomic byte headroom without raising either hard
cap or discarding accepted tallies; full local gate passed 735 tests. New
discriminators distinguish entry/soft-byte/hard-byte failures. The saved P1
samples do not uniquely identify its historical capacity branch.
[Fix evidence](docs/reports/2026-09-07-confirmation-headroom.md).

Fresh validation is selected on D1, preserving P1's failed store and A1's running
`8ac2764` leg. For capacity, remove only D1's obsolete clean-closed
`/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/{ledger,snapshots}` after
preserving the `f3240d7` checkpoint/manifest metadata and all logs/artifacts.
Verify the recorded clean checkpoint at `444982387`, no live process and exact
owned paths first. Use a new candidate-qualified fresh run root; neither that
old checkpoint nor P1's failed state is selected for reuse.

The observer-selected root writer, identity-qualified evidence, duplicate-52%
dump/repair lifecycle and bounded frozen-capacity failure are now implemented
and passed the full local gate (730 tests). The root-writer capability is
deliberately not acquired by production main/feed; the latch is still enabled.
The [preparation report](docs/reports/2026-09-07-observer-root-preparation.md)
owns exact scope, review fixes, tests and the remaining S7 coordinator wiring.
The initial P1 validation and follow-on capacity correction are recorded above;
do not replace the running A1 checkout for this local landing.

A1 remains on exact `8ac2764`, pid `3814712`, tmux `bm-a1-cadence-8ac2764`,
using `/home/bm/.blockmachine/prelatch-b331899-a1/ledger`. Its named clean reopen
passed the bounded catch-up/near-tip diagnostic, not sustained acceptance. At
15:29:53Z: `74,700 = 74,594 matched + 98 age-outs + 8 pending`, zero mismatch,
prefetch fault or flush error; lag had grown to 1,499. The
[benchmark report](docs/reports/2026-09-07-ready-replay-a1-benchmark.md) owns
the earlier measured windows and exact stop command. Leave this advancing run
intact pending a specifically selected replacement; never pull/build while live.

P1 is idle on `dd409f6` after its failed fresh canary. D1 is idle on `f3240d7` with the
clean diagnostic checkpoint at `444982387`, not selected for another reopen.
Sahil's minimal pinned reference remains running and passed native health checks
without a new OOM. Authorized retirement of the unused first full archive
reclaimed 119.94 GB; the actual selected full/incremental pair and journal remain
preserved. [Reference evidence](docs/reports/2026-09-07-pinned-observer-night.md).

**S7 has been executed under the 2026-09-08 override; S6/S8 remain open:**
the authority switch is landed code on `v0.1-observer-cutover`, live-exercised
once on P1 (authority, retained execution, confirmations and writer rooting
all worked; see the canary report) but without runtime acceptance — the first
leg halted on the retained-capacity policy defect now owned by the night
session. Complete independent source-transition capture and common
input/window provenance are unproved; oracle coverage and the historical
payer/rent discrepancy remain open. The bounded saturated-state tests prove
typed terminal behavior, not recovery through every indefinite stall. S8's
48-hour post-cutover acceptance has not begun.

### Unattended pre-latch session (2026-09-07)

The following is the session's authorization and chronological decision record.
Completed or superseded operation selections are not instructions to repeat them;
the latest handoff above owns present state.

The operator authorized executing the all-night prerequisite plan, including
previously deferred branch-local RAM epoch/reward execution, snapshot protocol
block identity and status-cache bootstrap/restart state, exact retained execution,
identity/repair, selection, rooted-only durability, commitment-pinned serving,
and independent lossless transition capture. Commit/push and parallel P1, D1,
A1, and sahil use are approved. This supersedes the earlier epoch/bootstrap
deferral, not the requirement for pinned-source behavior and actual evidence.

Necessary destructive cleanup/replacement is authorized for this task after
exact process/path checks and preservation of revisions, logs, failure artifacts,
accounting and data-state classification. Dirty state must never be reopened or
repaired into acceptance evidence. Stop bm from its unchanged checkout before
replacing its executable; no blind signal escalation or OOM/restart loop. Source
changes in unrelated worktrees and credential material remain excluded.

The execution lanes are P1 for Linux gates and isolated pressure/restart tests,
D1 for a fresh canary after handing off its existing capacity-bench run, sahil
for a capture-instrumented reference based on the exact Cargo Agave pin, and A1
for the integrated candidate and matched sustained diagnostic. Sahil's starting
profile uses the pinned `minimal` disk index, small account caches, no voting,
plugins, secondary indexes or history services; this is not an OOM-free claim.
Its new owned run root is `/home/aniket/observer/pre-latch-20260907`; source,
build, ledger, accounts, index, snapshots, Tower, logs and capture are isolated.
The supplied credential-bearing RPC is authorized only as supplemental evidence;
its URL must not be recorded in repository artifacts.

The latch stays enabled until a separate S7 authority-switch decision. S6 must
compare complete, independently produced bank transitions, not RPC polls or
freeze inventories. The integrated local candidate passed the full `make gate`
(688 top-level tests, formatting, all-target check/Clippy and release build).
It implements the previously deferred state and production caller wiring;
local proof is not runtime acceptance. Snapshot/checkpoint inputs are now
mandatory, so deployment requires fresh extraction rather than an old checkpoint.
The [local report](docs/reports/2026-09-07-prelatch-integration.md) owns changes,
review regressions, validation and remaining limits.

P1 and D1 are now idle and prepared for candidate gates/canary. Necessary old
test/canary/bench data was removed after evidence preservation; D1 clean-stopped
at `444968250`. Their exact paths and disposition are in the
[preparation report](docs/reports/2026-09-07-prelatch-host-preparation.md).
Sahil built and launched the exact pin plus a capture-only patch, but remains in
snapshot acquisition. Its resolver journal explicitly does not satisfy strict
S6 capture; source visibility and common-window barriers remain open. The
[reference report](docs/reports/2026-09-07-pinned-observer-night.md) owns its
identity, evidence and limits. A1's dated baseline below has not been rotated by
this session. No S6, S7, or S8 pass is claimed.

Candidate `83f1c93` passed the full 688-test Linux gate on both P1 and D1.
D1's fresh mainnet extraction/status initialization and self-check passed at
`444979922`, but its first-bank replay stalled. The supported stop clean-closed
that seed-only checkpoint. Diagnosis reproduced the spool admission floor being
held above the snapshot root by `fetch_max`; resetting the filter after the
slider joins restores harvest/repair/retained reads, while the window's true
root remains monotone. The fix passed the full local gate (691 tests).
[D1 evidence](docs/reports/2026-09-07-prelatch-d1-canary.md).

For the narrow fix diagnostic, the session explicitly selects D1's complete
clean seed checkpoint in
`/home/bm/.blockmachine/canary-prelatch-83f1c93-d1/ledger`, slot `444979922`,
state SHA-256 `d99a1ec1df4cb778964301f1a7f19a66617a94cedaeb0568655c515d965a020c`,
for one reopen on the next gate-green filter-only fix candidate. Its checkpoint
formats/pins are unchanged; recheck the recorded clean state and exact identity
before opening. This is not general cross-revision reuse or permission to reopen
a future failed leg. A new fatal terminates that diagnostic. A1 rotation remains
held until the startup fix demonstrates actual replay progress.

Fix candidate `f3240d7` passed the unchanged 691-test P1/D1 gates. Its explicitly
selected D1 seed reopen added 2,460 exact matches and demonstrated 701 retained
executions/hash agreements before stop. Final accounting was
`2,466 = 2,460 matched + 6 pending`, zero mismatch/age-out/prefetch/flush error.
The 32-slot root drain clean-closed at `444982387`. The 32-GB diagnostic could
not close its roughly 22k-slot lag and did not pass the 15-minute near-tip gate.
[Resume evidence](docs/reports/2026-09-07-spool-floor-d1-resume.md).

Under the operator's delegated all-host session authority, the next selected
action is an A1 **fresh diagnostic** on exact `f3240d7`, after supported clean
stop of its unchanged `cb2a9e5` leg and a successful host gate. This explicitly
does not claim or inherit a D1 near-tip pass, S6 parity, or 48-hour acceptance.
Use new `/home/bm/.blockmachine/prelatch-f3240d7-a1/{ledger,snapshots,logs,tmp}`
paths and default F1/gossip inputs; preserve the old leg and evidence unless
capacity requires separately recorded necessary cleanup. No old checkpoint
reuse is selected. The startup-floor fix itself is now live-validated; sustained
throughput, coverage and independent capture remain open.

A1's `f3240d7` fresh diagnostic passed its full gate and self-check, then failed
at canonical advancement after 900 replay records: a pending retained candidate
had no metadata and was incorrectly asserted equal to validated canonical
metadata. The process exited 1 without a checkpoint; its store is terminal and
must not reopen. The quarantine artifact is preserved under
`/home/bm/.blockmachine/prelatch-f3240d7-a1/terminal-evidence`.
[A1 evidence](docs/reports/2026-09-07-prelatch-a1-diagnostic.md).
The exact None-versus-Some failure was reproduced; canonical adoption now
validates/hydrates pending metadata while still rejecting genuine parent/hash/
metadata conflicts. The full local gate passed 693 tests.

The next selected A1 leg is fresh on the next gate-green metadata-fix candidate.
To provide capacity while preserving the failed `f3240d7` store, the task now
selects removal of ONLY the obsolete clean-closed `cb2a9e5` run's `ledger` and
`snapshots` children under `/home/bm/.blockmachine/soak-retained-cb2a9e5`, after
preserving logs, checkpoint/manifest metadata and any failure artifacts. The
historical default ledger and the failed candidate are excluded. Verify no live
process, exact owned paths and no nested mounts/symlinks before deletion. Use
a new candidate-qualified run root; do not reuse either old store.

Sahil has now completed minimal-index construction and reached live replay/RPC
without a new OOM; peak observed RSS was 54.32 GiB. It is catching up, not yet a
strict matched reference. The completed selected full/incremental archives and
their hashes are preserved; source-journal visibility limitations remain open.

The fresh `b331899` A1 leg passed 693 tests/self-check and surpassed the earlier
failure length without recurrence. At 09:16Z it had
`4,757 = 4,751 matched + 6 pending`, 1,333 retained executions/hash agreements,
zero observed mismatch/age-out/prefetch/flush error, and continuing roots. It
remains a diagnostic: lag stayed around 600-770 slots instead of closing.
Measured synchronous retained steps consumed 36.12% of one 594-second interval.
[Evidence](docs/reports/2026-09-07-pending-metadata-a1-diagnostic.md).

A narrow pre-latch scheduling adjustment passed the full 694-test local gate:
opportunistic retained execution runs after four four-bank ready batches rather
than each batch. Input polling still yields every four canonical banks; Wait,
retention-pressure and shutdown root work remain independent. The next selected
benchmark is a supported clean stop of A1's unchanged `b331899` run, recording
its resulting exact clean checkpoint, then one reopen of that same
`/home/bm/.blockmachine/prelatch-b331899-a1/ledger` on the gate-green scheduling
candidate. No checkpoint/dependency format changes or failed-state reuse are
authorized by this selection. The new report must record the closed slot/hash
before opening and compare actual catch-up, not infer it from lower work counts.

Cutover audit still finds implementation work beyond removing the latch:
selected observer-branch account/root persistence and matching checkpoint state
must be implemented/tested independently of canonical re-execution; duplicate
52% evidence must drive actual version/progress retirement (not wait for >2/3);
all-bank identity accounting and saturated-frozen retention require explicit
proof. The existing real-vote drain test roots canonical bytes using retained
vote evidence; it does not prove persistence of a winning speculative sibling.
Independent strict capture remains a separate S6 blocker. Do not label S7 a
mere flag deletion while these contracts remain open.

Reference capacity decision under the session's cleanup authority: after
rechecking its unused status, loader provenance, exact inode/link count and open
references, remove only the two names of unused full snapshot `444855671`
listed in the [reference report](docs/reports/2026-09-07-pinned-observer-night.md).
Preserve its SHA manifest/logs and the actual selected full `444955709` and
incremental `444996926`, all active stores and the source journal. If still live,
the exact owned input-preserver process may be ended with one direct SIGTERM
after identity verification, before unlinking; never signal the validator or
its launcher for this cleanup. Record actual reclaimed space and stop on any
path/process discrepancy. This retires only the unused first archive as a future
input, not any active account state or matched-input evidence.

### Historical host handoff (2026-09-06 22:00Z)

**A1 is running `cb2a9e5`** in tmux `bm-a1-soak-cb2a9e5`, pid `1840105`,
from the clean `/home/bm/prototype` checkout. The fresh run root is
`/home/bm/.blockmachine/soak-retained-cb2a9e5`; its log is
`logs/bm-20260906T211104Z.log`. It passed snapshot self-check and the diagnostic
20-minute near-tip window. Latest exact accounting:
`7,107 computed = 7,100 matched + 7 pending`, zero mismatch or age-out; old
pending holes remain. Eighty speculative banks executed, with no observed fatal,
prefetch fault, or flush error. This is not independent-reference or S6/S7/S8
acceptance. Leave the healthy soak running; no automatic stop/restart/watchdog
is installed. **Do not pull, gate, build, or replace A1's checkout while bm runs.**

P1 is idle after its supported clean stop on the same candidate; its isolated
checkpoint is closed and not selected for reuse. P1's tip-hold criterion did not
pass and was explicitly waived only for the A1 diagnostic. The old A1
`canary-30c8027` ledger/snapshots were removed under the separate cleanup decision;
its logs, the historical default ledger, and P1 state remain preserved. The
[A1 report](docs/reports/2026-09-06-retained-bank-a1-diagnostic-soak.md) owns exact
identity, environment, commands, samples, and stop instructions; the
[P1 report](docs/reports/2026-09-06-retained-bank-p1-canary.md) owns its limitation.

### Branches

| Branch | Role | State |
|---|---|---|
| `main` | Current Agave 4.2.1 baseline | Promoted from the accepted `v0.1-cleanup @ c2b3a38` base under an explicit early-promotion override. Runtime candidate `69fca45` clean-resumed the D1 checkpoint, added 238 exact matches, and clean-stopped through the corrected operator path. The local gate is green (300 tests), but the 48-hour and remaining correctness gates are not satisfied. |
| `v0.1-agave-runtime-imports` | Active runtime-sharing and replay-correctness line | Branched from `v0.1-observer-cutover @ eb3e388` under the approved [paired imports/exports plan](docs/design/agave-runtime-imports.md). The [branch note](#runtime-imports-branch-note-2026-09-09) owns scope and validation evidence. As checked locally on 2026-09-10, tip `3fe7450` is 15 commits ahead of that predecessor and is contained in `v0.1-gpa`, but not in `main` or `v0.1-observer-cutover`. Merge/promotion target and timing remain pending an explicit operator decision; local gates and bounded live validation do not constitute promotion acceptance. |
| `v0.1-observer-cutover` | Cutover predecessor of runtime imports | Branched from `v0.1-spec-replay @ 5d03552` under the operator's big-bang decision; `eb3e388` is the runtime-imports base. The 52% latch is removed; the observer root writer is the only production store authority (retained-only execution, writer-rooted durability, obligation-draining shutdown). Historical cutover gates passed locally and on P1 (693 tests); the first live canary validated the mechanics and exposed the retained-capacity policy defect. Later fixes and remaining gates are recorded in the current-state handoffs above. [Cutover report](docs/reports/2026-09-08-s7-cutover-latch-removal.md), [first canary](docs/reports/2026-09-08-s7-cutover-p1-first-canary.md). |
| `v0.1-spec-replay` | Superseded active line (now `v0.1-observer-cutover`) | Extends the fanout implementation at `28e1532`. Phase 0 tooling and the Phase 1 block-identity core landed 2026-09-01 (`4900277`…`c97debd`); the blocker-4 feed-completion fix landed and was accepted on the P1 canary 2026-09-02 (`db3ae38`); cluster commitment parity (`df8a7c4`..`4b7e536`) validated; SIMD-0392 (`21f4570`) crossed live on P1; the oracle layout is version-bumped to v3 at `6b4e5dd`. **Session 6 (2026-09-03, [report](docs/reports/2026-09-03-phase2-slices-and-ancestry-wedge.md)):** the **A1 `1fcef18` Phase-1 soak completed its acceptance window** — 3h24m continuously at tip, 140,864 matched, zero mismatch/drop, clean stop + checkpoint (22:04Z→01:28Z). Five Phase-2/3-prep commits landed gate-green: `9f61f8a` (window multi-take + head-sharing versions: chained-root-verified head assembly, per-version routing, `take_slot_version`), `a8f878c` (exact `ForkAncestry` replacing `SingleForkGraph`), `9e9dc32` (observer-bank groundwork: `SpeculativeScratch` CoW view + live `ObserverForks` registry), `1c7db41` (per-slot block-cost admission from the pinned cost-model crate, evidence mode), `6b8384e` (Tower processing-selection leaves vendored). `a8f878c` shipped a regression: the exact-ancestry edges missed the spool seed and the heal path, so programs deployed inside a resume spool wedged `assign_program` forever — **both the P1 canary and the A1 soak (on `6b8384e`) wedged mid-slot and their SIGINT stops timed out; the wedged processes (P1 pid 1789977, A1 pid 727305) await operator clearing and the stores are dirty at their frontiers (next legs must `--fresh-snapshot`)**; the fix landed at `2ae1b4d` and was then live-validated after the operator cleared both processes and relaunched fresh: each host ran the exact repro shape (fresh snapshot → large spool seed → catch-up through the former wedge region) with ZERO `assign_program` errors, at tip (A1 lag 3 / P1 lag 0), ~7.6-7.8k matched each, zero mismatch/drop. Both hosts now soak `2ae1b4d`. Branch head `2ae1b4d`. **Session 7 (2026-09-03, [report](docs/reports/2026-09-03-phase2-speculative-execution.md))**: the **Phase 2 speculative-execution core landed** — canonical replay over a private CoW scratch promoted to the overlay only after oracle reconciliation (`16f1c2f`), speculative sibling execution over `ObserverForks` with exact snapshot/restore, dead-bank taxonomy, and frozen-hash evidence (`ce6960c`), actual-cost admission with the drop-vs-halt split plus enforced delta-union and branch-depth retention (`e2743f4`), the program-cache reroot at commit (`870a459`), and scratch net-delta deletes + observer/speculative metric catalogs (`b121f9e`). A1 soaks the full stack at tip (checkpoint-resume after its clean 8.5h `2ae1b4d` stop; 99k+ matched, zero mismatch/drop, zero ERROR lines); P1 canaried the scratch core fresh-snapshot (93.5k+ matched, zero mismatch) and rotates to the stack head once its catch-up completes (rotation-order deviation recorded: the speculation path only activates at tip). Close-out: **three incidents recorded** — (1) a NEW resume-leg oracle starvation regression (every checkpoint-resumed leg on tonight's code starves the oracle after a short restored-tally tail; fresh legs reconcile ~100%; no resume rotations until fixed), (2) blocker 3 reproduced deterministically at slot 443969459 on two hosts (both stores terminal, artifacts preserved), (3) A1 tmpfs exhaustion from leaked test stores + a stale 22 GB incident log (cleaned; sweep fix `ebf4c41`). Overnight: A1 soaks `ce6960c` fresh at tip; P1 canaries the line head `ebf4c41` fresh (launched past the fatal slot). Phase 3 groundwork also landed: the shadow HSF selector (`b8ac28c`, evidence-only) and per-era `CostTrackerLimits` (`540a7f1`). **2026-09-03/04 overnight outcome:** both legs halted at the SAME slot `444008486` (A1 after 3h03m at tip, P1 mid-catch-up) — the 3rd/4th deterministic blocker-3 reproductions; the fresh A1 leg also STARVED the oracle (~3h onset, pending 6,903), killing the resume-only theory; both stores terminal, both hosts down; twin artifacts + full findings in the [2026-09-04 report](docs/reports/2026-09-04-alt-view-hole-findings.md). Operator 2026-09-04: blocker-3/view-hole investigation DEFERRED; completing speculative replay is the active line; all hosts authorized (soaks and resumes, resumes evidence-degraded until the starvation fix). **Session 8 continuation ([report](docs/reports/2026-09-04-spec-replay-selection-stack.md)):** the Phase-3 shadow selection stack landed (`8845ff4` + two live-regression fixes `a0bc17a`/`a955412`) — sibling-fed shadow HSF, the ShadowTower votable filter, topology-aware eviction. A1 soaks the completed stack at tip with `shadow_processed_slot` leading the latch frontier (~31 slots) and zero mismatch; P1 down pending faster snapshot peers. |

The operator selected `v0.1-cleanup @ c2b3a38`, rather than `v0.1`, as the
Agave 4.2.1 migration base. On 2026-08-23 the operator explicitly overrode the
remaining acceptance gates and selected the line for promotion. This is recorded
as an override, not as a full gate pass.

The pre-fanout branch refs and their linked worktrees were retired on 2026-08-23.
History already merged into `main` remains reachable there. `v0.1-fanout` is the
immediate predecessor of the active line. The stacked legacy
`wip` and ops history is preserved at
`archive/pre-v0.1-fanout-legacy @ ea2f565`; the final uncommitted frontier notes
were committed and preserved separately at
`archive/wip-frontier-terminal @ 87e9123`. Earlier unmerged references remain at
`archive/wip-mod @ 7354f13` and `archive/wip-wire @ 52b23b8`.

### Runtime candidate

The current line resolves Agave 4.2.1 from recovery fork
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`, which is upstream
`v4.2.1 @ c4b48df` plus the Bank-free `shred::recover` export bm requires.

Commit `a98b8cf` ports Agave's historical 350/300/250/200 ms slot-parameter
archive. `reduce_slot_time_to_350ms` activated at slot `440208000`, with its
epoch-rounded bank-state effect beginning at `440640000`. The port applies that
history to timestamps, inflation, rewards, and PoH parameters and archives the
reduced execution limits. Cost admission remains a P0-3 gap, and shred intake
still uses legacy superset receive caps. Commit `5d8af88` adds bounded ALT fatal
evidence and lifecycle diagnostics.

The 2026-08-31 read-only host sample compared live bm on P1 and A1 with Agave
4.2.1 plus Yellowstone on an external matched 64-GB-class host. P1 bm ran from
clean `22e48a4` with a fresh snapshot and 4-GiB read cache; A1 ran from
`a8f18b4` with an existing Makefile override selecting an 8-GiB cache and
omitting `--fresh-snapshot`. Over 60 seconds P1 continuously direct-reclaimed
page cache (447 major faults/s, 13.5k scanned pages/s) while A1 usually avoided
reclaim (203 major faults/s). Both advanced at cluster cadence in the bounded
window with zero mismatch and prefetch faults; P1 lag moved `0 -> 2`, so the
sample shows reduced memory headroom rather than a captured terminal tip-loss.
See the [comparison report](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).

After that sample, the P1 `22e48a4` run halted fatally at `443139151`
(`replay_fatal=true`, 2026-08-31T11:23:54Z) with the recurrent missing-ALT
error ("Transaction loads an address lookup table account that doesn't exist").
This is a fresh-snapshot reproduction of blocker 3 with the evidence sidecar
landed; the 236 MB quarantine artifact, full run log, and store metadata are
preserved on P1 at `/home/bm/fatal-evidence/20260831-alt-slot443139151/`. On
2026-08-31 the operator decided to clear the terminal store after preservation
and relaunch P1 as a clean soak (`22e48a4`, tmux `bm-soak`,
`bm-20260831T150422Z.log`, `--fresh-snapshot` bootstrap in progress). The same
day, the Phase 0 fixture-capture window (one-hour operator budget) passively
captured raw F1 shred traffic on P1 and shreds+repair+gossip alongside the
healthy A1 `a8f18b4` soak into `/home/bm/phase0-capture/20260831T1450Z/` on
each host (manifests and bm metrics snapshots included; no repo code changed).
This is the deadline-critical Phase 0 asset ahead of the 2026-09-05 Jito
ShredStream shutdown.

The 2026-08-22 through 2026-08-23 D1 run bootstrapped from a fresh snapshot,
passed self-check, and ran exact replay for about 19 hours 46 minutes. A direct
`SIGINT` published a clean checkpoint at slot `441110728`. Candidate `69fca45`
reopened that same store without snapshot acquisition, added 238 exact matches,
and clean-stopped through the corrected `make d1-stop` at slot `441110966`.
Terminal accounting was `194643 computed = 194615 matched + 26 age-outs + 2
pending`, with zero mismatch. The fresh leg's two initial-handoff prefetch faults
and the shortened window were explicitly accepted for early promotion; other
urgent blockers remain open. See the
[override report](docs/reports/2026-08-23-d1-agave-421-clean-resume-override.md).

The 2026-08-21 D1 diagnostic bootstrapped from gossip, passed the bank-hash
self-check, replayed 2,884 slots with 2,884 exact matches and zero mismatches,
and exercised live F1 ingress, repair, ALT lifecycle processing, and the current
slot-time regime. It was stopped at 24.39 GiB RSS because of an erroneous 24 GiB
ceiling; **there is no RSS ceiling**. The stop path interrupted the `bm | tee`
pipeline, prevented checkpoint publication, and left the 528 GiB store dirty.
That store is terminal and must not be reopened or reused. See the
[terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md).

The historical D1 extraction is clean and closed at slot `441110966`; its
disposition is now governed by the ordinary clean-only data-state rules. The
separate dirty D1 store remains terminal. The earlier 2026-08-16 dirty store and
2026-08-19 diagnostic paths were removed.

The historical schema-v10 byte-identity claim — product tree identical to
`fda733e` — held only for the original `v0.1` baseline when it was recorded.
`main @ 1c1bb4a` and the active `v0.1-spec-replay` line have diverged from
`fda733e` by the Agave 4.2.1 migration and subsequent work; byte-identity is
no longer a live property of any current tree. The durable invariant is the
schema-v10 checkpoint contract: one reusable checkpoint is published only
after a clean shutdown; every crash, fatal exit, mismatch, interrupted final
publication, dirty store, or old schema requires a fresh network snapshot.

### Session-11 crash inventory — already fixed (excluded from next work)

The `v0.1-spec-replay` branch crashed repeatedly while landing Phases
3-5; these causes are FIXED and verified live (do not re-investigate):
confirmed-chain lineage false-positives (`fc9c23f`, `825bb86`,
`cf1ef89` — now evidence-only); the write-delta stash OOM (`1b0d797`,
primary) and root-warmup starvation (`0b33be4`); same-pubkey vote
batches tripping the HSF invariant (`d43231e`); the bridge reader's
flush-sender join deadlock (`81fb09f`); the epoch-crossing vote-window
wedge (attributed, self-heals — expected at every boundary). The five
ALT crashes are `STRAND` (blocker 1). Hosts: A1 down (fatal, dirty
store, artifact preserved); P1 down; branch head pushed.

### 2026-09-06 A1 canary rotation

Candidate `30c8027` is committed and pushed. The operator selected A1 directly
instead of P1, approving an isolated fresh canary under
`/home/bm/.blockmachine/canary-30c8027/{ledger,snapshots,logs}`, default F1
ingress and gossip snapshot discovery, and a target of 30 minutes at tip before
the supported clean stop. Existing stores/logs remain untouched by the new run;
no retry of a fatal/interrupted store or signal escalation is authorized.

Inspection corrected the old host-state note: A1 was running `5678e5f` from a
clean detached checkout, at tip but oracle-starved (4,908 matches held constant;
8,192 pending and increasing computed age-outs). The exact running executable
matched the checkout. `make stop` clean-stopped that leg and published a
checkpoint at `444682478` at 02:46:32Z. Its default ledger is preserved,
evidence-degraded, and not selected for reuse. P1 was idle at clean `a0bc17a`;
its default ledger holds an interrupted extraction whose last run exited 137,
with no reusable checkpoint. P1 remains unchanged.

A1's full gate passed on `30c8027`. The fresh candidate launched at 02:55:35Z
in tmux `bm-canary-30c8027`, pid `3106072`, with log
`/home/bm/.blockmachine/canary-30c8027/logs/bm-20260906T025535Z.log`.
The snapshot self-check passed at seed slot `444686609`; by the 03:29Z sample
it was at tip through repair, with exact computed/matched/pending accounting,
no reconciled mismatch, age-out, prefetch fault, or flush error observed.
Direct shred decode was initially zero, but resumed by 03:35Z and continued
climbing at 03:36Z without an agent network/configuration change. The forwarding
gap's cause was not attributed. The operator explicitly selected **Keep Running**;
the leg remains active, with no automatic stop/restart installed. Canary
acceptance and the original at-tip observation target remain open, not passed.
See the [A1 handoff report](docs/reports/2026-09-06-a1-canary-30c8027-handoff.md)
for exact commands, metrics samples, executable identity, and the initial
Cargo-PATH gate retry. Do not pull/build/replace this checkout while bm runs.

The 07:46Z read-only follow-up found the same clean checkout, executable, PID,
and tmux run near tip: **52,660 computed = 52,604 matched + 44 age-outs + 12
computed pending**, zero reconciled mismatch, flush error, or prefetch fault.
Since the 05:58Z sample, computed advanced by 20,422 and matches by 20,399;
17 additional age-outs and six additional pending hashes explain the difference.
Direct decode continued. This is advancing but incomplete oracle coverage,
not acceptance or STRAND attribution. Keep Running remains in effect; no host
mutation or checkpoint reuse occurred. The
[follow-up report](docs/reports/2026-09-06-a1-canary-30c8027-followup.md) owns
the bounded samples and resource/evidence limitations.

**Next agent:** read blockers 1-2 below, the
[local hardening report](docs/reports/2026-09-06-strand-oracle-local-hardening.md),
the session-10 entries in `CHANGELOG.md`, and
[the view-hole findings](docs/reports/2026-09-04-alt-view-hole-findings.md).
The original candidate added scratch lifecycle fencing, account-view fixes, and
real-execution oracle/restart coverage; historical STRAND attribution remains open.
The active host handoff at the top now owns current state; subsequent retained-bank
deployment decisions below supersede the initial rotation. Continue observation
under the clean-only host procedure; terminal stores remain closed unless their
specific disposition was separately approved.
The earlier Phases 4-5/S5 code-complete description applies only to partial
single-chain groundwork, not the full observer-bank contract. The local landing
checkpoint below and the urgent pair block S6, explicit S7 latch-removal
approval, and S8 acceptance.

### Local landing checkpoint (2026-09-06)

The first implementation slice (`e65e56c`), based on `87e46b5` (runtime `30c8027`),
was locally validated and is incorporated into the running `cb2a9e5` candidate.
It closes reproduced shutdown
authorization/flush-barrier failures, corrects the Tower pre-vote threshold
input and its bank-local stake source, preserves same-epoch speculative
stake-cache updates with sparse rollback, and fixes exact-freeze confirmation
ordering/idempotence. Pre-capture stores now refuse replay initialization
instead of failing after execution begins. Strict hash-qualified comparison is
available for declared complete captures; actual production capture remains
unwired. Validation, initial failures, code identity, and limits are in the
[local checkpoint report](docs/reports/2026-09-06-spec-replay-landing-prerequisites.md).

Remaining implementation gates, in addition to STRAND/oracle coverage:

- Retained execution now exists within the current canonical anchor (next entry).
  Executability across anchor advancement still needs an exact historical
  stake-cache baseline or rebase; immutable account reads alone are insufficient.
- Validated version peeks do not close intake/recovery/repair identity and
  duplicate validity. Status-cache insertion ancestry and remaining switch-proof
  input parity are also open.
- Finish commitment-pinned account/context serving and actual bank-transition
  streams. Slot watermarks are not commitment-state parity.
- Remove the confirmed-distance root shortcut, synchronize fresh confirmation
  evidence before root adjudication, apply actual ancestry rather than numeric
  slot ranges, and bound retained branch/confirmation state during root stalls.
- Wire lossless bm/pinned-observer transition capture and close the final
  vendored-source/reference gates. Resolve the epoch-refusal dependency before
  removing the canonical latch path; branch-local epoch artifacts remain deferred
  pending the explicit scope/evidence decision.

The latch, raw-descendant consensus path, runtime oracle source/threshold, and
dependency/checkpoint identities are unchanged. No S6/S7/S8 pass is claimed.
Independent capture and urgent account-view/coverage attribution remain open.

### Retained-bank candidate and deployment decision (2026-09-06)

Candidate `cb2a9e5`, based on `e65e56c`, passed local and host gates and is running
the A1 diagnostic above, not runtime acceptance. It retains actual frozen deltas,
branch state, and sparse cumulative stake-cache images; resolves parents by
protocol block identity; executes primary/sibling descendants through bounded
serial scheduling; and isolates speculative program caches. Sender-free account
pins preserve old views across canonical writes/flushes. Execution is deliberately
limited to the current canonical anchor, same epoch, and inactive rewards; old
execution state retires on canonical advancement rather than inheriting newer
stake-cache values. Capacity pressure defers optional speculation after restoration,
while shared storage faults and invariants remain supervised failures. The
[local report](docs/reports/2026-09-06-retained-bank-local-validation.md) records
the exact patch identity, review fixes, tests, and remaining performance limits.

The operator explicitly approved committing/pushing the next gate-green candidate,
a P1 canary, then the supported clean stop of the old A1 leg and a fresh isolated
A1 sustained soak. This is not latch-removal approval or permission to reuse,
repair, delete, or replace dirty/terminal stores, nor to escalate a stop timeout.
At the 18:30Z preflight P1 was idle at clean `a0bc17a`; its interrupted default
extraction remains untouched. A1 still ran the exact `30c8027` executable near
tip with `174,623 = 174,387 matched + 220 age-outs + 16 pending`, zero reconciled
mismatch/flush error/prefetch fault, and direct ingress. No new candidate was
running at that preflight.

P1's first gate failed under tmpfs exhaustion, reproduced with the exact workspace
binary and explicit `ENOSPC`/128-MiB allocation failures. The unchanged full gate
then passed with disk-backed `TMPDIR` under its isolated canary root; assertions
and concurrency were unchanged and failed fixtures were preserved. Its fresh
`cb2a9e5` leg passed self-check, executed 77 speculative banks, and clean-stopped
at `444875654` (19:53Z), with `5,476 = 5,468 matched + 8 pending`, zero mismatch,
age-out, prefetch fault, or flush error. It did **not** reach the planned
15-minute near-tip window: lag remained about 1,200 slots while preserved tmpfs
data occupied about 15 GiB of host RAM. The clean checkpoint is closed and not
selected for reuse. [P1 report](docs/reports/2026-09-06-retained-bank-p1-canary.md).

After this result, the operator separately selected **Proceed A1 Diagnostic**:
rotate through supported clean stop to a fresh isolated `cb2a9e5` diagnostic soak
on the intended 64-GB host, explicitly without a P1 tip-hold pass. This deviation
does not waive runtime/parity acceptance gates, authorize old-state cleanup/reuse,
or permit signal escalation. A1 rotation is now authorized subject to clean
executable identity, successful old-leg stop, and the candidate's full host gate.

The old A1 `30c8027` stop then failed: its vote listener exited before root drain,
the applied root stayed 35 slots behind the frontier for 840 seconds, and bm
exited 1 at 20:28Z. No process survived, but that leg's store became terminal/dirty
without a checkpoint. Final accounting was `194,200 = 193,940 matched + 246
age-outs + 14 pending`, zero reconciled mismatch. The candidate's listener
lifetime fix was not running on that old leg. Rotation halted without a pull,
build, or launch; [rotation report](docs/reports/2026-09-06-retained-bank-a1-diagnostic-soak.md).

The operator then explicitly confirmed **Cleanup And Fresh**: after no-process
and path verification and preservation of logs/any fatal artifacts, remove only
`/home/bm/.blockmachine/canary-30c8027/ledger` and its sibling `snapshots`
directory. Preserve the rest of that run root, the historical default ledger,
and all P1 state. Pull/gate exact `cb2a9e5`, then launch a separate fresh
`/home/bm/.blockmachine/soak-retained-cb2a9e5` leg with disk-backed `TMPDIR`,
default F1 ingress and gossip discovery. Identity mismatch, gate failure, or a
new fatal stops the flow; no signal escalation or reuse of failed state.

That cleanup completed at 21:06Z after evidence/path checks; only the two approved
directories were removed. A1's disk-backed full gate passed 570 tests and the
release build. The new fresh leg launched at 21:11:04Z, passed self-check at
`444893887`, and met its A1 diagnostic observation target. Exact deployment and
running handoff evidence is in the active host entry and A1 report above.

## Targets to meet

1. Replay current mainnet from a fresh snapshot on the native Agave 4.2.1 path
   with native confirmation/duplicate handling, progressing published Banks and
   roots, and no fatal, mandatory-channel or storage failure.
2. Clear or deterministically contain the observed blockers that can fail an
   unattended acceptance run.
3. Run advancing native replay for 48 uninterrupted hours; record the exact
   starting revision, root, publication state and input window. Native confirmation
   is not independent executed-vote hash-verification coverage.
4. Cleanly stop after 48 hours, publish a reusable checkpoint, reopen the same
   compatible clean store, execute at least 128 new native slots within two hours, and
   cleanly stop again.
5. Decide promotion only after the runtime acceptance evidence is complete.

The operator's 2026-09-15 native-checks decision replaces the oracle-specific
measurement contract, not the sustained-run requirement. Historical 2026-08-23
promotion/reopen results apply to that older engine and do not satisfy these
native runtime targets. The product-direction section owns machine/bootstrap
targets and the remaining readiness-workload definition.

## Blockers (urgent)

Current native acceptance work is Linux executable validation, real network
bootstrap/restart evidence, sustained catch-up and whole-process memory with
serving load. Execution-failure recovery remains deliberately fail-closed; it is
not native ReplayStage dead-bank recovery. Exact notification arrival ordering
across competing confirmations also needs independent runtime evidence.

### Historical incident register before native cutover

The entries below preserve prior engine failures and evidence. They do not
authorize rebuilding the deleted scratch/overlay/oracle engine. Their live
observations remain relevant regression context, not proof of a native fix.

1. [ ] **`STRAND` — the account-view-loss / scratch-stranding family;
    NEXT URGENT, ahead of all remaining parity steps.** Five live crashes,
    three variants. The exact losing boundary and a common causal fix remain
    unproven; scratch handoff is a leading investigation, not the only path.
    - Variant A, table CREATE lost ("loads an address table account that
      doesn't exist"): 444008486, 444225584, 444290923, 444383707.
    - Variant B, wallet birth-write lost (payer absent downstream):
      the 444428522 chain → 444429861.
    - Variant C, table EXTEND lost → stale-short copy → "lookup uses an
      invalid index": 444595964 (bm's reported copy had 20 addresses;
      the original 27-address chain claim is not supported by newly recovered
      RPC history: create/extend 20 at 444595924, extend six at 444595926,
      then deactivate at 444595992; no historical account image is implied).
      Successful extend signature:
      `3cG7AtoHFMoiPNCEXbDd18naZY4Ef6WTdRS4PwT77dUyohxv1Sk4j9ky9mgB7RJZXtzC4kgrevhzj8DX3PAmN9fe`;
      the preserved bm log explicitly records that exact extension as executed
      with `InsufficientFundsForRent { account_index: 0 }`, not as a successful
      extension write subsequently stranded. The immediate unresolved boundary
      is the payer/rent view. The reported failing consumer's success is also
      supported by the recovered finalized history. Artifact remains on A1 at
      `ledger/extracted/fatal-evidence-slot-444595963.txt`; exact paths and bounded
      source hashes are in the [evidence report](docs/reports/2026-09-07-strand-reference-evidence.md).
    - Session 10 reported **1,629 writes without traced commits per leg**,
      in bursts, and an on-time stage at 444428522 absent from the traced
      promotion while 59 sibling keys committed. The birth-slot fence
      (`85ca7de`) did not fire on that leg. These raw host logs were not
      revalidated during the 2026-09-06 local work. Missing trace lines can
      reflect bounded-ring eviction or intentional speculative discard;
      absence without a tombstone also permits a later committed deletion
      of a delta-only account. Do not infer pre-commit loss from either alone.
    - Hardening is gate-green and in its initial A1 canary, not live-accepted.
      Raw hash-input keys/values are checked against an immutable scratch
      before freeze; late/missing/double promotion is fenced; zero-lamport scratch reads
      and ALT fallback cannot resurrect accounts; speculative publication
      deltas are isolated; a reproduced stale-cache refill race is fixed.
      None is yet attributed to a preserved live incident.
    - Next-agent plan: (1) recover the 444595964 extend tx (table
      `y9h6AfR9x6nNVUKCsnDNt9qyU7ua5NZeDs6GqgLis3N` history → the extend
      in 444595924-964 → bm log: executed-and-stranded vs
      never-executed), using an approved historical evidence source;
      (2) canary the candidate and measure cache/freeze overhead;
      (3) continue through pending/seal/flush, later overwrites/deletes,
      or the funding ancestry if the new scratch fence stays quiet;
      (4) validate fresh and explicitly selected clean-resume legs on A1.
2. [ ] **`RESUME-STARVE` — oracle starvation (the cover; NEXT URGENT,
    investigate with STRAND).** Initially observed after resume, but also
    reproduced on fresh legs in the September 4 evidence. A bad restored
    tally is not established. The local real-vote/multi-generation fixture
    preserves partial tallies, matches, account bytes, and hash continuity.
    A separate actual-SVM test demonstrates a detection blind spot:
    `SlotHashMismatch` rejects an otherwise funded/authorized vote, so its
    attestation never reaches the success-only oracle. Missing payers are
    a distinct tested failure. New execution and oracle-intake diagnostics
    distinguish these paths without changing the evidence source or threshold.
    Revalidate the session-10 fixed-`oldest_unreconciled` claim from timestamped
    logs: current code ages computed hashes out after an 8,192-slot-number
    retention span. `vote_scan_ms` measures successful-vote parsing, not
    restoration/tally scanning. Both live attribution and reliable coverage
    remain open; zero mismatch with starving matches is not acceptance.
3. [x] **Fix operator stop and checkpoint publication.** `make d1-stop` now
   identifies the exact run binary, signals bm directly, waits without forced
   escalation, verifies exit zero, and checks the reusable checkpoint. The
   2026-08-23 resumed D1 leg passed this supported path.
4. [x] **Finish live validation of historical slot parameters.** The 2026-08-22
   fresh run exact-matched through the active current-mainnet regime, and the
   2026-08-23 same-store resume added 238 exact matches before a second clean
   stop. The 48-hour acceptance duration remains explicitly waived, not passed.
5. [ ] **Classify and fix the bm-side account-view hole behind the
   missing/inactive-ALT fatal — MERGED INTO `STRAND` (blocker 1 above).**
   The five reproductions are the scratch-stranding family; the anatomy,
   captured facts, and the next-agent plan live in blocker 1. ALT
   per-tx-failure containment landed 2026-09-05: the two ALT-resolution
   errors no longer kill legs per-tx (agave check-stage semantics; the
   bank-hash mismatch on cluster-executed drops stays the fatal
   detector).
6. [x] **Diagnose the zero-subtree-stake confirmation stall.** Root-caused,
    fixed (`db3ae38`), and accepted on the P1 canary 2026-09-02
    ([fix-acceptance report](docs/reports/2026-09-02-blocker4-fix-p1-canary-acceptance.md)):
    single-shot completions evicted at the old 8,192-slot feed-map cap lost
    fork-choice edges permanently; the frontier later dead-ended at the hole
    while the window held every slot complete. The map now mirrors the
    window span (1<<19) and the harvest pass re-links in-window holes from
    window state. The canary reproduced the burst conditions live — two
    transient post-tip lag excursions self-healed (14,350 heals, zero
    drops, zero mismatch, no wedge) through 4h44m+ at tip.
7. [ ] **Prove the target memory envelope under stalls and shorter slots.**
   Bound protected Zone-H and future observer-bank memory during an indefinite
   confirmation/root stall, preserve read-cache headroom, and prove recovery
   without OOM, prefetch faults, block starvation, or sustained reclaim-driven
   tip loss. The product-direction section owns the machine target; configured
   allocation budgets are not a hard RSS ceiling.
8. [ ] **Close block/FEC identity for the observed invalid-entry fatal.** Carry
   canonical block/Merkle/FEC identity through receive, recovery, completion,
   repair, fork choice, and take, and reject conflicts deterministically.
9. [x] **Observe usable direct ingress for later runs.** F1 remains the
    operator-selected post-shutdown source. The A1 `30c8027` canary initially
    received no directly decoded shreds and reached tip through repair; direct
    decode then rose from 199,452 to 331,813 between 03:35:19Z and 03:36:58Z.
    The initial delivery gap and restoration cause are unclassified; no F1
    administration, endpoint change, or firewall application was performed.
    The operator selected Keep Running. The handoff report records both the
    gap and recovery; these samples prove renewed direct flow, not sustained
    ingress/canary acceptance or independent attribution of the sender.

## Known problems

### 2026-09-05 epoch-1029 crossing lag episode (attributed, self-healed)

The A1 `85ca7de` leg's exact-match tip lagged the cluster by ~21k slots
around the epoch boundary (444,528,000, 1028→1029): the boundary
crossing slowed replay, the frontier fell >128 slots behind the tip, and
the gossip vote window gate (`HARVEST_WINDOW`) dropped the ENTIRE live
vote stream (~1,020 votes/s, all out-of-window) — latch confirmation
degraded to the block-harvest only while the frontier closed at ~1.4
slots/s net, re-entering the window in ~7 minutes; votes, the
supermajority root, and the applied root then caught up (zero mismatch;
`bm_bank_slot` mid-episode was the 20k-slot flush batch draining, not a
freeze). Attribution: the epoch-boundary replay cost trips the +128
window wedge — benign at lag <128, a confirmation-degradation trap above
it (recovered both here and in the prior canary excursions). The
acceptance soak WILL cross boundaries (~2.5-day cadence) and should
expect this signature; the oracle kept reconciling on this FRESH leg
(the starvation cover is the resume-path bug).

The gap IDs retain their historical evidence. The native-cutover entry and
current targets above supersede old-engine implementation and oracle gates.

| ID | Status | Problem |
|---|---|---|
| P0-1 | Retired contract | Operator selected native checks and removed BM's executed-vote oracle and pending-state persistence. Historical age-outs are not reclassified as matches; native confirmation does not prove equivalent verification coverage. |
| P0-2 | Closed on `v0.1-observer-cutover` (unvalidated) | The S7 cutover deleted the subtree latch and the raw descendant vote harvest: unverified descendant votes no longer carry stake, and verified gossip feeds only exact-hash confirmation and switch evidence. Runtime validation pending. The feed-completion stall fix remains accepted (blocker 6). |
| P0-3 | Partial | Exact-bank status insertion ancestry and invalid-bank rejection are implemented. Estimated costs remain diagnostic; actual admission and scheduling require full independent parity evidence. Current proof and remaining scope are in the core-night handoff above. |
| P0-4 | Guarded | Only a successfully published clean-shutdown checkpoint is reusable. Crash, fatal, OOM, interrupted publication, or dirty state requires a fresh snapshot. The corrected stop wrapper passed live checkpoint publication. |
| P0-5 | Partial | Native decode/restore and BM actual-image verification bind the selected snapshot identity to account contents in finite tests. Peer/discovery trust, current-mainnet acquisition, bootstrap timing and independent runtime acceptance remain open. |
| P0-6 | Partial | Supported Tower-era transitions are implemented or guarded, but a live generated/restored `1007 -> 1008` transition and clean reopen remain unproved. |
| P0-7 | Partial | The poisoned-boundary strand is fixed on `v0.1-spec-replay` (`c97debd`): a conflicting version that completes over a stalled primary is promoted, so a short/poisoned `last_index` can no longer strand the slot. Head-sharing later-set versions stay retained-but-incomplete until Phase 2; the slice is not yet soaked. |
| P0-8 | Fixed | Destructive shred cleanup is confined to an owned, protected window child. |
| P0-9 | Partial | Major fatal/feed/flush paths are supervised, but not every mandatory receiver, prefilter, sigverify, decode, feed, tip, vote-listener, repair, and flush worker reports typed termination. |
| P0-10 | Native frozen-duplicate path locally validated | Exact BankId/hash/window versions and production native duplicate decisions drive retirement/repair/replay, with old-reader and descendant fixtures. Failed execution still terminates rather than entering dead-bank/ancestor-hash recovery; live acceptance remains open. |
| ALT | Open | Missing-table/invalid-index resolution is contained per transaction; the spurious account-view hole remains blocker 1. Local scratch/read-cache fixes and stronger evidence are not yet live-attributed or accepted. |
| ORACLE-STARVATION | Historical; contract retired | Prior reproduced starvation remains evidence for its named engine. The executed-vote oracle is removed by operator decision; native confirmation metrics must not be presented as its coverage or a causal fix. |
| SLOT-TIME | Validated | Historical 350/300/250/200 ms behavior exact-matched current mainnet across a sustained fresh run and same-store restart. |
| STOP | Fixed | The supported D1 stop wrapper signals bm directly and verified exit-zero checkpoint publication on the 2026-08-23 resumed leg. |
| SIMD-0392 | Fixed | The partitioned-reward delegation adjustment is ported end to end (`21f4570`): calculation-time `delegation_may_need_adjustment` emission (incl. missing-vote adjustment-only items), distribution-time cap against current lamports with immediate deactivation, restore-path parity, and integrated boundary/restart coverage. Epoch 1027 (`443664000`) crossed in the fixture and live on P1 — checkpoint resume through the boundary with 1,151,634 reward items over 375 partitions, zero mismatch/drop through the full distribution; the run continues past the boundary. |
| COMMISSION | Implemented, partial validation | Pinned CCC accounting ported in `5d9d4c7` after observed epoch 1031 startup refusal. Fresh startup/replay and local active-reward clean reopen passed; independent reward-boundary runtime evidence remains open. See core-night handoff. |
| SHRED-CAPS | Implemented, partial validation | Historical root-derived admission caps are published at bootstrap/root maintenance; signed boundary/recovery fixtures exist. Full independent intake/recovery corpus parity remains open. |
| MEMORY | Open | The product-direction section owns the current machine target. Historical 32-GB P1 paging/lag remains evidence ([sample](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md)), not a reason to substitute a larger product target. Whole-machine memory with bootstrap, native caches, retained views, spooling and serving load remains unproved; see blocker 7. Host roles remain governed by host policy. |
| INGRESS | Flowing (F1 selected) | Direct decode resumed during the 2026-09-06 A1 canary after an initial repair-only interval. Blocker 9 and the A1 handoff report own the bounded evidence and remaining attribution/continuity limits. |

The authoritative baseline definitions for P0-1 through P0-10 remain in the
[implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md).

## Target milestones

### v0.1 baseline integrity

- [x] Runtime product tree matches historical `fda733e` (original `v0.1`
  baseline at the time; no longer a live property of any current tree — see
  Runtime candidate).
- [x] Schema-v10 targeted tests cover deterministic N -> N+1 -> restart -> N+2.

### Agave 4.2.1 migration

- [x] Branch from the accepted `v0.1-cleanup @ c2b3a38` base.
- [x] Pin the minimal Agave 4.2.1 recovery fork.
- [x] Port historical slot-time parameters and add boundary/restart coverage.
- [x] Add ALT fatal evidence and lifecycle diagnostics.
- [x] Bootstrap and obtain current-mainnet exact matches on D1.
- [x] Complete a sustained current-mainnet evidence window without an artificial
  resource stop; promotion used an explicit duration override before 48 hours.

### Runtime acceptance

- [ ] Clear or deterministically contain the urgent correctness blockers.
- [x] Locally validate native startup, joined shutdown, checkpoint/reopen and
  incompatible-store refusal; full local gate passes.
- [ ] Validate native network bootstrap and advancing publications/roots on Linux.
- [ ] Sustain replay without fatal, mandatory-channel or storage failure.
- [ ] Run for 48 uninterrupted hours under the native-checks contract.
- [ ] Cleanly stop, reopen, execute at least 128 new native slots within two
  hours, and cleanly stop again.
- [ ] Review native runtime evidence before promotion.

P1 and D1 are the test and non-soak diagnostic hosts. A1 is the sustained-soak
and acceptance host. Historical D1 passes above remain evidence for their named
revisions.

### Follow-on work

- [x] Add `--snapshot-peer` and `--snapshot-peer-only` support.
- [x] Validate pinned-peer discovery and transfer against A1 before it became
  unavailable.
- [x] Wire the bridge/plugin serving surface (2026-08-30 operator decision,
  executing despite open core-replay blockers): slot-lifecycle streaming (at
  wiring time: `ConfirmedGate` = bm's 52% gate, `processed == finalized` on
  the single irreversible commit — superseded for `confirmed`/`finalized` by
  the 2026-09-02 cluster commitments, next item), unary view queries, and
  flush-lagged committed-account reads over `--rpc-bind`/`--stream-bind`
  (opt-in, loopback defaults).
- [x] Resolve `confirmed`/`finalized` to the cluster commitments (2026-09-02,
  `df8a7c4`/`2d2e1c6`): RPC and stream unary queries read the exact-hash
  >2/3 cluster-confirmed tip and the supermajority-root tip; slot streams map
  both the transitional `ConfirmedGate` and the new cluster `Confirmed` events
  to `SLOT_CONFIRMED`. `processed` still names bm's committed frontier until
  observer-bank Tower selection (design Phase 3), and the 52% `ConfirmedGate`
  remains a separate transitional phase
  ([report](docs/reports/2026-09-02-cluster-commitments-landed.md)).
- [x] Wire account subscriptions over the stream plugin (2026-08-31): the
  driver stashes each committed slot's net changed write-set at freeze (the
  same net delta the accounts-lt-hash fold computes; byte-unchanged accounts
  excluded), the feed publishes it to a dedicated bounded accounts hub at
  commit cadence, and `geyser.Geyser` account filters (pubkey/owner/memcmp/
  datasize/lamports) are served from it. Documented deviations: net per-slot
  updates (not per-transaction), no `txn_signature`, a bridge-assigned global
  monotone `write_version`, `is_startup: false`, and sysvar/reward writes
  included. Tx/block/entry subscriptions and deshred/replay-info streams
  remain refused — bm has no retention source for them.
- [ ] Review the tentative
  [Agave observer-bank parity design](docs/design/agave-observer-bank-parity.md),
  revised 2026-08-31 after a three-agent audit (bm-code, pinned-Agave, and
  adversarial). It proposes removing bm's custom 52% replay gate, keeping
  processed forks in RAM, reproducing Agave's HSF+Tower `processed` and
  exact-hash >2/3 `confirmed` banks, a rooted-only durable delta with a RAM
  confirmed chain (no optimistic durable commit), block-identity work
  sequenced first on the current runtime, slot-keyed confirmed visibility
  matching pinned Agave, and failing terminal on a later root violation. The
  audit cleared the Agave citations, thresholds, and Phase 0 profile
  viability; the recorded operator decisions and open review gates
  (post-09-05 ingress, drop-vs-halt taxonomy, retention caps, subscription
  cadence, vendored cut) live in the design document. On 2026-08-31 the
  operator authorized Phase 0 execution. On 2026-09-02 the operator
  accepted review gates 3-5 as designed (drop-vs-halt taxonomy per the
  design; retention caps 8,192 banks / 512 branch depth / 8 GiB
  delta-union with a 15-minute shutdown drain timeout, tunable on A1
  evidence; subscriptions stay root-cadence) and authorized the
  observer-bank runtime phases 2-6 with: P1 canary then A1 rotation per
  accepted landing, one-shot (big-bang) removal of the 52% latch when
  Phase 3 completes, and full P1/A1/sahil host authorization for this
  work. The sahil pinned-observer reference was restarted fresh by the
  operator 2026-09-02 (leg-5, `./run-agave.sh`, Agave's own
  `--accounts-index-limit 25GB`; no cgroup caps — on a repeat OOM the
  fallback is clearing page cache and restarting the script). Open gates:
  Phase 0 acceptance (strict pinned-observer matched window), post-09-05
  ingress source (blocker 7), and the vendored source cut (gate 6, from
  per-module compile-level dependency analysis). Current bridge,
  fork-choice, persistence, and acceptance behavior is unchanged until
  the Phase 2-6 landings.
- [x] Execute Phase 0 of the
  [Agave observer-bank parity design](docs/design/agave-observer-bank-parity.md)
  (2026-08-31 operator decision): validate the
  deterministic zero-stake no-voting observer profile in pinned Agave
  `3e51643` (fresh Tower file per leg, empirical propagation check), capture
  sibling/duplicate/fork fixtures before the 2026-09-05 Jito ShredStream
  shutdown or from a named post-deadline ingress source, and stand up the
  two-tier differential oracle (algorithm-exact vendored-module tests plus
  shared fixtures; node-tier transition-exact comparison). Progress
  2026-08-31: raw captures on P1 and A1 (manifests and carve summaries
  under `/home/bm/phase0-capture/20260831T1450Z/`; [session
  report](docs/reports/2026-08-31-phase0-capture-and-harness.md)), the A1
  corpus decoded, the algorithm tier (`lib/parity`) green, and the
  observer profile's leader-schedule absence plus tower non-persistence
  proven ([profile
  report](docs/reports/2026-08-31-observer-profile-validation.md)).
  Progress 2026-09-01 ([completion
  report](docs/reports/2026-09-01-phase0-classification-and-node-tier.md)):
  the A1 corpus is direction- and variant-aware classified
  (`decoded-classified/`) — **zero data-shred identities with more than
  one chained merkle root** (every digest conflict is same-block transport
  re-serialization; the only genuine duplicate-slot evidence is the
  cluster's own 447k DuplicateShred proofs over 36 slots), the true
  inbound vote corpus is 2.38M records (the 12.6M reading was mostly A1's
  own outbound echoes), and the capture exposed **F1 delivering A1's feed
  to the gossip port** with `bm_decode_inserted_total=0` — that soak
  replayed entirely off repair (the F1 destination was corrected the same
  day; see the INGRESS row). Leg-3 was stopped by operator decision and
  leg-4 (Yellowstone removed) **OOM-died at the same ~91% of
  accounts-index generation — kernel `oom_kill 2` recorded, cgroup limits
  ruled out — so a fresh-snapshot observer restart does not fit a 64-GB
  host**; the strict pinned-observer matched window is blocked on an
  operator host decision. A 33-minute matched window against the public
  mainnet RPC validated the node-tier harness end to end: bm replayed
  every reference-observed slot, 6,327 transitions with zero
  discontinuities, gate lag median 7 slots (3-19). Execution is complete
  (harness, fixtures, classification, node-tier validation against the public
  reference); Phase 0 acceptance remains operator review gate 1, with the
  strict pinned-observer matched window blocked by the sahil-class
  fresh-snapshot OOM above.
- [ ] Execute Phase 1 (block identity and multi-version survival) on the
    current 52%-gate runtime (2026-08-31 sequencing decision). Core landed
    2026-09-01 at `c97debd`: per-FEC-set merkle-root identity through
    parse/window/completion, bounded sibling retention replacing the
    first-wins drop (data and coding), stalled-primary promotion (P0-7
    core), and the root-aware feed policy (sibling evidence instead of the
    ambiguous-parent fatal; one-version-two-parents corruption still
    halts). Blocker-4 feed-completion fix landed and canary-accepted at
    `db3ae38` (2026-09-02). 2026-09-02/03 remainder landings: repair
    exclusion moved off the 52% latch onto duplicate-confirmed popularity
    evidence (live `stake_voted_subtree >= DUPLICATE_THRESHOLD`), sibling
    versions gained their own per-set Reed-Solomon recovery (a holed
    conflicting version completes from its own coding and can rescue a
    stalled primary), `tower_vote_state` vendored verbatim, and
    `cost_tracker` resolved as direct pinned-crate consumption.
    Recorded remainder: HSF-coupled duplicate/dead-bank evidence and
    repair-selection identity (with the Phase 3 vendored-HSF runtime
    state). Session 6 (2026-09-03) closed the rest of the recorded
    remainder: head-sharing later-set versions landed (`9f61f8a`), and
    the A1 soak acceptance window completed on `1fcef18` (3h24m at tip,
    140,864 matched, zero mismatch/drop, clean stop + checkpoint;
    [report](docs/reports/2026-09-03-phase2-slices-and-ancestry-wedge.md)).
    The Phase-2 line then opened: `a8f878c` (exact ancestry),
    `9e9dc32` (observer groundwork), `1c7db41` (cost admission),
    `6b8384e` (Tower leaves) — and the ancestry regression wedged both
    host runs mid-slot (fix `2ae1b4d` live-validated on both hosts after
    operator-cleared fresh relaunches — zero `assign_program` errors, at
    tip, zero mismatch through the former wedge region). sahil leg-5
    (minimal index): operator-restarted
    via `./run-agave.sh`; the validator survived past the prior OOM band
    (2h30m+, ~39 GB RSS at last check) — strict pinned-observer matched
    window still pending a surviving, RPC-up bootstrap.
- [x] **Complete speculative replay (shadow scope, operator 2026-09-04).**
    Landed: canonical scratch execution, speculative sibling execution
    with the dead-bank taxonomy, sibling-fed shadow HSF, the ShadowTower
    votable filter (`shadow_processed_slot` leads the latch frontier on
    live A1 evidence), topology-aware eviction, and the full metric
    catalog (`b121f9e`..`a955412`, session-7/8 reports). Recorded next:
    the design's Phases 4-5 over observer banks (RAM confirmed chain,
    pending-root evidence, root application, shutdown drain) precede any
    publication; the one-shot 52%-latch removal executes only on
    explicit operator go with divergence evidence (design gate).
    Deferred with rationale: status-cache insertion ancestry, branch-
    local epoch artifacts, switch-proof assembly, threshold RESET parity.
- [ ] **Land Agave `processed`/`confirmed` parity and the acceptance soak**
    (operator plan 2026-09-04, session 9 — the recorded sequence for the
    remaining observer-bank work): S1 switch-proof assembly + threshold
    parity (landed `d529d7f`: vendored `UnfrozenGossipVerifiedVoteHashes`
    + the re-homed `SwitchForkDecision` assembly; gossip votes feed the
    shadow's latest-votes, never subtree weights; shallow 4/5-depth
    threshold failures demoted to log-only; no ancestry descent) → S2
    Phase 4 freeze-keyed confirmed visibility + the RAM confirmed chain +
    pending-root evidence + violation fatal (landed `cc882fe`:
    `note_frozen` publishes pending crossings when ANY bm bank freezes at
    the slot, slot-keyed; the confirmed chain records served/attested/
    canonical evidence with bidirectional lineage checks — a break is
    fatal and extraction-poisoned before any store mutation) → S3+S4
    Phase 5 root application + durability decoupling + the shutdown root
    drain (landed `97f6254`: the overlay's unsealed per-slot buffer is
    the unrooted RAM layer; `apply_cluster_roots` seals/flushes/publishes
    `Rooted` + account updates at verified supermajority-root cadence with
    per-entry confirmed-vs-canonical hash checks — a same-slot-different-
    hash root or off-chain root is fatal with durability held; the
    shutdown drain keeps the gossip listener alive until the applied root
    reaches the frontier, 840 s default timeout, then no checkpoint;
    checkpoints carry `applied_root_v1` and resumes refuse older stores)
    → `processed` publication + fanout commitment-aware serving → a
    divergence-evidence window on A1 **during which the blocker-3
    account-view hole / oracle starvation is fixed (operator decision:
    after Phases 4-5, before the soak)** → the one-shot 52%-latch removal
    **only on explicit operator go with the divergence report in hand** →
    the acceptance soak (48 h uninterrupted, zero mismatch/fatal,
    processed/confirmed transition-exact vs the reference, clean stop →
    checkpoint → reopen). Epoch boundaries crossed by the unrooted
    confirmed chain keep the speculation refusal + loud evidence
    (`bm_replay_confirmed_cross_epoch_total`); branch-local epoch
    artifacts stay deferred unless the soak shows real divergence.
    Ingress is F1 (operator-confirmed). Post-Phase-5 legs start
    `--fresh-snapshot` (older stores refused under reuse-is-clean-only —
    enforced by the missing-`applied_root_v1` refusal). S5 landed
    (`e04f52b`/`81fb09f`): the Tower-votable bank publishes as
    `processed` (fanout RPC/stream resolve Processed → the tower tip,
    Finalized → the applied root; account reads route through the replay
    overlay — sender-free reader), plus dashboard panels for the
    commitment separation, the applied-root window, and tower switch
    evidence. Three live-regression fixes from the A1 rotations:
    sparse-confirmed lineage (canonical entries descend by construction —
    confirmed slots are typically every 4-8 slots, so the chain is not
    contiguous) + shadow reroots at applied-root cadence (`825bb86`);
    the bridge reader's flush-sender deadlock that hung every fatal exit
    in teardown (`81fb09f`, reproduced then fixed live). **A1 incident
    (2026-09-04 ~19:38Z, awaiting operator): a rotation race left the
    19:15Z leg's pipeline orphaned when its tmux session was killed
    (make/cargo died; bash/bm/tee survived SIGHUP), and its fatal exit
    deadlocked in the pre-fix join — pid 3508635 (binary replaced on
    disk; `make stop` cannot match it) survives SIGINT and holds ports
    8001/8002/9100; it awaits operator clearing before the next A1 leg.
    The ledger store it wrote is terminal/dirty (fatal + concurrent
    session-kill); the next leg starts `--fresh-snapshot` as usual.**
    Resolved same evening: the operator cleared the orphan (host reboot
    ~21:05Z), and the follow-on OOM (kernel kill at 62.7 GB RSS ~3,800
    slots into fresh catch-up) root-caused to the S3 sealing gate
    starving during gossip-root warmup — fixed at `0b33be4` (bootstrap
    root seeding + the catch-up fast path; see CHANGELOG). Blocker-3
    instrumentation landed (`96c27cc`..`b90afb3`): three reproductions
    confirm the SAME shape — every failing payer is a freshly-created
    wallet born by a SELF-CLOSING DRAIN TX (source empties to zero and
    closes; the new wallet takes the full balance), bm replays the full
    funding blocks (963/963, 1174/1174 txs; hashes matched), and the
    birth-write then vanishes. The third repro's probe readout (live,
    `444383670`): pure absence — hot=none, pending=none, no tombstone,
    base=Absent — which pins the loss BEFORE stage_commit (a flush
    removes hot entries only by carrying them durable in the same
    request). The birth-tracing ring (`b90afb3`, live on A1) keeps the
    256 most recent account births traced through SVM loads, scratch
    staging, stage_commit, and durable flush — the next reproduction
    captures the exact line where the trail stops. Two OOM root causes
    also fixed on the way (`0b33be4` root-warmup starvation;
    `1b0d797` the write-delta stash leak — the primary).
- [ ] Close remaining non-urgent P0 problems required for a usable MVP.

## Dependencies

- P1 and D1 are the 32-GB-class test/diagnostic hosts and A1 is the 64-GB-class
  sustained soak host. Machine facts live in
  [`docs/machines/bm-eu-p1.md`](docs/machines/bm-eu-p1.md),
  [`docs/machines/bm-eu-d1.md`](docs/machines/bm-eu-d1.md), and
  [`docs/machines/bm-eu-a1.md`](docs/machines/bm-eu-a1.md); standing procedure
  and exclusions live in [`CLAUDE.md`](CLAUDE.md#remote-development-machines)
  and [`docs/development/hosts.md`](docs/development/hosts.md).
- Repository-owned P1/A1/D1 firewall configuration is
  [`ops/hosts/nftables.conf`](ops/hosts/nftables.conf). Applying it is outside
  standing host access.
- Snapshot inputs and F1 shred/telemetry are external dependencies. A1 is a bm
  runtime host, not the current pinned snapshot provider.
- D1 is an active test/non-soak diagnostic host; its `snapshot` alias is
  historical evidence context only.
- Jito announced ShredStream shutdown for 2026-09-05. Future validation must name
  an ingress source that is available at run time.

## Evidence

- [P1/A1 bm and Agave memory-pressure sample](docs/reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md)
- [D1 Agave 4.2.1 clean-resume override](docs/reports/2026-08-23-d1-agave-421-clean-resume-override.md)
- [Agave 4.2.1 migration design](docs/design/agave-4.2.1-migration.md)
- [D1 gossip slot-port terminal report](docs/reports/2026-08-21-d1-gossip-slot-port-rss-stop.md)
- [D1 slot-time guard halt](docs/reports/2026-08-19-d1-slot-time-guard-halt.md)
- [D1 A1-peer disk-projection stop](docs/reports/2026-08-19-d1-a1-peer-diagnostic-stopped.md)
- [v0.1 recurrent missing-ALT fatal](docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md)
- [Temporary v0.1 D1 replay analysis](docs/reports/2026-08-16-v01-d1-temporary-replay-analysis.md)
- [Schema-v10 mixed-machine terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md)
- [Live Tower-era epoch-boundary match](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md)
- [Authoritative implementation-gap audit](docs/reports/2026-07-13-full-implementation-audit.md)
