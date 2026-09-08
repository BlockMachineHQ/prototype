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
