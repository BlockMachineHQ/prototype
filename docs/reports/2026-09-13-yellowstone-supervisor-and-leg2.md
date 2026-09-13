# Bounded multi-leg reference supervisor and second-capture evidence

2026-09-13, local `night/yellowstone-reference` worktree. Operator requested an
independent stdlib wrapper after the first capture's early failure. Implemented
`ops/yellowstone-reference/supervise.py`; the primary operator will launch it with
the existing environment. No provider call, credential inspection, tunnel action,
BM restart or product dependency change was performed in this task.

## Implemented and validated

- Eight-hour overall maximum, one-hour per-child maximum, at most 16 attempts.
  All child invocations consume an attempt; failures back off exponentially from
  one second to a 30-second cap. Successful complete legs reset the failure streak.
- Exclusive new output directory and separate exclusive leg files. Closed legs
  become read-only and are never reopened for writing. A hard raw-output byte
  allowance plus a separately enforced 64 KiB metadata reserve keeps aggregate
  persisted content within 256 MiB. Raw cap/deadline may leave an incomplete tail.
- Run/leg lifecycle, owned child PID, fixed terminal classifications, restart gaps,
  byte counts and hashes are recorded. Arbitrary stderr is hashed/counted only.
  Credentials are inherited by `Popen` without reading or serializing environment;
  only the existing trusted Rust stdout is persisted.
- Only the wrapper's child handle is killed/reaped at deadlines, cap or catchable
  interruption; no external PID or process-group signalling. Reaping is bounded
  to two seconds after stop, with metadata/file finalization afterward. SIGKILL,
  OS suspension and kernel I/O stalls remain outside cleanup guarantees.
- Gaps are explicit: process downtime is not the full observation gap. Sample IDs
  and child monotonic clocks reset per leg. Missing intervals are never interpolated.
  Hitting the scheduled bound is not an assertion of continuous provider/BM health.

Validation command:
`python3 -B -m unittest discover -s ops/yellowstone-reference -p 'test_supervise.py' -v`.
All **10 network-free tests passed** (0.909s): transient failure then success,
attempt limit, exponential/capped backoff, per-leg/global deadlines, unrelated
process survival, SIGTERM child reaping and metadata, exact byte enforcement,
partial tails, output immutability, synthetic inherited credentials with stderr
suppression, safe CLI errors and invalid bounds. The first SIGTERM regression
failed because selectors consume `InterruptedError`; a dedicated stop exception
fixed it and the full suite then passed. `git diff --check` passed.

Launch command and full contract: [probe README](../../ops/yellowstone-reference/README.md#multi-leg-overnight-supervision-python-standard-library).
This is a local supervisor validation, not a live overnight acceptance run.

## Existing second capture: bounded prefix at 03:43:10.569495 UTC

Input preserved unchanged:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-reference-2.jsonl`.
Analyzed initial 3,266,088-byte prefix using streaming reads capped at that initial
size and 64 KiB per record (256 MiB input ceiling). SHA-256 of that prefix:
`149e2461cd95ccb9e83200dd6b2aee005b3c26b7056764fb4cdad8188218468a`.
7,040 complete records, no partial tail. Later appended records are outside this
report and do not invalidate the prefix digest.

TLS run started 02:05:26.478142 UTC, with eight-hour/5,760-round bounds, 5-second
interval and 5-second timeout. One successful connect, 1,173 rounds: **4,692
successful provider observations and 2,346 BM `http_error` observations**. No
terminal record in this prefix. Recent provider receipts establish advancement
through the snapshot, not a separate 60-second process-liveness check.

Latest five-minute window, rounds1112–1172, provider receipts
03:38:09.033683–03:43:09.150461 UTC:

| Series | Advancement | Rate | Last slot |
|---|---:|---:|---:|
| Provider processed | +952 / 300.114250 s | 3.172125/s | 446602919 |
| Provider finalized | +952 / 300.114259 s | 3.172125/s | 446602888 |
| BM source0 | unavailable | unavailable | unavailable |
| BM source1 | unavailable | unavailable | unavailable |

Neither provider slot series repeated or regressed across this prefix. Rates use
local monotonic receive deltas, not bank execution counts or slot arrival latency.
Every BM scrape failed: **no BM advancement, provider-minus-BM gap, or sampling
skew estimate is available for this leg**. Do not carry forward leg1 BM values or
interpret missing BM data as zero. The source-index mapping supplied for leg1 was
not independently revalidated for leg2. HTTP error classification does not locate
the failure; the wrapper does not repair that observation path.

**No bankhash proof, exact-slot blockhash proof, or replay-fidelity validation.**
