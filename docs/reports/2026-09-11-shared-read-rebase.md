# Shared-read stake rebasing — 2026-09-11

## Scope and measured target

Operator approved review/gate, P1 canary, then A1 validation of the local rebase
candidate. Both hosts keep multiplier3 within the existing8GiB retained ceiling;
P1 keeps byte-aware ranking enabled, A1 default ranking. Existing clean stores
are selected for supported stop/gate/resume, not another fresh bootstrap.

The04:18–04:28UTC cold-run sample attributed31.2/29.0ms per advanced slot to
stake rebasing (P1/A1), inside90.8/86.6ms root wall. This is the targeted serial
work. The already-landed repair fix had eliminated measured feed idle.

## Candidate

Direct parallel calls to the original function serialized on the shared history
mutex and showed no benchmark gain. The candidate retains the original mutex
and live read guards on the caller; existing pool workers borrow immutable views.
Only histories sharing the exact baseline qualify. Work batches are bounded by
the pool width. Parent/account reconstruction and publication remain serial.

Scratch is reserved before input/output vectors, worker maps/visited sets and
StakeHistory clones. Conservative payload allowances retain the existing charge
model. Outputs are dropped before their reservation. Optional refusal falls back
to serial; a required reservation failure induced by scratch drops the remaining
batch and retries that bank in original serial order. Worker panic handling keeps
guards alive until join and falls back to the original serial failure path.

Review identified optional eligibility accessors that could panic before required
missing-parent validation. Fallible checks now returnNone on poisoned/unavailable
state without clearing poison. Seven-case structural-failure regression reproduced
the old failure and passes the correction. Required validation precedes use of
prepared results. Final independent re-review GO.

Rebase detail nanoseconds now explicitly describe overlapping worker elapsed sums;
descendant/key counts are attempts and may include retry work. Use the enclosing
root rebase wall metric for performance comparisons.

## Local validation

Full `make gate`:469 replay passed,4 ignored. Targeted sibling/history/pressure/
partial-publication/panic/poison regressions and Clippy passed.

Earlier two independent release benchmark runs,31 descendants, reused pools,
alternating sample order,2 warmups and12 measured samples per mode. At8 workers:

| Fixture | Serial | Parallel | Scratch reservation |
|---|---:|---:|---:|
| Growing stakes,~21k override keys |5.39–5.48ms|1.64–1.76ms|36MiB|
| Vote-heavy,1300-voter catalog |7.84–8.12ms|1.83–1.94ms|95MiB|
| Larger stakes,~632k override keys |205.5–213.2ms|46.6–47.4ms|1.04GiB|

All outputs matched serial references. Timings include estimation, reservation
and batching, exclude account reconstruction/publication, and are local synthetic
evidence, not x86/live throughput. Benchmark remains explicitly ignored.

## Immediate live baseline

Both clean bc2f8ef checkouts; P1 PID1490920, A1 PID1817106, original cold-run
tmux sessions. Artifact `logs/sample-rebase-before-1.json` on each host captures
all metric/proc endpoints at04:43:14–04:48:14UTC.

| Measurement | P1 | A1 |
|---|---:|---:|
| Elapsed |300.234s|300.071s|
| Processed advancement |908 (3.024/s)|934 (3.113/s)|
| Lag change |+45|+17|
| Matches added |915|925|
| Computed pending |13→18|17→20|
| Mismatch/unreconciled/prefetch/flush errors |0|0|
| Feed root wall |79.007s|80.418s|
| Feed candidate wall |220.223s|218.137s|
| Feed idle |0|0|

This is a baseline, not a controlled same-input comparison between hosts.
P1 deployment and live effect remain pending.
