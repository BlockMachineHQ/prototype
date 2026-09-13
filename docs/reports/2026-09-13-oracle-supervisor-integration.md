# Oracle + Yellowstone supervisor integration — 2026-09-13

## Identity and merge scope

Owned only `/Users/aniket/Projects/BlockMachine/prototype-night-integration`,
branch `night/replay-integration`. Initial HEAD and origin branch both verified
as `521cdab59011d77f48fa49062e3ee1fe7b722673`; initial worktree was clean,
including untracked-file inspection. No dirty agent reports were found to commit.

Merged published `acea77b728be38ceb76a26d09f37fb8d54f75254` (origin oracle
branch verified) as `8d09c18`, then local `night/yellowstone-reference`, resolved
to full `d1e3b34f574dfeeb969406fb9222e32ca12e07e6`. Only STATUS/CHANGELOG
conflicted; both histories were preserved, with dated latest status added.
Existing compact reports remain intact. No raw capture was staged or copied.

The complete diff against acea77b contains only STATUS/CHANGELOG, compact
reports, and `ops/yellowstone-reference` supervisor/docs/ignore additions.
`git diff --exit-code acea77b -- lib bin Cargo.toml Cargo.lock Makefile .cargo`
passed: no runtime, test, build or dependency-pin differences. The entire
Yellowstone tool directory equals d1e3b34. Agave remains
`63bca54a15bd12de505a11aa6f0f5258356db537`.

## Local validation

Executed against the integrated working tree without dependency overrides:

```sh
env -u BM_REPLAY_WAIT_ATTRIBUTION cargo test -p bm-replay --release --locked -j4 oracle
BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --release --locked -j4 oracle
env -u BM_REPLAY_WAIT_ATTRIBUTION cargo test -p bm-replay --release --locked -j4 wait_metrics::tests
BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --release --locked -j4 wait_metrics::tests
cargo test -p bm-parity --release --locked -j4 --test source_provenance
cargo fmt --all -- --check
python3 -B -m unittest discover -s ops -p test_profile_replay_night.py -v
python3 -B -m unittest discover -s ops/yellowstone-reference -p test_supervise.py -v
git diff --check
```

Results: oracle28 passed per mode, including both new late-evidence regressions;
wait3 per mode; provenance5; profiler19; supervisor10. Formatting and diff checks
passed. The existing proc-macro-error2 future-incompatibility notice remained.
The oracle candidate's full gate passed855 top-level tests/4 ignored, as recorded
in [its report](2026-09-13-oracle-late-evidence.md). Since runtime/tests/build/pins
are identical, this integration deliberately did not repeat a full gate.
These are local checks, not A1 deployment or Linux/live acceptance.

## Latest bounded observations

Operator-supplied P1: PID1830635,521cdab, reuse04:22 UTC, gap11187,
still below tip. Operator-supplied A1: PID2755473,a5769c7, near tip validated
through04:10 UTC only. Neither is represented as a new host observation or a
measurement of the integrated oracle fix. No host operations were performed.

Read only the supervisor's fixed-schema event manifest at
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-supervised/events.jsonl`.
The inspected prefix contains three events:

- run_start: `2026-09-13T04:50:15.160552+00:00`;
- leg_start: `2026-09-13T04:50:15.160838+00:00`, leg1;
- child_started: `2026-09-13T04:50:15.162984+00:00`, PID9189.

Manifest bounds:28800s total,3600s per leg,16 attempts,268435456 bytes,
two sources,5000ms poll/timeout,1s initial/30s capped backoff. No leg_end or
run_end was present. This establishes launch at04:50 UTC, not05:xx, and
supersedes the imported report's launch-pending statement. It establishes no
current process health, scrape success, completed duration or bankhash proof.
No secrets, environment, endpoint inputs or raw leg contents were read.

A1 deployment, sustained catch-up, RSS and live oracle coverage remain open.
