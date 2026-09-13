# Native tick sharing + bounded evidence retirement integration

Date: 2026-09-13. Local macOS integration on `night/replay-integration`.

## Exact identity and scope

- Starting revision: `a5769c786ac289a782082e81ac42f92b3ebc80c8`.
- First commit `2fafbb8` preserves the pre-existing monitor reports and tracker
  edits, plus the operator's current session handoff.
- Native consumer: `9150ab530d083439683383f82e8f32825b1b0f25`, merged at `9592f62`.
- Retirement: resolved `cad7ecc` to
  `cad7eccb729492b5b0cdeafb7e8a61acaa98754b` before merging.
- **Exact combined gated commit: `395ba27c13db6a69592baf6a469d3580cd8df188`.**
- Native immutable dependency: `63bca54a15bd12de505a11aa6f0f5258356db537`.
  Parsed Cargo manifests confirm all **75 patches and 75 lock entries** name it.

Both merges conflicted only in STATUS/CHANGELOG; both histories were retained.
Native consumer runtime/build/pin/provenance files equal9150ab5 byte-for-byte;
`frozen_banks.rs` and `gossip_retirement_tests.rs` equalcad7ecc byte-for-byte.
The subsequent validation-record commit changes documentation only.

## Runtime behavior and source review

BM now calls the same `solana_entry::tick_verification::verify_ticks` helper as
the pinned ledger wrapper. Reviewed the selected Cargo source helper and native
caller, consumer seed/init/resume paths, driver state/finalization/restoration,
feed caller and regressions. Actual incomplete manifest tick/max heights survive
bootstrap and original-anchor resume; exact retained parents supply their own
height. Advanced clean applied roots derive completed heights with checked native
arithmetic from existing successful full-bank provenance. Native structural error
precedence and hash-counter effects remain shared. No checkpoint format change.

BM-owned gossip lease retirement uses a guarded ordered range cursor, removing
only slots strictly below root. Every exact hash/voter sibling at root survives,
including zero/max boundaries; cloned reservations release only with their last
owner. Reviewed pinned native `UnfrozenGossipVerifiedVoteHashes::set_root`, which
retains the same inclusive boundary via `split_off`. BM's representation retains
its own accounting and cursor operation; the native cache remains native-owned.
The applied-root frontier fix is preserved. This is native implementation sharing
and bounded bookkeeping optimization, with no claimed live replay speedup.

## Combined validation

No competing Cargo/rustc/clang/gate process was present before target reuse.
Apple clang21.0.0 was verified. Every command used:

```sh
export CC=/usr/bin/clang CXX=/usr/bin/clang++ CARGO_BUILD_JOBS=4
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-native/target
cargo test -p bm-replay --release --locked tick
cargo test -p bm-replay --release --locked gossip_retirement_exact_siblings_and_charge_leases
make gate
cargo test -p bm-replay --release --locked gossip_retirement_benchmark -- --ignored --nocapture --test-threads=1
```

All passed without dependency overrides or failed build attempts:

- Tick substring filter: **9 passed**, including seven tick-specific tests and
  two incidental sticky/ticket name matches.
- Exact sibling/charge-lifetime retirement regression: **1 passed**.
- Full gate: fmt, locked workspace/all-target check, all-target Clippy with
  warnings denied, locked release workspace tests and release workspace build.
  **853 top-level passed, 4 ignored**; replay **456 passed, 3 ignored**;
  binary **60 passed, 1 ignored**; source provenance **5 passed**.
  Four nested subprocess successes are excluded from the top-level count.
- Explicit ignored RAM-only retirement benchmark: **1 passed**, validating exact
  remaining keys/charges and allocation assertions for all four methods and
  moving-root scenarios. No integration timing comparison or speed claim.

Existing successful poison-test subprocesses print expected panics; the existing
`proc-macro-error2` future-incompatibility notice remains. Rust formatting passed.
Git whitespace checking found trailing blanks in the preserved line-numbered
monitor `source-evidence.txt`; that original evidence was deliberately preserved.
All other newly staged files and both merge diffs passed whitespace checking.

### Gate log provenance

Raw logs remain under
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/`.
SHA-256, followed by the basename:

```text
03f0afc824ab0924375a754655965793c7ea27c393f5aa354d70882452ac4c02  combined-native-retirement-tick.log
2918bb4c96a1d4cd584ba06999e482eb6e1ef12465ad9c343aba8dc644cf7e7f  combined-native-retirement-focused.log
738ada3b0cec0ca6e6f97de5f9bafb76ae3f42e26e88aad310f53c175895015d  combined-native-retirement-gate.log
d32985ea94529bfbf68c07f20550e8a2f5c29b3f9cfcde7ff9aa74bd1799024a  combined-native-retirement-benchmark.log
```

## Evidence and current session provenance

The earlier [paired monitor](2026-09-13-frontier-live/README.md) remains immutable
evidence of its own window, including the old biased A1 workload. Compact endpoint
samples, analyses and source excerpts are preserved. The
[P1 profile](2026-09-13-vote-pressure-profile/README.md) retains its raw paths and
tracked `raw/SHA256.json`; local verification passed for **22 raw files,
160483062 bytes**. Perf recordings/decoded archives remain ignored and untouched.
Every newly tracked evidence file is below1MB; credential-pattern review found
no secret material. Candidate retirement logs and their original SHA256SUMS were
merged unchanged; that historical manifest's Cargo hashes describe its old pin,
not this combined pin.

Current host-session authority is the operator handoff recorded in STATUS: fixed
a5769c7 A1/PID2755473 resumed02:48 UTC, first five minutes3.945/s and gain234,
parked8347→307724, one oracle age-out; P1 samea5769c7/PID1767955, not at tip.
This integration did not independently refresh those observations or access hosts.
No storage/pagefault/io_uring worktree or host work occurred.

Deployment, Linux combined-revision validation, live impact, sustained catch-up,
RSS behavior and complete oracle coverage remain unmeasured/open. Prior native
entry28/ledger335 results belong to the separately published pair's
[validation report](2026-09-13-shared-tick-validation.md), not a native-suite rerun
by this integration.
