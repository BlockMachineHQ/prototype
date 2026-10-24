# Contributing

BlockMachine is an AI-native, pre-Alpenglow research prototype. Contributions
can use coding agents throughout exploration, implementation and review; human
review and verification of the evidence remain essential. It is not a supported
current-mainnet client, and historical runs are not general compatibility claims.

## Start locally

Read [STATUS.md](STATUS.md) for current gaps and [CLAUDE.md](CLAUDE.md) for source
authority and agent context. Follow [Local development](docs/development/local.md)
for toolchain evidence, native prerequisites, fetching, builds and tests.
Ordinary contributions need no private-host access, operator infrastructure,
Jito credentials, snapshot download or live soak. [Running bm](docs/running.md)
describes the separate runtime setup.

## Workflow

1. Define the observable problem and a bounded change. Inspect the actual source,
   callers and relevant tests before relying on a design document or agent summary.
2. Keep changes consistent with surrounding code. Preserve unrelated work and
   avoid incidental dependency, formatting or architecture changes.
3. For protocol behavior, inspect the Agave revision pinned by `Cargo.toml` and
   `Cargo.lock`. Prefer native imports or narrow shared implementations; retain
   exact semantics, including failure behavior. A BM-only test does not establish
   independent Agave parity.
4. Run focused checks first, then the applicable workspace checks. `make gate`
   covers formatting, checking, Clippy, release tests/build and profiler selftests.
   Report exact failures or omitted checks rather than claiming a passing gate.
5. Have a human inspect the diff and verify the cited source, command output and
   measurements. Agent-generated explanations and test results are claims to
   check, not independent evidence. Review generated tests for meaningful failure
   coverage rather than merely reproducing the implementation.

## What to include in a change

- The problem, scope, relevant source references and behavior changed.
- Reproduction steps or a focused regression case where appropriate.
- Commands actually run, revision, toolchain/platform, results and remaining gaps.
- For performance claims: input/workload, baseline, measurement method and limits.
  Distinguish synthetic benchmarks, local tests and live-network observations.
- Any material AI-assisted assumptions or unresolved findings that a reviewer
  needs to verify. Never invent execution evidence or imply a clean build when
  validation used an existing cache.

Keep CLI facts with the CLI source, current acceptance state in `STATUS.md`, and
revision-specific measurements in dated reports. Documentation changes should
link to those owners rather than copy historical claims into new guarantees.
No live deployment is implied by a local contribution or a passing test suite.
