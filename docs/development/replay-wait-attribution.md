# Replay wait attribution — retired

The SVM/overlay wait-attribution implementation and its metrics were removed
with the native replay cutover. `BM_REPLAY_WAIT_ATTRIBUTION` no longer enables
instrumentation. Historical captures describe only their recorded revisions;
missing current measurements are unavailable, not zero latency.

Current telemetry ownership and emission sites belong in the
[dashboard coverage index](../../ops/grafana/metric-coverage.md). Current replay
behavior is defined by `lib/replay/src/driver.rs`, `live.rs`, `gossip.rs` and
`metrics.rs`; current targets and measurement gaps belong in
[STATUS.md](../../STATUS.md). For supported collection and offline evidence
analysis, see [replay profiling](../../ops/profile-replay-night.md).
