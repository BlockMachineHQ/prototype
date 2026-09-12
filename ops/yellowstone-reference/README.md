# Bounded Yellowstone reference capture

Standalone headless Rust workspace, pinned to cached Yellowstone client **13.5.0**
and proto **12.7.0**, with its own `Cargo.lock`. Run from the repository root:

```sh
cargo build --offline --locked --manifest-path ops/yellowstone-reference/Cargo.toml
cargo test --offline --locked --manifest-path ops/yellowstone-reference/Cargo.toml
```

After the operator has supplied `B_ENDPOINT` and `B_X_TOKEN` in the process
environment, the exact bounded command is:

```sh
./ops/yellowstone-reference/target/debug/yellowstone-reference \
  --duration-secs 60 --interval-ms 1000 --timeout-ms 3000 --max-samples 60
```

Optionally append explicitly selected local metric URLs (up to four):

```sh
  --bm-metrics-url http://127.0.0.1:19091/metrics \
  --bm-metrics-url http://127.0.0.1:19092/metrics
```

For a bounded overnight capture (up to 12 hours, one round per second):

```sh
./ops/yellowstone-reference/target/debug/yellowstone-reference \
  --duration-secs 43200 --interval-ms 1000 --timeout-ms 3000 --max-samples 43200
```

Both limits are explicit: changing duration alone retains the default 60-round
cap. Capture ends at the first of the duration limit, sample limit or provider
failure; there is no overnight restart/reconnect wrapper.

Those example ports require operator-established tunnels to the intended BM
processes. Record the source-index-to-host/process/revision mapping separately;
URLs and operator-supplied labels are deliberately absent from output. Without
tunnels, join the provider JSONL with separately collected timestamped BM metrics.
This tool does not establish tunnels or contact remote machines itself.

## Transport and credentials

Application configuration reads **only `B_ENDPOINT` and `B_X_TOKEN`** from the
environment; there is no dotenv or credential-file loading and no token CLI flag.
Only `lunar-aurora-8275.mainnet.rpcpool.com` is accepted as the provider host.
Optional explicit ports are preserved (normal HTTP/HTTPS default ports apply
when absent). No endpoint path, query, fragment, or URL credentials are accepted.

- `grpcs://` and `https://` explicitly configure TLS, native trust roots and the
  authorized hostname for certificate verification. No plaintext fallback.
- Exact `grpc://` explicitly selects plaintext HTTP/2. A JSONL warning states
  `plaintext_sends_credentials_unencrypted`; metadata records `plaintext_grpc`.
- Bare hosts and `http://` are rejected. The primary operator chooses the scheme.

The token is marked sensitive in gRPC metadata. Errors are reduced to fixed
allowlisted statuses, never Display/Debug error text. Returned blockhashes must
decode to 32 bytes and must not contain the token. No logging subscriber is
installed. Panic payloads are suppressed (exit 2). The program writes no files;
stdout is JSONL and stderr is empty under normal application handling.

BM scrapes accept only explicit-port `http://` literal-loopback `/metrics` URLs,
including IPv6 loopback. DNS names, credentials and query strings are rejected;
HTTP proxy discovery and redirects are disabled. No other external endpoints
are called. Native TLS trust-store reads are separate from credential loading.

## Capture semantics and bounds

Each round concurrently requests `GetSlot` and `GetLatestBlockhash`, each at
**processed and finalized**, plus the selected BM scrapes. Four provider rows
are emitted per round, followed by zero to four BM rows. Each request has its
own UTC start/end (microsecond RFC3339), monotonic start/end (microseconds from
process start) and duration. Rows are written after the round completes, so
file-write order is not observation order. `sample` joins only within this run;
keep each run in a separate file.

Defaults: 60 seconds, 1000 ms interval, 3000 ms request/connect timeout, 60 rounds.
Accepted bounds: duration 1–43200 seconds, interval 100–60000 ms, timeout 1–30000 ms,
rounds 1–432000. Duration includes connection setup; each request deadline is the
minimum of its timeout and the remaining run deadline. Rounds never overlap or
catch up with a burst. There is one connect attempt, no application reconnect or
retry, and the first provider-failed round ends the run with exit 1 after emitting
its observations. BM scrape failures are recorded and may be sampled again in
later bounded rounds. gRPC responses cap at 1 MiB; BM bodies cap at 4 MiB.

Network work ends by the run deadline. Final output can add up to one second per
remaining row (at most eight observation rows plus `end`). A stalled stdout write
times out in one second and exits; explicit process exit avoids waiting on a
blocked Tokio stdout worker. External OS suspension is outside these deadlines.

## JSONL schema 1

All rows have the fixed `Record` field allowlist in `src/main.rs`; inapplicable
values are JSON null. `kind` is `run_start`, `transport_warning`, `connect`,
`get_slot`, `latest_blockhash`, `bm_processed`, or `end`.

- `run_start.limits` records selected timing/sample limits and BM source count;
  `transport` is `tls` or `plaintext_grpc`.
- `status` is `ok` for successful observations; failures have fixed codes such as
  `timeout`, `unauthenticated`, `unimplemented`, `missing_metric`, `invalid_metric`,
  `ambiguous_metric`, `http_status_error` or `body_limit`. Missing values are null,
  never guessed zero. `end.status=complete` means bounded capture completed, not
  BM correctness or at-tip acceptance. A failed BM scrape does not fail the run.
- `get_slot.slot` is the provider's tip at the named commitment during its own
  request window. It has **no server-side production timestamp**.
- `latest_blockhash.slot` is that response's own context slot, with its own
  `blockhash` and `last_valid_block_height`. It is not borrowed from `GetSlot` and
  does **not** prove the hash was produced at that context slot. Block-meta
  subscription is not implemented in this polling slice; exact-slot blockhash
  evidence remains a separate capture requirement. A blockhash is not a bank hash.
  This probe performs no bank-hash validation or replay-output fidelity check;
  hash validation here means only response encoding and secret-output filtering.
- `bm_processed.slot` reads exactly the unlabeled
  `bm_replay_shadow_processed_slot` gauge. The emitter in
  `lib/replay/src/feed.rs::emit_shadow_metrics` uses the shadow tower's last voted
  slot. Duplicate/labeled samples are ambiguous and rejected, not aggregated.
  Scientific notation is accepted; fractional, negative, nonfinite or inexactly
  representable large values are rejected. Explicit exposition timestamps are
  rejected because this parser expects the direct BM exporter format.
- BM rows include `source_index` (zero-based parameter order), the same-round
  processed `provider_slot`, `provider_observed` receive time and signed
  `provider_minus_bm_slots`. Negative gaps are retained. Each BM row retains its
  own scrape timing. These are temporally skewed observations, **not** exact-slot
  arrival latency. Gauge publication can lag internal advancement; repeated
  successful scrapes do not prove exporter freshness. Monotonic times cannot be
  compared across processes; cross-host UTC joins require clock/skew evidence.
  BM comparisons use provider **processed** slots only. Provider finalized rows
  are independent reference observations, not a BM finality comparison or proof
  that BM's local confirmation gate is Solana confirmed/finalized commitment.

## Local validation and yellow-diff investigation

Tests are network-free: endpoint/transport policy, local URL admission, timing and
sample limits, ambiguous/missing/invalid metric parsing, fake-clock cancellation,
server-error/token redaction, blockhash encoding validation, and real CLI subprocess
failure paths and effective overnight configuration with synthetic credentials.
No authorized provider connection has
been attempted during implementation.

Inspected sibling `yellow-diff/Cargo.toml`, `src/config.rs` and `src/provider.rs`.
It is an interactive two-provider subscription comparison: dotenv-based config,
slot/account streams, unlimited reconnect loop, raw stringified errors, and scheme
normalization without explicit builder TLS setup. It does not implement these
bounded polling/JSONL requirements. No yellow-diff files were modified.
