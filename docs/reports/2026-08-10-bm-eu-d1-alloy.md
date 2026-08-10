# bm-eu-d1 Alloy configuration

> **Subsequent validation (2026-08-10):** Viewer-side Grafana access became
> available. Both required `up` queries returned 1 with
> `instance="bm-eu-d1",environment="development"`; the bm dashboard's complete
> replay-pipeline heartbeat check also returned 1. The coordinated evidence is
> in the [P1/D1 schema-v10 live checkpoint](2026-08-10-p1-d1-schema-v10-live-check.md).

**Date:** 2026-08-09 UTC
**Published:** 2026-08-10
**Host:** `bm-eu-d1`
**Alloy:** 1.17.1
**Config SHA-256:** `33325bfcac1f2c79df02ab1b8ef0e739cc2a65ffbfe8bfb09d3429d34b0d7f09`

## Configuration

The existing Grafana Cloud credential remains in the installer-created
root-owned mode-0600 systemd drop-in; its value was not read or changed. Alloy's
HTTP endpoint remains loopback-only on `127.0.0.1:12345`. The validated config
retains the installer self-health scrape, adds Unix host and bm metrics, and
removes the unused Loki writer. All three scrapes use a 5-second interval and a
4-second timeout.

Node and bm series carry:

```text
instance="bm-eu-d1"
environment="development"
region="eu-nuremberg"
provider="netcup"
```

Node metrics use job `integrations/unix`; bm uses job `bm`. The original config
is retained at
`/etc/alloy/config.alloy.pre-blockmachine-20260809T234807Z`.

## Acceptance

`alloy fmt --test` and `alloy validate` passed before reload. Reload retained PID
47415 and zero restarts; readiness remained healthy and the warning-priority
journal was empty. After 27 five-second scrapes, bm had forwarded 1,736 samples
and node 44,183. Both targets reported one active target, zero target-sync
failures, zero reload/sample-limit/order failures, and measured intervals centered
on five seconds.

Remote write sent 47,973 samples with failed, retried, and enqueue-retry counters
zero. Pending samples remained one normal batching interval behind: the highest
sent timestamp trailed the highest queued timestamp by five seconds rather than
diverging. Viewer-side Grafana PromQL was not run because this OpenCode process
has no Grafana read credentials. Require these final queries when Viewer access
is available:

```promql
up{job="integrations/unix",instance="bm-eu-d1",environment="development"} == 1
```

```promql
up{job="bm",instance="bm-eu-d1",environment="development"} == 1
```
