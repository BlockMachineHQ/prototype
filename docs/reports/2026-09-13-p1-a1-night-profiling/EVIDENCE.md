# Evidence retention and lifecycle handoff

Finalized locally on2026-09-13. The operator reports separate lifecycle agents
stopping P1/A1 for fresh bootstrap. All process/session statements in the dated
reports describe their stated historical observations, last22:35:25UTC on
September12. This workstream did not verify subsequent clean-stop, bootstrap,
or collector finalization. No further host calls were made during finalization.

## Committed versus retained locally

Git contains source/tests, operating documentation, dated Markdown reports,
small collector command text files, and `compact-results.json`.
The compact JSON records selected finite comparison results, scheduler state
totals, quality, failed CPU outcomes and SHA256 of full source summaries.

The original full comparison JSON, canary/initial-baseline JSONL and manifests,
prelaunch identity text, capture sidecars/logs, full scheduler summaries and downloaded decoded cache
remain **preserved but git-ignored** in this local report directory:

`/Users/aniket/Projects/BlockMachine/prototype-night-profiling/docs/reports/2026-09-13-p1-a1-night-profiling/`

References to those raw/full files in the dated reports denote retained local
or remote artifacts, not files available in a fresh Git clone. Nothing was
deleted during finalization. No raw perf or multi-MiB decoded artifact is committed.

## Required primary evidence: retain/export before cleanup

Remote base on each host: `/home/bm/.blockmachine/logs/`.

| Host | Sparse session | Raw recordings |
|---|---|---|
| P1 | `sparse-d2a4fd4-pid295233/` | `scheduler-221508.data`, failed `cpu-221440.data` |
| A1 | `sparse-d2a4fd4-pid1173544/` | `scheduler-221508.data`, failed `cpu-221441.data` |

Retain each session's `manifest.json`, matching capture `.json` and `.log`
sidecars, and raw `.data` together. Failed CPU data is incident evidence, not
an accepted profile or regenerable derived file. Raw `.data` was root-owned0600;
SCP failed. **No complete off-host raw-perf backup was established.** Full
scheduler summaries were exported successfully, but do not replace raw events.
For future symbol-level decoding also preserve the exact profiled executable
and required symbol objects before replacement; this workstream did not export
those binaries. Scheduler state decoding itself uses tracepoint payloads.

Retain complete `manifest.json` and `samples.jsonl` for:

- P1 `night-8h-d2a4fd4-pid295233/` and
  A1 `night-8h-d2a4fd4-pid1173544/`;
- each host's `night-canary-d2a4fd4-pidPID-r2/`;
- initial failed canary `night-canary-d2a4fd4-pidPID/manifest.json`.

The eight-hour local copies are **initial snapshots only**, not full sessions.
Lifecycle/evidence owners must export final remote manifests/JSONL and preserve
collector exit logs before deciding remote evidence is backed up. Tool directory
`night-tools-d2a4fd4/` contains the deployed scripts/docs, prelaunch identity
files, collector command files and `telemetry-p1.log` / `telemetry-a1.log` on
their respective hosts. Preserve tool hashes/version and final logs as provenance.

Local initial snapshot SHA256 (not checksums of later remote files):

| Local JSONL | SHA256 |
|---|---|
| `night-8h-d2a4fd4-pid295233/samples.jsonl` | `bd581004755946d0408e700cac3b788ff659cefd9b77891b28812bc33daf846d` |
| `night-8h-d2a4fd4-pid1173544/samples.jsonl` | `84b7bedd2bd2b88ac695160cbf30f4d3185cee33738d8a6d53ea7f9d9e4c47ab` |
| `night-canary-d2a4fd4-pid295233-r2/samples.jsonl` | `21f772c9dee1103c8e91c62deff512f2990165d1434816a34c986306e0218dae` |
| `night-canary-d2a4fd4-pid1173544-r2/samples.jsonl` | `3cfd8c23848efb6f41637322ebf7d0131bb9c7b64b676c25df961ebdfc5c854a` |

## Redundant derived files eligible for later cleanup

After primary evidence export is verified and required final summaries retained:

- Each sparse session's `scheduler-221508.decoded-0-0.json.gz` is a regenerable
  analyzer cache (P1~7.8MiB, A1~11MiB remotely at last inspection). A partially
  transferred local cache is not primary evidence.
- Each `scheduler-summary.json` (P1~10.1MiB, A1~7.5MiB) contains derived timelines
  and per-thread states; redundant copies can be removed after retaining one
  verified full export plus compact results. Regeneration needs raw scheduler
  data, capture sidecar, and the pinned analyzer, not just compact JSON.
- Full `canary-compare-finite.json` / `baseline-compare-finite.json` and old
  canary `analysis.json` are derived from JSONL/manifests. They can be regenerated
  with the relevant comparator version; old rejected outputs are optional bug
  evidence. Keep their hashes/provenance when retaining only compact results.

This identifies cleanup candidates; no deletion or host cleanup was performed.
