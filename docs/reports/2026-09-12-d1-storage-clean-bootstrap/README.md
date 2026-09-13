# D1 clean bootstrap and artifact reclamation — 2026-09-12/13 UTC

## Operator decision

The operator judged the heavily lagged D1 run unsuitable for continued recovery,
selected a clean bootstrap, and explicitly requested maximum reclamation of the
old snapshot base and profiling/debug intermediates. D1 decisions were already
delegated for the storage investigation. The task-specific command implementation
is retained as `cleanup.py`; it is dated evidence, not standing authorization.

## Stop and identity

PID598458 was running `/home/bm/prototype/target/release/bm` in tmux
`bm-storage-measured-1`. Running and checkout executable device/inode both matched
65027:689548. Checkout d2a4fd4 plus runtime diff SHA256
`fdd5245e6d872896f6c1763f0c4eae707c37f02bf5f0335af91fc7211e7a4cf0`.
`make stop` from that unchanged checkout returned bm exit0 and verified the clean
checkpoint. The retired store's checkpoint was446527555,539,871,011 bytes.

The temporary I/O benchmark checkout's entire source diff matched the local
preserved source (`bc4abe534350b147865598de6ddd3ad9a39c2cf08878f25547b8be5cd01acbff`)
before removing that worktree. No bm, Cargo, rustc, perf, write-shape benchmark or
yello-diff process remained when cleanup started.

## Reclamation

The [cleanup receipt](storage-cleanup-20260912T235656Z/cleanup.json) records every
selected path, allocated bytes, completion flag, source identities, checkpoint
header, before/after filesystem usage and memory endpoints.

| Removed | Allocated bytes |
|---|---:|
| Default old ledger: snapshot base, delta, indices and shred spool |586,841,518,080 |
| Old logs, raw profiles/decodes, synthetic benchmark stores/files |16,013,561,856 |
| Main checkout debug artifacts |8,247,091,200 |
| yello-diff build artifacts |929,255,424 |
| Temporary benchmark worktree including its build artifacts |see receipt |
| Stale BM test stores and parity outputs on `/tmp` |6,845,440,000 reclaimed tmpfs bytes |

Snapshot archives were already absent. The source checkout, gated release build,
dependency/toolchain caches and compact evidence were retained.

Root filesystem available space increased from412,432,588,800 to
**1,024,843,214,848 bytes**: **612,410,626,048 bytes reclaimed** (612.4GB decimal).
Root usage fell from61% to2%. RAM-backed `/tmp` usage fell from6,845,444,096 bytes
to4096 bytes. At23:59:12UTC, MemAvailable was32,555,606,016 bytes out of
33,653,682,176 total, before the new bootstrap populated memory and disk again.

Compact manifests, capture metadata, benchmark result JSON, source diffs and the
last64KiB of each old run log occupy3,940,352 allocated bytes under
`/home/bm/.blockmachine/evidence/storage-cleanup-20260912T235656Z`, copied alongside
this report. Full old raw perf recordings, decode intermediates and run logs
were intentionally removed. Historical reports' raw-recovery paths describe
their observation time and are no longer available on D1. Existing local rendered
reports, exported profiles and the completed write-shape fixture remain available.

## Identified test-memory leak and fix

The6.85GB tmpfs inventory was BM observer/stake-driver fixture stores left by
three completed gate processes. Source inspection identified four driver tests
that omitted writer join/directory cleanup and an observer helper that deliberately
forgot its flush-worker handle and left directories behind. This is a concrete
source of host memory pressure, separate from the previously unattributed growth
of the running replayer's anonymous heap. It does not retroactively attribute all
earlier memory growth or prove a replay speedup.

Local fixes join/drop the driver fixtures and give observer fixtures an owned
temporary directory with ordered writer shutdown. A lifecycle regression verifies
directory removal. Observer16 and driver69 focused tests passed; the dedicated
temporary directory was empty after driver tests. Full local `make gate` then
passed (replay448 passed/2 ignored, store46). Only two small parity NDJSON outputs
remained in its temporary directory, not account stores. Initial compilation
identified a missing test-only tempfile dependency; the existing locked3.27.0
version was declared without changing package versions. These test-only fixes
are local; the fresh D1 process uses the already-gated runtime below.

Future D1 gates for this task will use a dedicated disk-backed TMPDIR under
`/home/bm/.blockmachine`, with its generated contents removed after the gate and
test processes finish. This prevents fixture leftovers from consuming replay RAM
even before the fixture fix is installed in the next stopped/gated checkout.

## Fresh run

- Started23:59:14UTC on2026-09-12, PID616245, tmux `bm-storage-fresh-1`.
- Log `/home/bm/.blockmachine/logs/bm-20260912T235914Z.log`.
- Same d2a4fd4+runtime patch identity, default Makefile paths/flags, plus
  `EXTRA_FLAGS=--fresh-snapshot`; write-shape tracing is disabled.
- Normal network discovery selected the advertised full446557272 / incremental
  446560272 snapshot identities. Exact downloaded/verified identity remains to be
  confirmed at handoff; discovery alone is not verification.
- At00:12:54UTC on2026-09-13, the full stream was82.2% downloaded at~127.6MB/s,
  extraction~512MB/s, and967M records scattered. RSS~5.93GB. A preceding SSH
  observation timed out; bounded reconnect succeeded with the same live process.
- At00:22, new bootstrap output had brought root filesystem usage to56%, with
  456,965,783,552 bytes available; `/tmp` remained4096 bytes. Reclaimed capacity is
  intentionally being used for the fresh store.

Snapshot verification, replay entry and the fresh low-lag storage baseline are
still pending. No new engine or sustained performance acceptance is claimed.
