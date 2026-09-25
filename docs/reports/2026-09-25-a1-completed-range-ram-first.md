# A1 completed-range RAM-first restart — September 25, 2026

Operator explicitly requested: collect/copy/open the profile, then `make stop`
and `make run` with `--ram-first-store`.

## Profile and clean stop

The [profile export](2026-09-25-a1-completed-range-profile.md) was already copied
with matching SHA-256 to `/tmp/bm-a1-incremental-replay-20260925T035812Z.html`.
Opened that exact file in a visible browser; reported title was
`bm-eu-a1 flamegraph profile · 2026-09-25`. Left it open.

Rechecked A1's clean checkout at **`85d314f6bc07c845ad5ce9d687d944d174a8e752`**,
PID 1087812, current tmux and matching binary digests. Before stopping, phase 9,
zero mismatch/flush error and reported lag **43** were observed.

Ran `make stop` in tmux from the unchanged `/home/bm/prototype`. At
**04:13:27.339Z**, the old run checkpointed cleanly at **450241245**, followed by
`[bm] exited status=0`. The stop target verified reuse, and inspection confirmed
no running bm, nonempty checkpoint/resume marker, no dirty marker or temporary
checkpoint. Stop log:
`/home/bm/.blockmachine/logs/incremental-ram-stop-20260925T041231Z.log`.

## RAM-first resume

Started from the same unchanged checkout using:

```sh
make run EXTRA_FLAGS=--ram-first-store
```

- Runtime revision: **`85d314f6bc07c845ad5ce9d687d944d174a8e752`**.
- Agave: **`81df517003e157faf79b712424ba2c58550f4fd6`**.
- PID: **1089098**.
- Tmux: **`incremental-ram-run:1.1`**.
- Log: **`/home/bm/.blockmachine/logs/bm-20260925T041406Z.log`**.
- Matching running/checkout executable SHA-256:
  `43628b89b84c55010e074bea68e277a0f29500549f51e29909d8d48eeae9693f`.
- Normal ledger/snapshot paths, default Jito flags, 2,048 shred RAM slots, 2-GiB
  shred RAM, `--read-cache-bytes 4294967296`, plus `--ram-first-store` confirmed
  in the process command line. The flag uses that budget for RAM-first records
  instead of the separate read cache.

Store reopen took **412,849 ms**, finishing at 04:20:59Z; phase 9 was observed at
04:22:06Z. No checkout update, binary change, store replacement or signal escalation
was performed. The prior exact-revision Linux gate remains applicable to this binary;
it was not repeated for a CLI-only restart.

## Bounded live observation and handoff

Metrics at **04:22:31.718Z → 04:23:31.817Z**:

| Quantity | Before | After |
|---|---:|---:|
| Computed bank hashes | 511,810 | 512,178 |
| Exact matches | 511,177 | 511,545 |
| Unreconciled | 618 | 618 |
| Computed pending | 15 | 15 |
| Mismatch / flush error | 0 / 0 | 0 / 0 |
| Reported lag | 2,045 | 1,913 |
| RAM hits | 648,076 | 4,313,566 |
| RAM publications | 108,848 | 968,817 |
| Superseded dirty writes | 84,881 | 852,375 |
| Evictions | 0 | 0 |

Endpoint resident records: 1,021,558,763 bytes; retired records: 14,001,934;
containers: 63,668,224; workspace: 16,777,216. The cache had not reached eviction
pressure, so this is startup/live enablement evidence, not steady-state acceptance
or a performance comparison against the preceding run.

Final identity inspection confirmed the same PID, matching binary digest and clean
checkout. Left running. P1 was not contacted. Documentation-only commits do not
require updating the live checkout.
