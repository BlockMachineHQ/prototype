# Fresh cold-bootstrap handoff — 2026-09-11

## Operator decision

The operator requested ending both large-gap runs, clearing their current
stores and starting fresh cold bootstraps. Used supported `make stop`, then
removed only each host's current `/home/bm/.blockmachine/ledger`. Snapshot
archive directories were already absent. Logs, profiles and metric captures
were retained under `/home/bm/.blockmachine/logs`.

## Retirement

Both hosts were verified clean at `bc2f8ef648687b84e7a2967ce3c26754d31c8219`.
At 03:37:17 UTC, `make -C /home/bm/prototype stop` sent one direct SIGTERM.
Both returned status 0 and verified clean checkpoint publication. No forced
termination or signal escalation was used.

Before deletion, verified no bm process, no dirty/temp checkpoint marker, a
nonempty resume marker and successful run-log exit. Recorded checkpoint hash,
size/header, known store metadata, revision and final log excerpt in JSON:

| Host | Retired checkpoint SHA-256 | Evidence file in `logs/` |
|---|---|---|
| P1 | `53952bf414c201008519b1a66e76b437990feda5fb42b2450c33a1104e07994c` | `retirement-bc2f8ef-20260911T0337-p1.json` |
| A1 | `7e1217b06316dc3d11fa7464b8ae44e4a9488c6bd6c2fbffcc7d92c7f3b15424` | `retirement-bc2f8ef-20260911T0337-a1.json` |

The JSON was reread and checked before removal. Each ledger occupied about
539 GiB. After removal, available disk was 975,476,527,104 bytes on P1 and
1,960,573,337,600 bytes on A1. The retired state files are no longer reusable;
the JSON preserves identity evidence, not a recoverable copy of the stores.

## Fresh launches

Both remain on the same previously Linux-gated `bc2f8ef`; no checkout update.
`make run` completed its locked release build and launched with
`EXTRA_FLAGS=--fresh-snapshot` and the usual Makefile flags.

| Host | PID | tmux | Run log in `/home/bm/.blockmachine/logs/` |
|---|---:|---|---|
| P1 | 1490920 | `bm-p1-bc2f8ef-cold` | `bm-20260911T034030Z.log` |
| A1 | 1817106 | `bm-a1-bc2f8ef-cold` | `bm-20260911T034029Z.log` |

Executable: `/home/bm/prototype/target/release/bm` on both. Verified actual
command lines include `--fresh-snapshot` and default ledger/snapshot paths.
Both use `BM_PROGRAM_CACHE_MULTIPLIER=3` (2.625 GiB compiled payload within
the unchanged 8 GiB total retained cap). P1 additionally uses
`BM_EXPERIMENTAL_BYTE_CACHE_RANKING=1`; A1 retains default ranking. These
specific environment values were checked against the running processes.

Launch commands, inside tmux with working directory `/home/bm/prototype`:

```sh
# P1
BM_PROGRAM_CACHE_MULTIPLIER=3 BM_EXPERIMENTAL_BYTE_CACHE_RANKING=1 \
  make run EXTRA_FLAGS=--fresh-snapshot

# A1
BM_PROGRAM_CACHE_MULTIPLIER=3 make run EXTRA_FLAGS=--fresh-snapshot
```

Discovery selected the same snapshot pair independently:

- Full slot `445956645`, hash `6ChVZg3HHeSKS4UPwthaREiPSzxDKbEBLAb1KahHxtth`.
- Incremental slot `446056509`, hash `5zyYvWimsoexDaccbuAj3adJzJx3xKkqxvaeWcSVupsM`.

At 03:41:54 UTC, both processes were live with streaming download and extraction
advancing. P1 reported full download 8.2%, approximately 215 MB/s, extraction
40,248 MB; A1 8.5%, approximately 189 MB/s, extraction 40,947 MB. These are
bootstrap observations; image verification, initialization and fresh-run replay
throughput are not yet established.

## Performance acceptance and local work

The prior runs improved, but sustained >=3.333 slots/s on both remains open.
See the [continuation evidence](2026-09-11-catchup-continuation.md) for profiles,
landed patches, paired samples and measurement limitations. Growing oracle
unreconciled counts also remain an open correctness-coverage observation despite
zero bank-hash mismatches in the sampled windows.

A shared-read stake-rebase candidate remains **local, uncommitted and undeployed**
in `driver.rs`, `feed.rs`, `frozen_banks.rs`, `observer_root.rs` and `stakes.rs`.
Its focused replay suite passed (468 passed, 4 ignored); the retained benchmark
showed local multi-worker gains. It still requires parent review/full workspace
gate and live validation. It is not responsible for any reported live gain.
The concurrent dashboard commits also do not change the running bc2f8ef binaries.
