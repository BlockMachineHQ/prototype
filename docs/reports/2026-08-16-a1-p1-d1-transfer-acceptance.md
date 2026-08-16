# A1 P1/D1 snapshot transfer acceptance

**Date:** 2026-08-16 UTC  
**Observation revision:** `3a1d45987e455b846de8d416d1b4215edcb69984`  
**A1 closure:** `/nix/store/mn8sqy8xi81hc9gjc4d1i3njfszhid4x-nixos-system-bm-eu-a1-26.05.20260806.445d861`  
**P1 closure:** `/nix/store/p7di3nj4lslcc3n4ish5pfr549a8pjj1-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**Result:** network-only P1 and D1 transfer acceptance passed; provider soak and restart reuse remain open

## Method

P1's `bm.service` was inactive with `RefuseManualStart=yes`. D1 had no bm
process; its unrelated retained tmux session was not running bm. Both hosts
reached A1's source-restricted TCP 8897 surface directly. Before the transfer,
both returned `getHealth=ok`, slot `439733962`, and advertised full
`439649407` plus incremental `439733826`.
P1 used curl 8.21.0 on Linux 6.12.101; D1 used curl 8.14.1 on Debian's
6.12.101 kernel.

The four HTTP requests were serialized in P1-full, P1-incremental, D1-full,
D1-incremental order. Each followed Agave's alias redirect and wrote the body
to `/dev/null`; no snapshot or bm ledger was populated on either consumer.
Full requests used a 25-second bound matching bm's sustained-probe duration.
Incrementals completed inside that bound. The full projection is archive size
divided by curl's bounded average transfer rate.

This is the runbook's network-only estimate. Curl's average includes connection
setup and the first five seconds, whereas bm's internal qualifier discards a
five-second warmup and selects the slowest complete five-second window. The
result therefore establishes endpoint transfer capacity against the 30-minute
ceiling, but is not a claim that bm itself ran source qualification, extraction,
base-index construction, or store open.

## Results

Both full requests resolved to the same immutable object:

`snapshot-439649407-De9Ly4hEmkHX2W2qL3YEnbiq7XTcVnTH9jh7Tr7QNxka.tar.zst`

Its HTTP `Content-Length` was `109787136361` bytes. Satisfying the 1,800-second
ceiling requires at least `60992854` B/s (58.167 MiB/s).

| Host | Sampled bytes | Elapsed | Average rate | Full projection | Margin over required rate |
|---|---:|---:|---:|---:|---:|
| P1 | 3,905,155,320 | 24.999 s | 156,212,317 B/s (148.976 MiB/s) | 702.807 s (11m43s) | 2.561x |
| D1 | 4,809,080,832 | 24.999 s | 192,368,996 B/s (183.457 MiB/s) | 570.711 s (9m31s) | 3.154x |

The expected curl status for each bounded full request was 28 after HTTP 200;
the reported byte count and rate remained valid. Both projections are below
bm's 30-minute qualification ceiling and therefore also below the 35-minute
active-transfer tolerance.

The incremental alias advanced while snapshots continued to be produced. Both
tests resolved to the same then-current immutable object:

`incremental-snapshot-439649407-439734026-6o49hzZ2i9bzzoeoDUsQsJd98Mip83nJDZk8Y2X3Diqc.tar.zst`

| Host | Archive bytes | Elapsed | Average rate | Outcome |
|---|---:|---:|---:|---|
| P1 | 724,260,679 | 5.195 s | 139,410,524 B/s (132.952 MiB/s) | complete, HTTP 200 |
| D1 | 724,260,679 | 3.597 s | 201,378,467 B/s (192.049 MiB/s) | complete, HTTP 200 |

## Post-check

At `23:12:10Z`, both consumer paths still returned `getHealth=ok`, slot
`439734336`, and advertised full `439649407` plus newly produced incremental
`439734226`. A1's Agave service remained active and running with original PID
`3481`, active timestamp `2026-08-16 12:34:20 UTC`, and zero restarts.

The post-check observed `63,806,193,664` bytes current service memory,
`65,921,609,728` bytes service-lifetime peak memory, and `1,211,015,168` bytes
host swap in use. No immediately-before-transfer resource sample was taken, so
none of those values is attributed to the bounded reads. Sustained production,
restart reuse, and the provider's long-run memory/disk envelope remain open.
