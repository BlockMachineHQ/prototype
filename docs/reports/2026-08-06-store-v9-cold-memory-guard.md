# 2026-08-06 - schema-v9 cold run and memory-guard stop

Status: **PASS for schema-v9 streamed-generation publication, exact bank-hash
agreement among oracle-reconciled slots, and a clean resource-guard stop; FAIL
for the 32-GiB memory envelope.** This report does not close Backlog #34 or #36
and does not claim a 48-hour soak.

## Provenance

| Field | Value |
|---|---|
| Host | Nuremberg, 12-vCPU AMD EPYC 9645, 32 GiB RAM, no swap |
| Candidate | `fix/store-v9-critical @ 62f04221662235d1786797e16bcc3e9b06855e2a` |
| Binary | `/home/sol/bins/bm-store-v9-62f0422` |
| Binary SHA-256 | `6ad104aef526e04a37241715233f78200ce2870de9379bd62e87dd7db11871f3` |
| Allocator | jemalloc |
| Ingress | Jito loopback plus UDP repair |
| Read cache | 8 GiB host override |
| Checkpoint interval | 512 slot IDs |
| Snapshot pair | `437345464+437385000`, selected by 22 peers |
| Root | `/home/sol/.blockmachine/store-v9-62f0422-cold-20260805` |
| Start | `2026-08-05T13:10:22Z` |
| Stop | guard SIGINT at `2026-08-06T16:46:56Z`; rc=0 at `16:48:34Z` |

The external monitor sampled process memory, cgroup charge, state-file size,
and disk runway every ten seconds. Its authorized one-shot guard sent SIGINT
when host `MemAvailable` fell below 4 GiB. It never restarted bm.

## Result

The run completed a fresh pure-pipe snapshot build, caught the vote tip, and
held it for about 23.5 hours. No deliberate ingress interruption or lag
injection occurred. The Jito proxy remained running, and no shreds were cut off.

Last synchronized accounting before shutdown was:

```text
226172 computed = 226154 matched + 17 explicitly unreconciled + 1 pending
mismatched = 0
```

There were zero fatal flags, ingest/channel drops, disk-prefetch faults, and
bank-hash mismatches. The guard stop was not an OOM: Linux emitted no OOM event,
bm received SIGINT, published a final clean schema-v9 generation at bank slot
`437614382`, cleared the dirty marker, and returned `rc=0`.

## Timeline

| UTC | Event |
|---|---|
| Aug 5 13:10 | Fresh process start |
| Aug 5 ~14:00 | Catch-up reached the tip |
| Aug 6 13:29-13:30 | Last sustained `lag=1` samples |
| Aug 6 13:27:54 | Generation time stepped from 12-15 s to 21.8 s |
| Aug 6 13:32:36 | Next generation took 24.9 s; lag began widening |
| Aug 6 14:00 | Lag 1,071; flush queue 64; resident shreds 1.52 GB |
| Aug 6 16:40 | Lag 5,475; flush queue 64; resident shreds 8.33 GB |
| Aug 6 16:46:56 | Guard fired at 4,114,780 KiB available |
| Aug 6 16:47:35 | Generation `437614312` published in 8.48 s |
| Aug 6 16:48 | Final clean generation `437614382`; rc=0 |

## Schema-v9 disposition

Schema v9 fixed the failure classes it targeted:

- 442 streamed COW generations published without the v8 multi-copy allocation
  spike.
- Final `state.bin` was 406,025,535 bytes, versus 903,063,205 bytes in the July
  v8 control.
- Delta allocation accounting ended at 695,917,049 allocations and 687,228,342
  reuses; base-absent deletes no longer remain as permanent tombstones.
- The final delta had 2.90 GB live record bytes, 3.78 GB occupied slab bytes,
  11.60 GB mapped capacity, and only 116 MB pending-free bytes.
- Generations continued to publish under pressure. The terminal position was
  not the recurrent v8 `durable + 512 + 64 + 1` OOM alignment.

This is sufficient implementation evidence to retain schema v9, but not a
memory-envelope pass.

## Remaining failure

The run exposed a throughput-to-memory feedback loop.

Periodic generation work remains synchronous on the overlay flush worker. As
the generation grew to roughly 376-405 MB, generation service time abruptly
rose from 12-15 seconds to 22-26 seconds. At the cluster's roughly 2.4 slots/s,
a 25-second generation admits about 60 new slots, nearly the complete 64-slot
flush queue. Feed-side checkpoint handoff consequently blocked for seconds at a
time. Under the simultaneous heavier slot workload, replay sustained roughly
1.5-2.2 slots/s while the tip remained roughly 2.3-2.4 slots/s.

The resulting lag remained below the configured 8,192-slot Zone-H width, so all
5,765 buffered slots were deliberately unspillable. Resident shred payload
reached 8.64 GB even though the nominal byte budget was 10 GiB. Anonymous RSS
reached 26,427,480 KiB (25.20 GiB), page tables reached 893,988 KiB (0.85 GiB),
and only 3.92 GiB host memory remained when the guard fired.

Memory had also grown before lag: anonymous RSS rose from about 7.2 GiB after
catch-up to about 13.8 GiB by Aug 6 12:00. The run did not expose enough logical
byte attribution to classify that bounded-state fill versus allocator retention.
The 8-GiB read cache recorded zero evictions, and the hot overlay sat near its
one-million-account cap. Read-cache bytes/entries, hot-account bytes, queued
write bytes, delta-index capacities, generation-pin capacities, and jemalloc
active/resident/retained statistics remain unmeasured.

## Required follow-up

1. Attribute generation time across mmap flush, index serialization, hashing,
   write, fsync, rename, and pin release.
2. Export logical bytes and capacities for the read cache, hot overlay, flush
   queue, delta index/free lists/generation pins, and jemalloc.
3. Remove or amortize the synchronous full-generation duty cycle before another
   long soak; changing the checkpoint interval without measuring pin growth is
   not acceptance evidence.
4. Return the 32-GiB host to the portable 4-GiB read-cache budget.
5. Reduce both Zone-H slots and the shred-byte budget so a multi-thousand-slot
   lag exercises spill and promotion instead of retaining the entire gap.
6. Repeat the fresh >=48-hour gate with a stable final-12-hour memory slope,
   exact accounting, lag recovery, a clean restart, and an epoch crossing.

## Evidence hashes

```text
3fa7136546e5c03ffc15bfe60d8faecf11f19915a762149e17d6ffae89e734a0  record
9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa  exit
05d875ce9fb416e3a4e6f4227b043d59b9ee054aefa05a042dc0925f644e73b6  log
0e58b207f39ba3b334c9bb8a155b7d7444f02152365508823d6eb9a60a893d86  memory.tsv
96888a2c65c8278f24998b442f1c3ae5da0ad8bd771894276492551e156a3030  promlog
6a13a3bb5c85cc753529a17ef31644b5bdf392ba4a77faf852a9e3302c5f1174  latest.prom
4e0b86f1d74b95f6922573fd123c6d353e3c617f46acccb703bc76cd8e1acbf5  guard.log
e1a520910570db2e2bb1bb52ce1c4b6cdb3b95962c3098c7f26b4ae2e515f338  state.bin
```
