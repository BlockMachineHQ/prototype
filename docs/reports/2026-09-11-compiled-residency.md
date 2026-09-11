# Bounded compiled residency — 2026-09-11

## Authorization and ownership

Operator explicitly authorized the gated ownership change, followed by a fresh
cold-start request and unattended review of retained versus removable work with
special attention to idle CPU. P1 is the first canary; A1 remains a reference
until P1 validation. Payload2.625GiB at8GiB total retained, metadata quota and
publication reserve remain unchanged. Cargo pins and durable schema are unchanged.

Native Agave at f03c7c3 shares a global program cache between banks while batches
retain acquired entries. A bank's existence does not require permanent executable
residency. The bm treatment keeps private visibility indices and historical views,
but changes optional payload ownership:

- Frozen seeds hold weak wrapper references.
- Driver residency holds at most512 strong charged wrappers.
- Mandatory private leases cover exact-parent and discovery imports before native
  entry/receipt exposure, including discovery absent/disabled and receipt-less
  exact-parent seeds. Refusal uses ordinary cold loading.
- Pool eviction cannot refund an active native allocation. Normal and defensive
  poisoned teardown destroy private processors/preparation queues before leases.
- The pool has no pubkey visibility lookup. Expired seeds cannot select a newer
  arbitrary pool version; native historical account/receipt checks remain decisive.

Pool backing, lease records, frozen weak metadata/control blocks and selection
scratch are charged before allocation. Candidate export uses checked bounds from
native V1 insertion counts, not the512 eviction target; tests cover513 real native
versions, removal and reload. Optional selection/output-metadata failure relinquishes
pool ownership while acquired leases survive. No uncharged deferred admission queue.
This is retained ownership accounting, not a bound on all transient JIT memory/RSS.

## Differential proof

96 banks,32-bank history, held old bank and sibling, nine real padded9MiB ELF
incumbents plus a newly hot program. Identical signed inputs and tier3 scaled
84MiB payload quota in all three arms. Ranking history is disabled and noisy cost
EMA normalized equally to isolate ownership.

| Arm | Cold loads including historical probe | ARM JIT | End-to-end wall |
|---|---:|---:|---:|
| Strong frozen-owner control |133|0|2.613s|
| Production treatment |38|0|1.274s|
| Cold reference |232|0|5.002s|

Treatment first newcomer admission occurs at index2, after active leases release,
while old frozen banks remain alive. Timing includes initial invocation/signing,
loading, execution, freeze, sibling and historical work. This is a local fixture,
not a live prediction or production-default ranking benchmark.

The strengthened historical probe invokes incumbent keys[8] from held slot3 in a
new slot99 child with96 ticks. Its exact wrapper, both frozen seeds and original
native allocation are asserted expired in treatment. There is no seeded native
entry or discovery acquisition; exactly one native cold load supplies a verified
receipt matching original historical inputs. Status,777-lamport transfer,5000 fee,
full relevant accounts, parent/sibling state and canonical checkpoint are checked.
Bank hashes agree across bm arms. Independent pinned native Bank covers97 banks/
6207 transactions, statuses and fee-debited accounts including this branch. The
separate duplicate-slot reexecution is not part of the independent native oracle;
cross-genesis bank hashes are not compared.

Production coordinator fixtures at tiers1/3 execute40 banks and reach both applied
and durable root10, with tier3 exercising refusal/cold fallback. Existing upgrade,
close, environment, epoch, migration and root tests use treatment by default;
historical ranking tests explicitly request the legacy ownership control.

## Validation and current rollout

Final `make gate` passed after the historical-probe strengthening:486 replay
passed,7 ignored;46 store passed,1 ignored. Independent ownership review GO;
it identified the historical-incumbent gap that the final fixture now addresses.
No production change was needed for that follow-up. Linux JIT/live validation pending.

Both previous runs clean-stopped at16:49UTC. Current ledger sizes before retirement
were~558GiB P1/~553GiB A1. Evidence JSONs under their logs/ directories:
`retirement-20260911T1649-p1.json` and `retirement-20260911T1649-a1.json`.
Retired state SHA256s:

- P1 `a68dde901baed9cd94657ef3d036f3859b7b888522f6ab7c6e1a42d506f34b3a`.
- A1 `cf2b34e2b1274ce51284c2e48e9b15e778734deb734313fdac38eac56ef32fd8`.

Verified no bm process, clean checkpoint/no dirty/temp marker, exact owned ledger
path and evidence reread before removal. Snapshot directories were absent. Logs,
timelines, profiles and metric histories remain. Post-removal free bytes:
P1 974747664384; A1 1960208384000. P1 candidate Linux gate/fresh launch and A1
84ee9ba fresh reference are selected; launch identities/results will follow.

## Fresh Linux canary

P1 passed full Linux gate and the explicit differential on b844ca7. Actual x86
JIT/cold counts: control133, treatment39, cold232; end-to-end1.599/1.037/2.627s.
The historical-incumbent cold probe and6207 native Bank outcomes passed. The
ARM38 versus x8639 treatment count is recorded rather than equated across hosts.
Logs: `gate-b844ca7.txt`, `residency-b844ca7.txt`.

Fresh processes: P1 PID3124741 in `bm-p1-fresh-residency`, run log
`bm-20260911T170114Z.log`; A1 PID3965989 in `bm-a1-fresh-1649`, log
`bm-20260911T165556Z.log`. Both use `--fresh-snapshot`, multiplier3 and normal
paths. P1 retains byte ranking1, absence caching1 and seed timing1; A1 defaults.
P1 admitted snapshot slot446210234; A1 slot446209634. They are not identical
bootstrap inputs or a one-factor comparison.

Artifacts `sample-fresh-residency-p1-1.json`17:24–17:34UTC and
`sample-fresh-reference-a1-1.json`17:21–17:31UTC measured1.899/2.747 advancement/s,
lag+753/+217. P1 cache admissions10089 versus A1 1106, but cold loads21639/24475
over different bank counts/ranges; this is not a causal speedup. P1 account lookup
389 worker-ms/advanced slot, slot execute387ms and full candidate465ms; A1 lookup
185 worker-ms, execute260ms and candidate320ms. CPU3.16/3.63 logical cores,
major faults899/609 per second. P1 memory/I/O PSI remained elevated after bootstrap.

17:49–17:54 paired second windows measured P1 2.732/s (lag+150), A1 2.509/s
(lag+197), with zero mismatch/unreconciled/prefetch/flush counters at endpoints.
P1 computed3878 = matched3873 + pending5; A1 6454 =6445+9.
No residency tip or throughput acceptance yet. A1 rollout remains held while the
canary's actual CPU-versus-waiting path is measured.
