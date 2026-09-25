# D1 Turbine / RAM-first profile — September 22, 2026

## Identity and delivery

Operator requested `make profile`, SCP of the HTML to `../profiles`, opening it,
and a results summary. No runtime stop, restart, rebuild or checkout change was
performed. Target PID **4078178**, tmux **`0:1.1`**, Turbine UDP 8003, public gossip
`152.53.86.48:8002`, `--ram-first-store`, 4 GiB record budget.

Checkout: `4cd92856c1c7b0076687b3d5ca07c843000b5714`; implementation is `b35bce7`.
Running and checkout executable SHA-256 both remained
`422a29ae32246f6dcae5b24d1a25e1177d52e0c732d89e13beec451dc771bef4`.

Successful session:
`/home/bm/.blockmachine/logs/profile-20260922T180948Z-bm-eu-d1`.
Ran `make profile PROFILE_SECONDS=5`, then `make profile-export` and
`make profile-render`, both with that exact `PROFILE_DIR`.

SCP copied the self-contained HTML and numeric summary to:

- `../profiles/d1-ram-first-turbine-20260922T180948Z.html`
- `../profiles/d1-ram-first-turbine-20260922T180948Z-summary.json`

macOS `open` succeeded. Local/remote HTML SHA-256 matched:
`3d13d04c8712ae765376f4d446ee82e77be2567634e1d07860dc605104fd83c0`.

## Capture failure and limits

The initial default `make profile` session, `profile-20260922T180739Z-bm-eu-d1`,
completed its 30-second baseline but failed the joint step. The switch-stack
file reached 407,215,717 bytes, exceeding the 384 MiB per-capture limit; the
bounded shutdown helper raised `Cannot identify exact perf collector to stop`.
No recorder remained on inspection. This failed joint capture was not used for
the delivered report. Its artifacts were preserved and BM was left running.

The shorter retry completed baseline, CPU, scheduler, switch-stack and memory
capture with return code 0 and no recorded bound stop. Actual CPU sample span:
**4.976 s**, **1,088 samples**; scheduler span **5.010 s**. Collector startup and
finalization extend the CPU counter envelope to **17.055 s**. Scheduler/switch
logs reported two/three out-of-order events respectively, but no lost-chunk warning.
The analyzer retains transition ambiguity. CPU sample weight was about **73%**
of its comparable process-tick census; relative sampled CPU shares are not an
exact CPU census. These short captures do not establish causal overhead or a
matched performance improvement.

## Measured results, 18:09:48–18:10:12Z

- Unprofiled baseline: **1.994 advanced slots/s**, **5.229 CPU cores**;
  lag **8,223 → 8,231** in 5.014 seconds.
- CPU collector envelope: **2.169 advanced slots/s**, **5.705 CPU cores**;
  lag **8,232 → 8,253** in 17.055 seconds. Tip-rate gauges were around **3.6 slots/s**.
- Zero mismatch and unreconciled-count increments in these windows; no flush error.
  End oracle accounting: **5,829 computed = 5,807 matched + 22 pending**.

### Wall time

The CPU envelope's account is per advanced slot, with periodic counter-boundary
skew; nested scopes and concurrent verification must not be added together.

| Scope/stage | ms per advanced slot |
|---|---:|
| Slot execution | 354.60 |
| Slot sanitation | 14.77 |
| Slot freeze | 11.21 |
| Exposed verification join tail | 0.58 |
| Feed root maintenance | 50.21 |
| Root retirement | 15.65 |
| Root rebase | 13.39 |
| Root preimage work | 3.28 |

Execution dominates the slot scope (about 92%). PoH/signature verification have
separate overlapping elapsed accounts; their large durations are not additive
foreground stalls when the exposed join tail is small.

### CPU and handler states

| Thread group | Sampled CPU share |
|---|---:|
| Gossip | 39.98% |
| Repair | 10.75% |
| Shred processing | 14.52% |
| Transaction handlers | 18.01% |
| Verification | 8.46% |
| Feed/coordinator shared name | 3.95% |
| Flush | 0.09% |

Transaction-handler observed lifetimes: **10.10% running, 3.43% runnable,
83.98% sleeping, 2.33% uninterruptible**, remainder unknown. Most blocked time
matched futex stacks, whose lock/channel/parking ownership is unresolved.
File-backed paging stacks accounted for about 2.32% of handler lifetime.
Sleeping is not proof of missing ready work or a removable scheduling bottleneck.

`sched_yield` appeared in roughly 23.25% of CPU stacks inclusively, and Rayon
`wait_until_cold` in 42.00%; these overlap and are leads for work-pool attribution,
not independent CPU totals. Gossip/repair/shred processing together account for
about 65.26% of sampled CPU, but this capture is not a Turbine-versus-Jito comparison.

### Store and memory

At CPU-envelope end: zero backing writes and evictions, 3,473,420 RAM publications,
3,073,356 superseded dirty generations and 400,064 dirty entries. Record charges
were about 1.665 GB including retired allocations, plus 237.2 MB container estimate
and 16.8 MB encoding workspace. This capture did **not** exercise pressure writeback.

Memory snapshot: **19.50 GiB RSS**, approximately **9.54 GiB anonymous** and
**9.96 GiB file-backed PSS**; no swap. Process major faults increased by 7,027
over the CPU collector envelope. Physical-read counter rose 749,559,808 bytes.
Paging is present, but those counts alone do not identify its critical-path cost.

Some HTML store panels use legacy read-cache/flush counters. In RAM-first mode,
the old successful-write counter means logical RAM adoption, not backing writes;
the separate old read cache is disabled. Use `bm_store_ram_*` and
`bm_store_backing_*` for this mode. The summary above uses the captured raw
endpoints for those metrics rather than the legacy panel interpretation.

## Later live state — separate from the profile

At **21:59:10Z**, the same verified PID/executable remained in phase 9:

- **42,257 computed = 42,109 matched + 117 unreconciled + 31 pending**;
  zero mismatches and flush errors.
- **2,645,640 evictions**, **1,089,653 backing live records**,
  **490,770,207 encoded backing bytes**, **2,600,547 dirty entries**.
- Resident record charges **4,263,545,336 bytes**, retired **16,739,294**;
  container estimate **1,895,714,464**, workspace **16,777,216**.
- RSS **21,007,572 KiB**; lag **23,208**, smoothed replay **2.889 slots/s**;
  direct ingress tip **449506769**.

This later state establishes that live eviction has begun without an observed
flush/mismatch failure. It does not turn the earlier no-eviction profile into
pressure-path evidence. The substantial extra container memory and growing lag
remain evaluation targets. No final drain occurred, so cumulative deferred writes
must not be reported as final eliminated I/O. BM was left running; no perf process
remained at the final inspection.

## Next bounded diagnostic

Attribute handler futex/work-availability waits, gossip/repair work-pool CPU and
the now-active store pressure path. Preserve native scheduling semantics. The
existing profile cannot choose among dependency serialization, lock contention,
empty work queues and I/O-induced waiting. Repair the collector's bounded-stop
failure before relying on larger switch-stack captures.
