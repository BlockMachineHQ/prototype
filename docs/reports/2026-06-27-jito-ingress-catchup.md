# Mainnet host run: Jito ingress cold-start catch-up (2026-06-27)

First end-to-end host run on the **`--ingress jito`** path from a fully wiped
state, with the **W2 base read cache landed**. Goal: stand up the
jito-shredstream-proxy + `bm` fresh and answer one question — **can replay catch
up to the live tip?**

Short answer: **no, not on this box in this (congested) region — but it is now
close.** Replay tracks the tip at ~**0.95×** cluster rate (was ~0.23× in the
`2026-06-20` soak), with **zero bank-hash mismatches**, and — unlike 2026-06-20 —
**no hard stall**: repair took over from the spool seed cleanly and the frontier
advanced past it. The gap simply doesn't close because replay stays a hair under
cluster pace on heavy slots.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GB RAM**, single
  virtual disk (`vda4`, 932 GB free). No swap.
- **Ingress:** Jito ShredStream. Two processes, separate tmux sessions, logs live
  in-pane (no `tee`/pipe):
  - `shredstream` — `jito-shredstream-proxy shredstream --block-engine-url
    https://mainnet.block-engine.jito.wtf --auth-keypair ~/.config/solana/id.json
    --desired-regions frankfurt,amsterdam --dest-ip-ports 127.0.0.1:8001
    --src-bind-port 8000 --public-ip 152.53.86.48`
  - `bm` — `GOSSIP_HOST=152.53.86.48:8002
    RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn
    ./target/release/bm --ingress jito --jito-bind 127.0.0.1:8001`
  - Port map (conflict-free): proxy public ingress `:8000` → loopback
    `127.0.0.1:8001` (= bm `--jito-bind`); gossip on `:8002` (8001 is the loopback
    dest, so gossip can't reuse it); metrics `:9100`.
- **State:** `~/.blockmachine` wiped → forces the network-fetch + parallel-spool
  bootstrap.
- **Clocks:** all times UTC (bm logs and the sampler agree this run).
- **Instrumentation:** a 30 s `/metrics` + pane sampler → `/tmp/bm-monitor.log`
  (`tmux` session `mon`).

## Bootstrap — clean

| Phase | Window (UTC) | Result |
| --- | --- | --- |
| Discovery + download | 16:28 → 16:41 (~13 min) | full snapshot **~116 GB** (115,824,276,200 B) @ ~123–150 MB/s avg; incremental 484 MB. One transient dip to ~0.6 MB/s self-recovered (watchdog floor is 200 KB/s, never tripped). |
| Unpack | 16:41 → ~17:01 (~20 min) | phase A scatter **~1.13 B accounts** @ ~1.77 M/s, concurrent tar-extract @ ~736 MB/s, phase B per-shard sort→SST (load ~17/12, CPU-oversubscribed — normal). |
| **Hand-off** | ~17:01 | bank `bank_slot = 429272379` (full `429225248` + incremental → `429272379`); **spool seed ≈ 4963 slots** (429272380 → 429277342) handed to the feed. |

The snapshot is a **full+incremental pair** (`incremental-snapshot-429225248-429272379`),
so the reconstructed bank lands at the *incremental* slot `429272379` — exactly
where the live spool began. **There is no historical `[snapshot, tip]` gap** to
backfill; that earlier worry was unfounded.

## Fidelity — clean

```
bankhash_matched     = 5469
bankhash_mismatched  = 0
bankhash_cluster_only = 0
```

**5469 consecutive post-snapshot slots, zero mismatches**, reconciled free against
the vote oracle. Bit-faithful replay holds on the jito path.

## Catch-up — where it stands

Replay ran **~17:01 → 17:55** (~54 min), advancing `429272379 → 429277784`
= **~5405 slots**. Three regimes:

**1. Startup confirmation-stall (~17:01 → 17:09, ~3.5 min, `sps=0`).** The frontier
sat at `429272379`: its child `429272380` was `on_disk=true` but `subtree_stake=0`
vs the 52% gate, because a shred gap just above the frontier
(`first_gap_above_frontier=429272413`) severed the connected subtree
(`heaviest_tip=429272412`) from the cluster's vote-blocks above it. Repair closed
the gap, the subtree re-linked, the gate released, and the frontier broke free —
**benign, as the feed's own log says.**

**2. Spool-backlog drain (17:09 → ~17:50), compute-bound.** `sps` ramped
**1.6 → 2.4** as the read cache warmed and parallelism rose; `buffered_slots`
drained 4963 → ~0. Per-slot breakdown on a congested 16-slot window (~1300 tx/slot):

| stage | per 16-slot window | note |
| --- | --- | --- |
| `execute_ms` (parallel wall) | 3930 ms | only **2.0×** parallel |
| `take_slot_ms` (deshred, serial) | 2092 ms | ~131 ms/slot |
| `sanitize_verify_ms` | 1028 ms | serial-ish |
| finalize+commit+apply | 842 ms | serial |
| `svm_load_ms` | 2017 ms | `load_fraction` 0.29 → later **0.18** |

`dag_ceiling` 2.5 (later **4.16**), `parallelism_ceiling` ~2.0–2.75,
`base_cache_hit` **85.8%**. Only **6/12 cores busy** — **dependency-bound, not
disk- or CPU-bound** (the opposite of 2026-06-20's serial cold-load).

**3. Repair-fed steady state (17:50+), the real test — passed without stalling.**
When the frontier reached the spool top (`max_slot = frontier+1024` rose above it),
the live proxy stream was useless (see below) so the window had to come from
**repair**. Repair engaged hard: `completed_total` **75 → 571+**, `inserted_total`
→ **788k**, `requests_sent_per_tick` ~1800, 3000+ verified peers. The frontier
advanced *past* `429277342` with `buffered_slots` pinned at ~1–3 (just-in-time
fill). **No hard stall** — the repair-gap/peer-decay deadlock of 2026-06-20 did
**not** recur.

### Trajectory (lag = tip − frontier)

```
17:01  sps 0.0   lag 4988   (confirmation stall)
17:09  sps 1.6   lag 6158
17:25  sps 2.0   lag 7158
17:40  sps 2.2   lag 7416
17:55  sps 2.25  lag 7640   catchup_eta = inf
```

`lag` grew **monotonically** 4988 → 7640. Steady state: replay **~2.25 sl/s** vs
cluster **~2.36–2.56 sl/s** → deficit **~0.1–0.3 sl/s**, `catchup_eta_seconds = inf`.

## Why the live proxy stream can't help (by design)

During cold-start the prefilter accept-window is `[root, root+1024]`
(`feed.rs:639` stamps `set_max_slot(slot+1024)` on every commit). The live tip
sits ~7600 slots above the frontier, so **every live shred the proxy forwards is
discarded as "slot above window":**

```
bm_prefilter_slot_above_window_total = 21,716,733  (≈ 99.96% of discards)
bm_prefilter_discarded_total         = 21,725,313
```

This is intentional — the metric is literally documented as *"wasted live-tip
ingest during catch-up"* (`lib/shred/src/metrics.rs:29`). The consequence: in this
regime catch-up is **gated entirely by repair** pulling `[root, root+1024]` forward
as the root advances. Slots between the spool top and the live tip were forwarded
by the proxy *when live* (and dropped as above-window then); the proxy never
resends, so only repair can supply them. Repair does — but at ≈ cluster pace, not
faster, so the gap holds rather than closes.

## Root cause & comparison to 2026-06-20

| | 2026-06-20 (turbine, pre-cache) | 2026-06-27 (jito, W2 cache) |
| --- | --- | --- |
| Replay rate | 0.57 sl/s | **~2.25 sl/s** (~4×) |
| Bound by | serial cold account-loads (disk) | **dependency-level critical path** (execute 2× of 2.5–4× ceiling; serial deshred+sanitize) |
| `base_cache_hit` | n/a (no cache) | **85.8%**, `load_fraction` 0.18–0.29 |
| Live-shred clip | unhandled → repair blind-spot → **hard stall** | by-design; **repair takes over cleanly, no stall** |
| vs cluster (~2.5 sl/s) | ~0.23× — diverges fast | **~0.95× — diverges slowly** |
| Fidelity | 8398 slots, 0 mismatch | 5469 slots, 0 mismatch |

The W2 read cache removed the disk-bound serial-load ceiling, and the catch-up
plumbing (repair forward-gap targeting, repair-through-clip) now holds. What
remains is a **dependency-bound execute path on congested slots**: execute
parallelism realizes ~2.0× against a 2.5–4× ceiling, and serial `take_slot`
(deshred ~131 ms/slot) + `sanitize_verify` add ~200 ms/slot that does not overlap
execute. With ~half the cores idle, the box has headroom replay can't yet use.

## Bottom line

**bm does not catch up here**, but it is no longer collapsing — it tracks the tip
at ~0.95× cluster rate with perfect fidelity and no stall, lag ~7600 slots
(~50 min) and creeping. Closing the gap needs replay to clear ~2.5 sl/s *sustained*
in congested regions, which points at the remaining throughput levers in
`docs/design/agave-parity-throughput.md`:

1. **W3 overlap-verify** — hide `take_slot`/`sanitize_verify` behind `execute`
   (the ~200 ms/slot serial tax is the cheapest win).
2. **W4 unified scheduler** — push realized execute parallelism from ~2.0× toward
   the 2.5–4× DAG ceiling (the idle 6 cores).
3. **W5 cross-slot pipeline** — overlap adjacent slots' load/execute/commit.

Lighter-traffic regions (the documented 3.45 sl/s point was ~half the tx/slot)
would already clear cluster pace; this run happened to land in a congested stretch
(~1300–2600 tx/slot).

## Artifacts (on the host)

- tmux sessions `bm`, `shredstream`, `mon` (live at time of writing).
- `/tmp/bm-monitor.log` — 30 s metric+pane samples (UTC).
- `/tmp/start-bm.sh`, `/tmp/start-shredstream.sh`, `/tmp/bm-monitor.sh` — launchers.
- `bm` Prometheus endpoint: `152.53.86.48:9100/metrics`.
</content>
</invoke>
