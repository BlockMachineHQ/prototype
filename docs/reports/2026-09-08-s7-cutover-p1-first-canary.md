# S7 Cutover — First Live Canary (P1)

## Identity

- Revision: `v0.1-observer-cutover @ 8357d8c10aa131635e4492e19846399b825396ba`
  (P1 gate passed the full 693-test suite on this exact tree before the run).
- Launch: operator-started `make run` with default paths (pid 92824,
  2026-09-07T21:50:37Z), `--fresh-snapshot`, F1/Jito ingress, no bank-capture,
  default `RUST_LOG`. Log `bm-20260907T215037Z.log`; store under the default
  `~/.blockmachine/ledger`.
- Snapshot bootstrap: phase A scattered 439,715 append-vecs /
  1,170,489,293 accounts in 487 s (~2.4M accts/s); phase B (shard sort +
  dedup + base index) and the incremental completed without error;
  `admission_root=445173103` at replay start, live tip 445,173,620, ~1,741
  spool slots completed before replay.

## First live cutover mechanics — working

Between replay start (~22:00:12Z) and the halt (22:03:58Z), every new
production path executed:

- Observer-root-writer authority was acquired from the idle rooted bootstrap
  workspace (acquisition failure is fatal; none occurred).
- Retained-only execution ran: `speculative sibling bank frozen
  slot=445173512 hash=DXRfNQmQ… shadow_best=(445173512, DXRfNQmQ…)` — the
  frozen bank equals the vendored-HSF best selection.
- The exact-hash commitment tracker crossed live: `cluster optimistically
  confirmed (exact hash >2/3) slot=445173511`; the vendored HSF marked the
  fork a valid candidate.
- The writer rooted real banks through `apply_root`: applied root advanced
  445,173,328 → 445,173,479 (**151 slots**) with the oracle at
  **152 computed = 152 matched = 152 reconciled, zero mismatch**, zero
  cluster-only, zero unreconciled.
- Shutdown after the fatal was clean fail-closed: no checkpoint published,
  store left dirty/terminal, fatal-evidence quarantine written, exit 1.

## The failure

```text
2026-09-07T22:03:58.790703Z ERROR bm_replay::feed: observer feed failed;
checkpoint refused error=retained account budget exceeded:
requested 8300116, used 8587015926, limit 8589934592
```

`run_speculative_step` (lib/replay/src/feed.rs:2080) turns the approach of
`MAX_RETAINED_BYTES` (8 GiB) into a typed fatal `FrozenCapacity` error when
`retained_bytes >= cap - 1 MiB`. The fatal is pre-cutover semantics: when
speculation was optional and only the canonical latch path could seal and
root, budget exhaustion was a genuine wedge. Post-cutover, retained execution
is the only engine and a drain mechanism exists (root application retires
banks every loop iteration), so the correct behavior at high water is to
defer execution and let roots drain, failing only on a true wedge.

Observed cadence at death: execution 1.5557 slots/s vs tip arrival 2.9064
slots/s (lag 841 and growing, catchup ratio 0.152, ETA inf, 838 buffered
slots), load fraction 0.364, realized parallelism 2.9 on the 12-vCPU host.
The per-execution reservation is payload-sized (observer.rs:312 reserved
8,300,116 bytes for the 1,581-entry slot 445,173,512).

## Quarantine artifact facts

`fatal-evidence-slot-445173479.txt` (8,230,073 bytes): hot index count 0;
delta index live=57,430, tombstones=5,738 (63,168 written), spanning the
whole rooted interval 445,173,328–445,173,479 with the densest slots around
the frontier (445,173,479: 2,354 entries).

## Diagnosis for the next session

Two candidate mechanisms, not yet separated:

1. **Policy (confirmed by code)**: the near-cap fatal must become high-water
   deferral — stop selecting retained work above e.g. 15/16 of the cap while
   `apply_cluster_roots`/retirement keeps draining; resume when pressure
   falls. Typed fatal should remain only for a sustained true wedge (at cap,
   no pending root evidence, no retirement progress).
2. **Accounting (open)**: whether retained charges actually release at root
   adoption + retirement. If they do not, pressure ratchets regardless of
   deferral. Reproduce locally with a shrunken budget (env-tunable cap
   proposed, default unchanged) in the production coordinator test and
   assert `retained_bytes` falls after `apply_root` + `retire`. Also verify
   the per-slot reservation reflects the retained footprint rather than the
   full entry payload.

P1-class hardware (12 vCPU, 32 GB) also cannot close an 800+ slot catch-up
gap at the measured rate; the throughput validation belongs on A1.

## Disposition

The terminal store (529 GiB) and logs were removed at 2026-09-07T22:15:32Z
after the evidence above was extracted from them (no reopen, no repair; the
store was never checkpointed). P1 is idle on the branch with an empty
`~/.blockmachine` (914 GiB free). D1's superseded `headroom-5d03552-d1` root
(6.4 GiB) was removed at 22:15:16Z; that lane's bootstrap was abandoned
mid-download by the operator's rotation to this branch and its pre-rotation
facts remain in the [headroom fix report](2026-09-07-confirmation-headroom.md).
