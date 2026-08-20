# D1 A1-peer diagnostic halted by slot-time guard

- **Date:** 2026-08-19 UTC
- **Host:** `bm-eu-d1`, 12 vCPU, 31 GiB RAM, no swap
- **Code:** `snapshot-peer` code state `201923a`, based on `agave-4.2.1 @ 9069f8c`
- **Branch at launch:** `snapshot-peer @ de9cebd`
- **Binary SHA-256:** `98dd013b3097eca740ab179a54f2d85ef124f9ba1e228e84bcb529b43deeec9d`
- **Run:** tmux `a1-dev-201923a`, launched 11:00:33 UTC
- **Exit:** 11:17:45 UTC, no restart
- **Log:** `/home/bm/logs/a1-dev-201923a.log`

## Classification

This was a deterministic fail-closed halt, not an unexpected replay failure.
During replay-driver construction, `lib/replay/src/driver.rs:731` refused to
continue because a slot-time reduction was active in the snapshot epoch:

```text
a slot-time reduction is active in the snapshot epoch, but bm has no historical
slot-parameter archive; refusing instead of applying one constant to pre-transition
timestamps, inflation, PoH, rewards, and execution limits
```

The process had not replayed or committed a slot. No restart was attempted,
per the run stop policy.

## Bootstrap evidence

- Pinned A1 discovery used exactly one candidate:
  `8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv@152.53.162.73:8897`.
- A1 served full snapshot slot `440149735` and incremental slot `440252343`.
- Throughput qualification reached `108026 KB/s`; the 110,014,643,749-byte full
  archive streamed successfully without landing as a compressed archive.
- Base extraction completed with `1,170,524,912` scattered accounts,
  `1,156,767,363` kept accounts, and `525,753` append-vecs.
- The store opened at bank slot `440252343` at 11:16:21 UTC.
- Manifest stake restoration completed with `1,445,038` captured accounts,
  `6,844` vote accounts, `1,422,498` stake accounts, and zero capture-location
  fallbacks.
- F1 Jito ingress was live during bootstrap; the spool advertised D1 and
  tracked the live cluster tip.
- Disk peaked at approximately 557 GiB used and 410 GiB free; no disk stop
  condition, OOM, mismatch, or prefetch fault occurred.

The pinned A1 snapshot-peer path therefore passed its intended live bootstrap
objective. Replay and oracle matching were not reached because the guard fired
before replay initialization completed.

## Feature activation evidence

The finalized feature account for
`reduce_slot_time_to_350ms` (`iBRL5RuWhw4yqaAZu96RUULHckHTZAoe2b77qaV38JZ`)
reports activation at slot `440208000`, exactly the start of epoch 1019
(`1019 * 432000`). Mainnet therefore changed from the prior 400 ms slot-time
parameter to 350 ms at the epoch boundary.

The prior finalized check at slot `440041338` on 2026-08-18 preceded this
activation and correctly found no account. It was transient readiness evidence,
not an activation guarantee.

The other checked 4.2.1 gates were absent at the relaunch snapshot:

- SIMD-0392 `relax_post_exec_min_balance_check`
- rekeyed `custom_commission_collector`
- `upgrade_bpf_stake_program_to_v5_1`
- `set_lamports_per_byte_to_6960`

## Consequence and disposition

Current-mainnet replay is blocked until bm ports historical slot-parameter
behavior. The required work is now the queue head: derive the effective
parameter history from feature activation state and reproduce its effects on
timestamps, PoH-related state, inflation, rewards, and execution limits. The
ALT rerun and the 48-hour acceptance run cannot proceed before that parity work.

The extracted store at
`/home/bm/runs/a1-dev-20260819/ledger/extracted/db` is complete and was never
mutated by replay. Per the operator's decision it remains stopped and retained
until the post-port relaunch; reopening it requires a separate authorization.
