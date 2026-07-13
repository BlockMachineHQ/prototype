# Phase-2 COW/oracle host fault smoke

**Result:** PASS for the Phase-2 implementation smoke. This is **not** the
`wip-core` promotion soak: the run did not reach tip, hold tip, or reach the
proactive epoch halt. It did prove live replay with the three frontiers, one
periodic generation, unclean recovery with bounded rollback, persisted pending
oracle state, clean shutdown, and clean restart.

## Build and setup

- Validated source: local `wip-core` `d632efd` plus the Phase-2 worktree patch;
  the exact executable hashes below pin both deployed binaries. The landed source
  is the implementation commit containing this report. Its final pre-commit
  hardening (bootstrap-lifecycle lock, deterministic oracle-vote ordering,
  attempt-all poison evidence, and oracle stake-context binding) is locally
  tested but was not in these host binaries.
- Initial smoke release SHA-256:
  `018f825a00bac51d7f4019d8ea5dbf9be79a35be88c5f7b2fcb6f3056a3d96b2`.
- Final exact-SIGKILL/Jito release SHA-256 (same functional patch plus the final
  clippy cleanup):
  `790c434a8b4b7109068a7dcfd0182f282697ff6c231341221a71f32be8ff1a56`.
- Host: `ssh snapshot`, Nuremberg 12-core / 31 GiB RAM box, no swap, agave
  4.1.1 stack.
- Initial ingress: turbine + UDP repair; isolated identity and
  gossip/TVU/repair/metrics ports. Exact-SIGKILL + continuing run ingress: Jito
  loopback + UDP repair. Both used the default 512 slot-ID checkpoint threshold.
- Store: isolated, clean schema-v8 `meta/` + `delta/`; immutable accounts/base/
  manifest hardlinked from the host's extracted snapshot to avoid allocating a
  second 517 GB copy. Snapshot slot `432670767`, 1,136,826,480 accounts.
- Local gates before deployment: `cargo test --workspace --locked`,
  `cargo build -p bm --release --locked`, `cargo clippy -p bm-store
  --all-targets --locked -- -D warnings`, and `git diff --check` passed.

## Results

### Base sidecars

The first schema-v8 open created all 256 checksummed `.jump` sidecars. It paid
the old one-time index walk: `reopen_ms=258323` (4m18.323s; append-vec mmap was
5.409s). Both subsequent opens used the sidecars:

- unclean reopen: `reopen_ms=4216` (append-vec mmap 2.958s);
- clean reopen: `reopen_ms=3172` (append-vec mmap 2.786s).

### Replay and frontiers

Turbine + repair began replay at `432670768` with an approximately 8.9k-slot
gap. The run reached `432671619`. A representative interval at
`432671532` reported:

- replay throughput 3.33 slots/s vs tip 2.38 slots/s;
- computed 766, reconciled/matched 764, mismatched 0, pending 2;
- computed-unreconciled drops 0;
- executed `432671532`, exact-reconciled `432671531`, durable `432671279`.

The durable frontier was exactly snapshot + 512, proving the first configured
periodic generation published while replay continued. The threshold is a
slot-ID distance, not a strict recovery bound: the 64-request flush queue can add
a later sealed suffix, and skipped slots widen slot-ID distance. Repair
forwarding and window insertion reported no signature failures or insert drops
in the sampled intervals.

### Unclean recovery

The process group was interrupted after replaying slot `432671619`; the dirty
marker remained and no clean-exit record was written. Restart behavior:

- detected an unclean store;
- restored durable generation slot `432671279` (an observed 340 slot-ID rollback);
- restored oracle `pending=2`, reconciled frontier `432671278`;
- resumed replay at `432671280`;
- no bank-hash mismatch or unreconciled age-out.

### Clean recovery

The recovered process replayed through `432671400`, then received SIGINT only
at the bm PID. It published the final generation, removed `dirty`, and exited
with rc=0. The next clean start reopened at `432671400` in 3.172s, restored
oracle `pending=2` / reconciled frontier `432671399`, entered phase 5, and
resumed at `432671401`. A final SIGINT persisted slot `432671402`, removed
`dirty`, and exited rc=0.

### Exact SIGKILL confirmation

The final binary resumed cleanly from `432671402`, entered Jito+repair replay,
and published the next configured generation at `432671914` in 4.904s. At the
sample before the fault, execution had passed `432672021`; counters reported
computed 1238, reconciled/matched 1236, mismatched 0, pending 2, and
computed-unreconciled drops 0. The bm PID then received literal `kill -9`:

- wrapper exit code: 137;
- dirty marker: present;
- restart restored exactly durable slot `432671914` (`reopen_ms=3713`);
- pending oracle state restored with `pending=2`, reconciled frontier
  `432671913`;
- replay resumed at `432671915` with no mismatch/drop.

The recovered final build continues as the named `phase2-soak` tmux run for
longer catch-up/tip-hold observation.

### Continuing-run observation

At 2026-07-13 18:26 UTC, the continuing Jito run was healthy but had not caught
up. It started about 8.9k slots behind; the sampled replay rate was 2.67–2.83
slots/s against a ~2.45 slots/s tip, leaving only ~0.3 slots/s of catch-up margin
and about 8.0k slots of lag. This was execution-throughput-limited, not a replay
or ingress wedge: ~2.8k complete blocks were buffered, `parent_stall=0`, and the
flush backlog was zero.

The same sample exercised disk overflow/promotion (`window_bytes=72,019,040`,
`promotions=1,725`, `prefetch_faults=0`) and reported computed 16,817,
reconciled/matched 16,808, mismatched 0, pending 6, and three
`computed_unreconciled` age-outs. Those three are the new explicit P0-1 coverage
signal working as designed; they are not bank-hash mismatches. The run remains a
throughput/long-churn observation, not a completed catch-up or tip-hold gate.

## Evidence and limits

Remote logs:

- `/home/sol/logs/bm/phase2-crash-run.log`
- `/home/sol/logs/bm/phase2-unclean-recovery-clean-exit.log`
- `/home/sol/logs/bm/phase2-clean-restart.log`
- `/home/sol/logs/bm/phase2-rebuild.log`
- `/home/sol/logs/bm/phase2-jito-sigkill.log`
- `/home/sol/logs/bm/phase2-jito-soak.log`

The schema-v8 checksum protects the serialized state/index/checkpoint envelope;
delta segment bytes are synced before publication but are not independently
content-checksummed by that envelope.

This smoke does not close the full promotion gates. A fresh network snapshot,
complete catch-up, tip hold, explicit repair-only recovery at tip, proactive
epoch halt, longer generation churn, and induced mismatch/ENOSPC fault paths
remain for the long `wip-core` promotion run. `mismatched=0` here means among
oracle-reconciled slots on this binary and slot range; exact coverage remains
explicitly bounded by the 8192-slot retention policy.
