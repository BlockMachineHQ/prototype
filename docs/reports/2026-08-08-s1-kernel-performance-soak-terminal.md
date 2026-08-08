# S1 Linux 6.12 performance-soak terminal

**Date:** 2026-08-08 UTC  
**Host:** `bm-eu-s1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM  
**Commit:** `b800de5`  
**Binary SHA-256:**
`d9e75009e98096b96fbbfd8beb442516b03b995da72e0d35cfc6f5d2fd6e9e77`  
**Start:** 2026-08-08 16:44:45 UTC  
**Exit:** 2026-08-08 17:11:37 UTC  
**Duration:** 26 minutes 52 seconds  
**Result:** FAILED, duplicate fleet identity; guard did not fire

## Terminal Condition

The intended six-hour soak ended early when P1's automatically started bm
joined gossip with the same fleet identity. At 17:11:31 S1 logged Agave's
`duplicate running instances of the same validator node` error for
`LGQ9…SjM1`; bm exited six seconds later with status 1. The one-shot guard then
observed that bm had already exited and returned success with the explicit
message `bm exited before a guard threshold`.

This was not a memory, disk, timer, kernel, bank-hash, or replay-fatal stop.
There was no kernel OOM/I/O/watchdog event. The service did not restart. Because
the exit bypassed bm's graceful shutdown path, the store remains dirty but not
poisoned and will restore durable generation `437973281` if reused.

## Last Synchronized Evidence

The last complete replay-feed sample preceded the duplicate-instance error by
six seconds:

| Metric | Value |
|---|---:|
| Executed frontier | 437,973,350 |
| Durable frontier | 437,973,281 |
| Gossip-vote tip | 438,032,931 |
| Replay lag | 59,581 slots |
| Replay throughput | 3.791 slots/s |
| Tip rate | 2.364 slots/s |
| Bank hashes | 15,346 computed = 15,344 matched + 2 pending |
| Reconciled mismatches | 0 |
| Resident shred bytes, last adjacent sample | 5,748,563,169 |
| Shred prefetch faults | 0 |
| On-disk shred overflow | 0 |

Every observed channel-drop counter was zero and the flush worker had published
generation `437973281` in 8.304 seconds. Nineteen slots logged after the final
synchronized sample (`437973351..=437973369`) are excluded from the accounting
claim. Across the bounded run, lag fell from 61,595 to 59,581 slots while the
terminal smoothed replay rate exceeded the tip rate.

systemd recorded a 30.4-GB peak charge, which includes mapped file cache and is
not an anonymous-RSS measurement. The run was too short to establish a stable
memory slope, complete the six-hour soak, or close any 32-GiB, restart,
epoch-boundary, fidelity-coverage, or promotion gate.

## Disposition

S1 remains stopped. It must not be restarted while P1 bm is active unless one
host is assigned a distinct approved identity. The P1 rollout report records
the production host's independent acceptance.
