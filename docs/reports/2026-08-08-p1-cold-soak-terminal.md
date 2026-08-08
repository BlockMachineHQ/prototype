# P1 Linux 6.12 cold-soak terminal

**Date:** 2026-08-08 UTC  
**Host:** `bm-eu-p1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM  
**Commit:** `7cf6686`  
**NixOS closure:**
`/nix/store/sg0anfzdvr7lcvkn10f7yw7y1axyqr26-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**Kernel:** Linux `6.12.101`  
**Binary SHA-256:**
`1042450c9d494fc41d2a6dcfd824cebb525d7aeaab2169777b840248c91872f2`  
**Start:** 2026-08-08 17:35:04 UTC  
**Exit:** 2026-08-08 21:11:39 UTC  
**Duration:** 3 hours 36 minutes 35 seconds  
**Ingress:** pinned Jito proxy on loopback, Frankfurt + Amsterdam  
**Result:** bounded cold-bootstrap, catch-up, tip-hold, and clean-stop pass

## Result

The operator-authorized zero-state run completed the pure-pipe full plus
incremental snapshot bootstrap, opened a base at slot `438042433`, caught up in
724 seconds after replay-feed start, and reached tip hold. The final synchronized
sample at 21:11:07 UTC was exact:

| Metric | Value |
|---|---:|
| Executed frontier | 438,066,799 |
| Oracle-reconciled frontier | 438,066,798 |
| Durable schema-v9 generation | 438,066,497 |
| Gossip-vote tip | 438,066,816 |
| Replay lag | 1 slot |
| Smoothed replay throughput | 2.384 slots/s |
| Bank hashes | 24,331 computed = 24,329 matched + 2 pending |
| Reconciled mismatches | 0 |
| Explicitly aged unreconciled | 0 |
| Flush backlog / error | 0 / 0 |
| Hot accounts | 1,000,099 |
| Delta alive / capacity | 4.45 GB / 10.07 GB |
| Resident / spilled shreds | 1.89 MB / 0 |
| Prefetch faults / promotions | 0 / 0 |
| Host available memory | 19,212,272 KiB |
| Anonymous pages / page tables | 11,953,356 KiB / 502,516 KiB |
| Filesystem available | 478,405,312,512 bytes |

Every observed running-state channel-drop counter was zero. The process had no
error-priority journal records, no fatal flag, no kernel OOM or I/O event, no
swap, and no restart. Systemd's 30.3-GiB peak charge includes mapped file cache
and is not an anonymous-RSS measurement.

## Shutdown

Systemd sent the declared SIGINT at 21:11:26 UTC. Replay stopped between slots at
`438066838`, producing final accounting `24,370 computed = 24,368 matched + 2
pending`, and published the clean schema-v9 generation seven seconds later.
Systemd recorded a successful exit at 21:11:39; the dirty marker was absent and
both fleet bm services were inactive.

The repair thread counted 14 bounded hand-off drops after SIGINT while the decode
side was shutting down. They occurred after the terminal synchronized health
sample and are shutdown teardown, not running-state loss; they are called out
explicitly rather than folded into the zero-drop claim.

## Classification

This closes the launched run as bounded evidence for cold bootstrap, catch-up,
tip hold, exact reconciled fidelity, and clean schema-v9 shutdown on the Linux
6.12 P1 substrate. It does not satisfy the 48-hour memory envelope, spill and
promotion, repair-only recovery, clean resume, generated/restored epoch boundary,
snapshot trust, or promotion gates. Most importantly, the terminal hot map still
held about one million accounts with an empty flush queue: this is control
evidence for the durable-hot-retention mechanism removed by schema v10, not
schema-v10 validation.

P1 remains stopped after this report so its disposable schema-v9 roots can be
retired before the explicitly authorized schema-v10 cold candidate launch.
