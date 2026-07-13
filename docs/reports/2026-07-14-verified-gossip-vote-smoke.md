# Verified gossip vote listener — host launch smoke

Date: 2026-07-14 (UTC window began 2026-07-13 23:03 UTC)

Status: **launch smoke PASSED; long soak continues in `vote-soak`.** This is not
the multi-hour wip-core promotion gate.

## Build and host

- Commit: `b5ea3ca97cfab8fe48c7247eb85272e761494d27` (`wip-core`)
- Host: Nuremberg, 12 vCPUs, AMD EPYC 9645, 1 TB volume
- Ingress: Jito ShredStream loopback `127.0.0.1:8001`
- Gossip: `152.53.86.48:8002`
- Repair: enabled, UDP `9001`
- Store: warm resume at `/home/sol/.blockmachine/core-norpc/ledger`
- Session/log: tmux `vote-soak`, `/home/sol/logs/bm/vote-soak.log`

The prior `wip-replay-seal` soak clean-stopped first. The new build restored
seven pending oracle entries at reconciled frontier `432735704`, then caught up
and entered tip hold. Observed replay range: `432735705–432736926+`.

## Result

The listener started at the configured 100 ms cadence with 717 authorized vote
accounts for supported epoch 1001. During the initial 271-slot restart gap,
current gossip votes were outside `(root, root+128]`, so `applied_total=0` while
the old descendant-block harvest drove catch-up — the intended anti-poisoning
behavior. Once lag crossed below 128, verified votes began applying immediately.

At the tip-hold sample:

- replay slot `432736926`, confirmed/heaviest fork-choice tip `432736926`
- replay lag `1` (subsequent sample reached `0`); frontier stall `0.000035 s`
- replay `2.410 slots/s`, gossip tip `2.430 slots/s`
- `bm_votelistener_drained_total=664762`
- `applied=397833`, `out_of_window=251451`, `unauthorized=5632`,
  `unsupported_epoch=9846` — exact accounting to `drained`
- `sigverify_failed=0`, `parse_failed=0`
- bank-hash `matched=28299`, `mismatched=0` **among oracle-reconciled slots on
  this build**; `pending=4`
- `bm_shred_prefetch_faults_total=0`; no `bm_fatal` series set

The catch-up interval briefly ran at `4.45 slots/s` against a `2.38 slots/s` tip
and reduced lag from 271 to 58; tip hold followed without a confirmation stall.

## Remaining gate

Leave `vote-soak` running for the multi-hour hold. Re-check vote-listener CPU and
mutex cost, exact outcome accounting, `mismatched=0` qualification, frontier
stall, and clean shutdown/resume before promotion. P0-2 remains open: raw,
execution-unverified descendant-block votes still feed fork choice during
catch-up; this change adds a verified gossip supplement, not a replacement.
