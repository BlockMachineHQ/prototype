# D1 multi-FEC readiness acceptance

**Recorded:** 2026-08-14.  
**Host:** `bm-eu-d1` (`152.53.86.48`, 32-GiB class).  
**Runtime revision:** `00a3437804d89ee6a47aeeb1930254a6a36aac77`.  
**Agave revision:** `f64e58c0396898a2d972ff49f89d0a0d05a20328`.  
**Ingress:** F1 Jito ShredStream to D1 UDP 8001; gossip UDP 8002.  
**Claim:** multi-FEC data-only repair readiness and initial exact replay only.

## Provenance

The correction was committed and pushed before deployment. D1 received exact
`git archive` output in `/home/bm/source-00a3437`; local and D1 hashes matched for
`Cargo.toml` (`19faa996...948a`) and `Cargo.lock` (`9beff5a9...e1b3`). D1 built
with Rust 1.97.1 and the shared release target; the Linux binary SHA-256 is
`b9694cb0bd33d9dd27ba31a506d3cb8b7051603688c7cb6cc523f9b05daea0a7`.
Local gates before deployment were 75 `bm-shred` tests, focused clippy with
warnings denied, rustfmt, locked release `bm` build, and diff hygiene.

The preceding exact `38cfbb1` process was stopped before replacement. It exited,
but did not publish `state.bin`; `/delta/dirty` was present at 07:48 UTC. No reuse
was attempted: schema-v10 policy requires a fresh network snapshot after an
unauthorized shutdown, and `00a3437` launched with `--fresh-snapshot`.

## Bootstrap

D1 started at 07:51:07 UTC. F1 remained an ordinary candidate and was rejected
without policy relaxation at a 10,639-second projected full transfer. D1 then
qualified two gossip sources for full `439148565`:

- `64.130.47.151:8899`: 273,084 KB/s conservative rate, 425-second projection;
- `51.89.11.213:8899`: 243,709 KB/s conservative rate, 476-second projection.

The first source streamed directly into extract beginning at 07:55:05 UTC. The
inline manifest started the Jito spool during the transfer. After full completion,
fresh incremental probes transiently returned HTTP 429 and the discovered exact
incremental had already disappeared with HTTP 404. The bounded retry retained
the full extract and running spool, then qualified incremental `439188006` from
`23.229.41.190:8899` at an 8,972-KB/s conservative rate and 45-second projection.
Both archive progress gauges reached 100 and replay initialized at root
`439188006`.

## Acceptance

The first corrected ready candidate replayed at 08:11:39 UTC. At the synchronized
08:13:28 UTC sample:

- executed frontier `439188034`, 28 replayed slots;
- 29 computed hashes = 28 exact matches among oracle-reconciled slots + 1 normal
  pending hash; mismatches `0`;
- readiness wakes `38`, ready candidates `3`, buffered slots `8`;
- 43,411 repair-sourced inserts and repair handoff drops `0`;
- structural validation rejects `0` and decode parse errors `0`;
- shred-cache logical occupancy 379,510,721 bytes under the 2-GiB limit;
- process remained in phase 9 with Jito, gossip, decode, repair, and replay live.

This directly falsifies the prior wedge signature (`missing=0`, 1,024 incomplete,
zero readiness, zero replay) and proves the multi-FEC correction on live repaired
mainnet blocks. It does not establish catch-up, tip hold, repair-only recovery,
clean resume, the 32-GiB memory envelope, epoch-boundary acceptance, F5, P0-2,
P0-10, or any promotion gate. F1 remained `/ready=200`; bm-snap, Jito, and Alloy
were active throughout.
