# A1 fatal `Error: Terminal` exit: gossip-capacity diagnosis and fix

**Revision under diagnosis:** a1 ran `1b68c78` (`bm-native-driver-cutover`,
clean worktree), run log `~/.blockmachine/logs/bm-20260914T231605Z.log`,
Makefile-launched, no `bm` process surviving.

## Incident

- 23:16:05Z run start; native checkpoint restore to root **447102266**
  completed and live replay entered 23:39:52.43 (`handlers=12`,
  `shred_version=50093`).
- The shred prefilter logged `live_tip_slot=447103917`: the restored root was
  **~1,651 slots behind tip** after the ~23-minute bootstrap.
- ~3.5 s of live replay: slot 447102267 froze, root 447102266 duplicate
  confirmed (`3447ms`), fork choice `voting: 447102267 99.2%`.
- 23:39:56.4: `BankForks::drop()` / scheduler-pool uninstall (run-loop
  teardown), `Error: Terminal`, exit status 1. No panic, no error line naming
  a cause. **No checkpoint was published** (persistence is clean-exit only),
  so the a1 runtime store is an interrupted/fatal state under the
  clean-reuse-only rule.

## Diagnosis

`Error: Terminal` is the Debug rendering of `FeedError::Terminal`, whose only
production construction is `Feed::ready()`. For the run loop to meet an
already-latched feed instead of a propagated cause, a prior call must have
latched `terminal` and returned an error that `Live::tick` swallows. The only
swallowed error in the loop was the `FeedError::Driver(DriverError::Capacity)`
gossip arm. `Driver::observe_gossip_transactions` returned `Capacity` from
three sites with the latch still set:

1. `Gossip::process` batch-size cap (`gossip.rs`),
2. `Gossip::process` retained/latest caps (`gossip.rs`),
3. `pending_gossip` overflow (`driver.rs`).

The feed's recovery branch required `!driver.is_terminal()` and was therefore
unreachable; the next feed call returned bare `Terminal` and killed the
session. The driver test suite even asserted the latch, contradicting the
live-runner contract ("optional gossip pressure cannot halt executed
evidence").

**Trigger:** after a checkpoint restore, the CRDS vote backlog for slots
≥ root parks one `(voter, slot, hash)` key per tower slot in
`Gossip.retained` and `Driver.pending_gossip`, both capped by
`vote_transactions = 262,144`. With ~1k+ voting validators and ~1,651 slots of
backlog, the cap overflows within seconds — matching the ~4 s live lifetime.
Steady-state runs drain both sets (freeze match and root application), which
is why only restart-shaped starts were exposed.

## Fix (single atomic change)

1. **Capacity is droppable pressure, never a latch:** `Driver::observe_gossip_transactions`
   unlatches before returning the remaining `Gossip::process` capacity errors
   (batch-size and `latest` voter caps). All other failures remain latching.
   `Live::tick` keeps dropping such batches, now with a 1/s-throttled
   `tracing::warn!` beside the existing
   `bm_votelistener_native_send_dropped_total` counter — the text-log gap that
   made the incident undiagnosable.
2. **Bounded highest-slot eviction instead of refusal:** `Gossip.retained` and
   `Driver.pending_gossip` are slot-keyed bounded caches. At the cap they
   evict the highest-slot parked entries to admit nearer evidence; far-ahead
   additions that cannot displace anything are dropped and counted. Neither
   set is protocol state: `policy.observe_gossip` is invoked per event
   regardless, and native confirmation logic is unchanged. This also removes
   the livelock a bare unlatch would have introduced (saturated sets refusing
   the executed-slot vote path forever).
3. **Observability:** new series `bm_votelistener_parked_evicted_total`
   (`set=retained|pending`), `bm_votelistener_retained_keys`,
   `bm_votelistener_pending_gossip_keys`.

## Validation

- New regressions: driver (capacity never latches; saturation drops; eviction
  order keeps the lowest slots), feed (pressure leaves the feed usable),
  live (`live_gossip_capacity_pressure_is_dropped_not_terminal`, the exact
  a1 sequence: swallowed capacity followed by continued ticks, execution and
  unchanged root). Fixture note: far-slot votes beyond the root bank's
  epoch-stakes window (slot ≥ 96 in fixtures) are dropped by the native
  listener before parking; eviction fixtures stay within epochs 0–1.
- Full local `make gate` passed **373 tests, 2 ignored**, strict Clippy and
  release build. One initial gate run hit the known flaky genesis loopback
  read timeout (`genesis_download_falls_back...`); focused retry and the full
  gate then passed, matching prior entries.

## Residual risks

- Evicted parked evidence delays only optional confirmation intake for
  far-ahead slots until re-delivery or embedded block votes; near-tip
  operation keeps both sets far below the cap. Monitor
  `bm_votelistener_parked_evicted_total` on the next soak.
- The Grafana counter spike at 23:39:55–56 could not be queried in this
  session (no local scrape of the dead process); the live-level regression
  replaces that confirmation.
- Planned as two commits, landed as one: the intermediate unlatch-only state
  would have traded the fatal exit for a catch-up livelock, so the contract
  fix and the eviction bound are one behavior change.
