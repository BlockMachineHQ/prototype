# Componentized replay Phase 6 cold ENOSPC result

**Date:** 2026-08-01  
**Commit:** `89e78e41f70f67e1ecc079c345f2c5311e95beaf`  
**Binary:** `7c24d6b5a026e74a0dc8c418eebb317ba60cb6e7aaef56432f2ab7b8cebd2e5e`  
**Host:** Nuremberg 32-GiB host  
**Ingress:** Jito loopback; gossip `152.53.86.48:8002`

## Result

The fresh isolated cold run started from an empty root, joined gossip, discovered
a snapshot pair, captured the manifest, and supervised live spool reception while
streaming extraction. At the terminal sample it had downloaded 62.9% of the full
snapshot, extracted approximately 298 GB, and retained 3,295 complete spool slots
with zero prefetch faults and zero receive/prefilter/sigverify drops.

The host's 341-GB initial runway was exhausted before the snapshot could complete.
An identity spill write returned `ENOSPC`; decode classified the unrecorded arrival
as a fatal no-recovery-authority insert, set shutdown, and returned a typed
`ShredService::Decode` failure. Main propagated the root cause and exited nonzero.
No store was published, no slot replayed, and no bank-hash or clean-reopen claim is
made.

The two roots created by the session, one empty and one failed partial extraction,
were removed after explicit operator authorization. Existing fixtures were not
opened, changed, or removed; disk runway returned to 341 GB.

## Disposition

This passes the specific fail-loud ENOSPC/lifecycle behavior exercised, but not
Phase 6's executed/reconciled/advanced-reopen host gate. A final fresh cold run is
blocked until the host has enough additional runway or an existing fixture is
explicitly retired.
