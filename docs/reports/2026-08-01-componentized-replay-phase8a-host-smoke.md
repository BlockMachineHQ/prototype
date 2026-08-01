# Componentized replay Phase 8A host smoke

**Date:** 2026-08-01  
**Commit:** `ce7b695d52e7a62c507564073f9c81c64dfef69a`  
**Binary:** `081fc4b0a5ab05f7bedb0327d7479145fcceed0fbb93004bd59059a0466e5a4d`  
**Host:** Nuremberg 32-GiB host  
**Ingress:** Jito loopback; gossip `152.53.86.48:8002`

The exact binary reopened the clean isolated schema-10 Phase 7A root, restored the
canonical oracle checkpoint together with the store checkpoint, rebuilt the epoch
catalog, reached phase 5, and ran Jito ingest plus repair. The bounded run recorded
phase 9, 13 repair responses, zero repair insert drops, zero prefetch faults, no
fatal series, and no dirty or poison marker. SIGINT clean-checkpointed rc=0.

The stale bank `435527447` did not complete a child. This validates crate wiring,
checkpoint compatibility, lifecycle, and clean reopen only; no computed hash,
oracle reconciliation, mismatch, advanced durable frontier, or replay claim is
made. Those remain deterministic until the final main-owned Phase 8B composition
and a sufficiently fresh host run.
