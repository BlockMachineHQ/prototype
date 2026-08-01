# Componentized replay Phase 7A host smoke

**Date:** 2026-08-01  
**Commit:** `085518548c8d2385807900ff9f3845e4d21cfa18`  
**Binary:** `8331708f68be4449957372e6c6714f8518bcacdff6c8eafecad281f5ae3a60d5`  
**Host:** Nuremberg 32-GiB host  
**Ingress:** Jito loopback; gossip `152.53.86.48:8002`

## Scope

An isolated schema-10 root hard-linked only the existing fixture's immutable
accounts/base/manifest/stake-capture files. Mutable delta, state, shred window,
locks, and checkpoints were independent. The fixture bank was `435527447`, about
one million slots behind the live edge, so this test targeted extraction wiring,
startup, lifecycle, and clean reopen rather than replay or epoch crossing.

## Result

Both runs opened 510,576 append-vecs, loaded the Phase 7A epoch-owned stake state,
derived leaders for epoch 1008, restored catalog coverage for epochs 1005 through
1009, reached phase 5, and ran Jito ingest plus repair. Before the first stop:

```text
bm_phase 9
bm_repair_responses_total 40
bm_repair_insert_dropped_total 0
bm_shred_prefetch_faults_total 0
all selected/ack live disconnect counters 0
no bm_fatal series
```

SIGINT clean-checkpointed the unchanged bank slot with rc=0 and no dirty or poison
marker. The same exact binary reopened that checkpoint, reached phase 5 again,
continued repair with zero insert drops/prefetch faults, and clean-checkpointed a
second time. Final `state.bin` was 105 bytes.

No block completed at the stale root, so no execution, oracle reconciliation,
bank-hash, generated-artifact publication, or boundary behavior was exercised.
The deterministic N-to-N+1-to-restart-to-N+2 fixture remains the Phase 7A fidelity
evidence; live two-step publication remains a Phase 7B/final-candidate gate.
