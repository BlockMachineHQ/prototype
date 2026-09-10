# Replay iteration 4: ranked cache replacement with lifetime-safe release

## Decision and implementation

Operator authorized a bounded retention-policy fix after iteration-3 live
payload-refusal evidence. Base `ae5c909`, clean `v0.1-replay-perf` worktree.
Agave remains pinned to `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`.
Source review covers native `ProgramCacheEntry::retention_score` (access slot +
log recovery-cost × frequency), loaded-version export/cooperative insertion,
resolved-byte receipt validation and bm FrozenProgramCache/ActiveReuse/charge
owners. No dependency or store format changes.

Previously scores ordered allocation attempts but never excluded already-owned
lower-ranked entries. A higher-ranked allocation could fail against ancestor
ownership, then the lower-ranked owner would propagate again forever.

The smallest correction selects a desired per-bank set using the existing
payload quota, native score ordering and pubkey tie-break. Every eligible
candidate fitting remaining desired bytes consumes its place **even when its
lifetime reservation fails**. Lower-ranked entries exceeding that desired set
are not propagated. Oversized entries that cannot fit are skipped. Actual
reservations still enforce the unchanged global/owner quotas and publication
runway. Metadata capacity stays conservatively charged as before.

Deselection refunds nothing. Frozen ancestor/sibling banks retain their immutable
wrappers; rediscovered active leases retain them until private-processor teardown.
Only the real last-owner drop refunds the existing charge. Thus old readers may
delay admission indefinitely; the policy never revokes their pins or guesses
they are reclaimable. No additional registry or payload holder was introduced.
Current environment/deployment/ancestry/latest-version/idle fences are unchanged.
`ranked_out` counts desired-set exclusions and bytes, not frees or JIT savings.

## Real-SVM benchmark and regression evidence

New `ranked_cache_replacement_reclaims_only_after_last_bank_pin`: two sequential
policy arms from the same bank, identical signed inputs, 96 banks and a 32-bank
owner ring. Two genuine 9-MiB padded no-op ELF program accounts bind the 17.5-MiB
payload quota at a scaled 160-MiB global cap. The first program is called every
seven banks (within idle grace); the newly hot one is called in 64 distinct
transactions per later bank. Only noisy compilation-time EMA is fixed to 1 in
both test arms; access slots and native use/compilation counts are real. This
normalization makes ranking deterministic, not a mainnet cost model.

The test counts actual newly loaded native entries, excludes inherited and
verified-rediscovered pointers, and reads native compilation counts without
modifying them. Old policy: 96 loads, hot program never admitted. New policy:
43 loads, hot program admitted at index 33 after ancestor owner retirement.
Explicit assertions establish no refund during the first 32-bank lifetime,
original weak-owner expiration, quota bounds and zero residual payload charge
after each arm. All 96 bank hashes, payer/sink accounts and restored checkpoint
sections agree. ARM64 JIT counts are zero in both arms; x86 validation pending.

Initial fixture failures were diagnosed: 12-MiB account rejected by the native
rent data-length guard (corrected to legal 9 MiB); default fixture crossed its
short epoch at index 29/slot 32 (changed fixture to 1024-slot epoch). Neither
failure required a runtime rule change. Logs preserved in approved local temp
directory as `perf4-ranked*.log`.

Narrow compiled-cache and retention regressions passed, then full local `make
gate` passed (448 replay tests, one ignored manual benchmark), including native
input/owner/weak-receipt, sibling/deployment/environment, poisoned teardown,
quota accounting and production first-root runway tests. Full output:
`perf4-compiled-regressions.log`, `perf4-retention-regressions.log`,
`perf4-gate-local.log`. First-root proof is the existing real-ELF production
coordinator fixture; the new replacement benchmark alone does not apply roots.

## Limitations and rollout

Scores of cold reloads reset their native use history; this policy does not
invent persistent statistics. Desired sets can churn and temporarily be
underfilled while ancestors retire, increasing cold work in some workloads.
The benchmark proves one workload's actual replacement/load reduction, not
universal improvement or mainnet speedup. Same caps, root progress, mismatch
and unreconciled counters must be measured on P1 then A1 after clean-only stops.
Live validation and 3.333 slot-advancement/s acceptance remain pending.
