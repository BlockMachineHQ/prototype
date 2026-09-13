# Post-cohort follow-up — 2026-09-13 UTC

## Result

**Bounded A1 near-tip progress succeeds, but later post-cohort oracle coverage
fails: seven additional age-outs were observed after the cohort floor crossing.**
The earlier zero-new-age-out result remains valid only through its dated endpoint;
it is not a lifetime result for the corrected run. A newly diagnostic candidate
is being prepared, not deployed; no candidate result or root cause is established.

## Source and observation boundary

Source: latest primary live-read tool output, relayed in the operator's integration
handoff, at **06:20:37 UTC** (progress) and **06:20:59 UTC** (oracle accounting).
There is **no preserved raw fixture** for these reads in this report: no raw-file
path, digest, scrape series or independently repeated observation is claimed.
The documentation integrator made no host calls. The earlier supplied identities
are A1 `32329a2`/PID2822765 and P1 `521cdab`/PID1830635; this handoff does not
provide a fresh executable/checkout identity verification.

### Progress at 06:20:37 UTC

| Host | Selected | BM gossip tip | Tip minus selected | Frozen banks |
|---|---:|---:|---:|---:|
| P1 | 446618686 | 446632942 | 14256 | 32 |
| A1 | 446632924 | 446632944 | 20 | 32 |

These are BM gossip-tip comparisons. **No new Yellowstone/provider interval was
verified at 06:20.** The independent
[05:49:58–06:05:00 fifteen-minute Yellowstone evidence](2026-09-13-yellowstone-post-restart-thirty-minute.md)
remains valid: A1 gap9→19, sampled maximum62, 1092 successful observations. It
must not be extended to this later timestamp. The later A1 sample supports
near-tip progress at that instant; P1 remains far behind.

### Oracle accounting at 06:20:59 UTC

| Host | Computed | Matched | Age-outs | Pending | Floor | Oldest pending | Mismatch | Disagreement |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A1 | 69946 | 69848 | 86 | 12 | 446624757 | 446625674 | 0 | 0 |
| P1 | 55784 | 55705 | 67 | 12 | 446610495 | Not supplied | 0 | Not supplied |

Accounting checks:

- **69946 = 69848 + 86 + 12** (A1).
- **55784 = 55705 + 67 + 12** (P1).
- Against A1's05:59:40 endpoint, computed+4066 = matched+4060 + age-outs+7
  + pending change−1.

## What the counter boundary proves

The immutable [corrected-cohort evidence](2026-09-13-corrected-cohort-summary-evidence.md)
ended at05:59:40 with **65880 = 65788 + 79 + 13**, floor **446620691**.
The first **2000 slot-number positions** of the new cohort, starting446618691,
had become expiry-eligible with **no new-cohort age-outs**. All12 inherited
pending hashes had already expired before the first new-cohort floor crossing;
the79 age-outs were the historical baseline at that endpoint.

At06:20:59 the floor is **446624757**, another4066 positions forward, and the
age-out counter is **86−79 = 7 higher**. These seven are therefore post-fix,
new-cohort age-outs after the cohort floor crossing, not inherited pending
expiries. The evidence establishes the increase over **(05:59:40,06:20:59]**;
it does not provide the seven individual slots, exact expiry times, or causes.
It also does not show that the first2000 positions later failed: that earlier
bounded result remains intact. Slot-number positions are not a count of
necessarily executed banks.

Mismatch0 and disagreement0 do not convert age-outs into matches or establish
complete oracle coverage. The later12 pending hashes remain unresolved; their
identities/outcomes cannot be reconstructed from aggregate deltas. P1's supplied
accounting is a separate run, not an A1 restart baseline or a controlled comparison.

## Integration and remaining work

The [night summary](2026-09-13-replay-night-summary.md) and [current tracker](../../STATUS.md)
now distinguish bounded near-tip success from the later oracle coverage failure.
Prior dated evidence and its numerical endpoints remain unchanged. The diagnostic
candidate being prepared is not deployed; attribution of the seven expiries,
complete coverage, sustained stability/RSS and P1 catch-up remain unresolved.

Validation is limited to documentation links, whitespace, diff scope and the
accounting/gap arithmetic above. This integration changes documentation only.
