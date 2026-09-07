# Spool Admission Floor Fix

Base candidate: `83f1c937a8e0b44047ea86722bdcd8df51ad4f54`.
The [D1 canary report](2026-09-07-prelatch-d1-canary.md) owns original runtime
identity and preserved evidence. This report records diagnosis and local fix
validation, not live fix acceptance.

D1's saved 05:01:42Z sample names gossip tip `444980713`. Its configured
512-slot spool band therefore placed the temporary admission floor at least at
`444980201`, above snapshot `444979922`. Main joins the slider before setting
the snapshot root, but the new filter's `fetch_max` prevented that lower value
from taking effect. Feed then bound the same filter to the window: both repair
admission and validated peeks of complete near-snapshot blocks were rejected.
The latter blocks also could not supply raw harvested votes or retained parents.

The old log did not record the effective floor or each rejection reason, so not
every counted repair mismatch is attributed. The production response regression
demonstrates that the counter also counts admission failures after valid nonce,
peer, slot/index and leader signature checks. Direct ingress was advancing; this
was not a zero-F1 reproduction.

The runtime fix restores `store` for this phase-dependent filter bound. The
window still independently enforces its monotone actual root. New periodic
prefilter evidence records the effective floor, maximum and shred version.
Tests cover absent/partial bridging blocks, valid repair responses, complete
spool peeks, bootstrap retained execution and subsequent canonical vote release.
No latch, threshold, epoch, checkpoint or dependency identity changed.

The window regression failed before the fix. Final local `make gate` passed
formatting, all-target check, strict Clippy, 691 top-level release tests (338
replay, 103 shred) and the workspace release build. Two loader subprocess runs
are excluded from the total. Output is retained by the tool runner as
`tool_07a6524620010LIOKQAQyFkPfi`; `git diff --check` also passed.

The explicitly selected D1 seed checkpoint is the next diagnostic input. Actual
post-seed execution, oracle/root progress and a clean stop are still required.
