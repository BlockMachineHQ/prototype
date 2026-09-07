# Ready Replay Budget

Base: `b331899d2746daed8826ecef2001bcfc01b0a94e`.
The [A1 diagnostic](2026-09-07-pending-metadata-a1-diagnostic.md) measured 524
synchronous retained steps taking 214.497 seconds in a 593.926-second interval,
while canonical replay did not close its roughly 600-slot lag. This is direct
serial wall-time evidence, not a claim that CPU or disk was saturated.

The adjustment keeps the existing four-canonical-bank yield for input polling,
but takes an opportunistic retained turn only after four such ready batches.
The counter is independent of interval logging. Wait, retention-pressure and
shutdown retained work bypass it, so root-evidence production cannot depend on
new canonical admission. Nothing disables speculation or changes identity,
thresholds, transactions, checkpoint layout or the canonical authority path.

The cadence regression and real-vote retained shutdown test passed first.
An independent read-only review found no concrete scheduling/counter defect.
Full `make gate` then passed formatting, all-target check, strict Clippy, 694
top-level release tests and the workspace release build; `git diff --check`
passed. Gate output: `tool_07b3aa63a001yU6sjcyNKLcApn`. Two intentional loader
subprocess runs are excluded from the count.

This is a pre-latch double-execution cost reduction, not proof of observer-only
throughput or S6. The named A1 checkpoint benchmark must measure actual replay,
roots, oracle coverage and lag after the supported stop/reopen. It cannot reuse
a failed store or retrospectively turn the prior lagging window into a pass.
