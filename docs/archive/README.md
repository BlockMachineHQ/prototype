# Archived documentation

Files under this directory summarize superseded plans and architecture removed
from active agent context.

**Do not implement archived plans.** Current behavior comes from code and
evaluated configuration; current state comes from `STATUS.md`, and agent policy
comes from `CLAUDE.md`. Use Git history when the full historical body is needed.

Archive summaries preserve why a document existed and where current truth moved.
They are not runbooks, backlogs, or authorization.

## Replay-operation history

- [2026-09-19 pre-alignment status snapshot](2026-09-19-status-before-replay-alignment.txt):
  verbatim 1,895-line root-level tracker from BM
  `9b6b828dc70d8485e23edee39455b71c080f6fb2`, preserved as text so historical
  commands, competing handoffs and root-relative links are not presented as an
  active Markdown runbook. Paths in it resolve from the original repository root.
  [Browsable original](https://github.com/BlockMachineHQ/prototype/blob/9b6b828dc70d8485e23edee39455b71c080f6fb2/STATUS.md).
  Current obligations and ordering are reconciled in [STATUS](../../STATUS.md);
  this snapshot retains unique incident coordinates and decisions, not approvals
  for another run, publication or store reopen.
- Older W/S/T-line replay documents remain at their existing `docs/design/`
  paths to preserve historical citations, with explicit supersession notices.
  Their successor is the [replay-alignment operation](../design/agave-replay-alignment.md).
