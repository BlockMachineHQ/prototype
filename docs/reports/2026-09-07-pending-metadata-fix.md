# Pending Canonical Metadata Fix

Base: `f3240d72628d0cc9b167e5dea3ddbe111925a693`.
The [A1 diagnostic report](2026-09-07-prelatch-a1-diagnostic.md) owns the live
failure and quarantine. This report records reproduction and local validation.

A1 panicked at canonical advancement after replaying `445010426`: the previous
canonical slot `445010425` also had a pending retained completion whose metadata
was absent. A late completion can legitimately arrive after canonical take, when
its payload can no longer be peeked. Absence is not a contradictory validated
identity. The prior equality assertion rejected None versus Some metadata.

The regression reproduces that exact failure, then tests validated canonical
hydration of the prior pending record and removal of the matching newly
canonical pending record. Parent slot, any existing full metadata and frozen
hash remain checked. Twelve negative conflict cases cover both prior/new bank
positions. Retained descendants continue executing, different sibling versions
survive, capacity stays bounded, and dropping the registry releases its handles.
No broad branch retirement or protocol-identity bypass was added.

Final local `make gate` passed formatting, all-target check, strict Clippy,
693 top-level release tests and the workspace release build. Replay contributes
340 tests; two intentional loader subprocess runs are excluded. Full output is
retained as `tool_07af545c8001vDzJseAJzsHRgq`. Scoped formatting and whitespace
checks also passed. Checkpoint and dependency identities are unchanged.

The failed A1 store is not an input to validation. A separately selected fresh
leg must exercise the adoption path live before runtime acceptance. S6 and the
post-cutover acceptance remain open.
