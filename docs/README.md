# BM documentation

BM is a pre-Alpenglow Solana replay research project. Start with the
[project overview](../README.md), then follow the question you want to explore.

## Understand the implementation

- [Architecture](architecture.md): bootstrap, shreds, retained banks, rooted storage and fanout.
- [Serving interfaces](serving.md): supported RPC/gRPC operations and bank-view semantics.
- [Technical status](../STATUS.md): known gaps and dated acceptance observations.
- [Agave provenance](../lib/parity/DEPENDENCIES.md): native imports, adaptations and dependency pins.

## Explore the findings

- **[Complete report index](reports/README.md)**: recent runs, historical experiments, failures and artifact bundles.
- [Change history](../CHANGELOG.md): landed work and validation events.
- [Design records](design/): rationale and proposals; check each document's status before treating it as implemented.
- [Archived designs](archive/): superseded approaches and historical context.
- [Protocol references](reference/): external background, not implementation authority.

Reports describe their named revision, conditions and observation window. A local
benchmark, live observation, passed test gate and operator promotion are different
kinds of evidence. Historical confirmation-gated results should not be read as
measurements of today's retained multi-fork implementation.

## Build and investigate

- [Local development](development/local.md): dependencies, build and validation.
- [Research runs](running.md): compatible inputs, ingress and shutdown.
- [Contributing](../CONTRIBUTING.md): changes and reproducible investigations.
- [AI-agent context](../CLAUDE.md): source routing and agent workflow.

## Evidence and operator context

[Host procedures](development/hosts.md) and [machine records](machines/) document
the original experimental environment. They are not prerequisites for a local
build, and their historical commands are not generic run recipes. Some reports
refer to external raw captures; shipped artifacts and external evidence are
identified separately.

Runtime behavior is defined by source and configuration. Keep historical report
bodies intact; add an explicit correction or supersession note when later evidence
changes their interpretation. Current documentation should link to the relevant
source rather than duplicate mutable inventories.
