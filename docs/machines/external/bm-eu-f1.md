# bm-eu-f1 external interface

`bm-eu-f1` is an external shred-ingress and telemetry interface owned and
operated by the `bm-infra` repository. This repository does not define its
implementation, deployment, readiness, credentials, or operating procedure.

For bm product work, treat F1 only as a possible external source of shreds and a
possible telemetry destination. Any D1 use must name the exact endpoint,
protocol/ports, expected source identity, network/resource bounds, and stop policy
in an active `PROGRESS.md` authorization. The D1 firewall source remains
`ops/d1/nftables.conf`; historical connectivity is not current authorization or
availability evidence.
