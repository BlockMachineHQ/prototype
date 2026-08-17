# bm-eu-a1 external interface

`bm-eu-a1` is an external snapshot-provider interface owned and operated by the
`bm-infra` repository. This repository does not define its implementation,
deployment, readiness, or operating procedure.

For bm product work, treat A1 only as a possible source of full and incremental
snapshot archives. Any D1 use must name the exact endpoint, archives, expected
identity, network/resource bounds, and stop policy in an active `PROGRESS.md`
authorization. Historical availability or transfer evidence is not current
readiness. A1's configuration, dashboard, machine summary, and infrastructure
evidence belong to the `BlockMachineHQ/bm-infra` repository.
