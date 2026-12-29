# Command `workflow-coordinator`

Stateless planner and reconciliation daemon for Eshu collector runs.

## Responsibilities

- Loads optional desired collector instances (`--instances-file`) and drives
  `coordinator.Service` exclusively over HTTP through `client.Client`.
- Defaults to standby mode (`--deployment-mode dark`, `--claims-enabled=false`)
  until explicitly enabled by deployment configuration.
- Bootstraps telemetry through `github.com/eshu-hq/eshu-sdk/otel`
  (`service_name="workflow-coordinator"`, `service_namespace="eshu"`) and
  serves `/healthz`, `/readyz`, and `/metrics` on `--admin-listen` (default
  `:8082`).

Holds no database handle and never reads Postgres tables directly. See
[docs/reference/README.md](../../docs/reference/README.md) and
[docs/reference/telemetry.md](../../docs/reference/telemetry.md).
