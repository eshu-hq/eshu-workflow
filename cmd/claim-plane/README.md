# Command `claim-plane`

Stateful HTTP service owning workflow runs, work items, claim leases, pacing,
quotas, and commit pins behind the `workflow.v1` protocol.

## Responsibilities

- Opens and migrates its own Postgres database via `store`.
- Serves the 21 `workflow.v1` routes on `--listen` (default `:8080`) with
  inbound OpenTelemetry HTTP instrumentation (`sdkotel.WrapHTTPHandler`) and
  optional `CommitClaimFacts` forwarding to Eshu core.
- Runs the background reaper loop to expire stale claims, reconcile drained
  runs, and refresh `workflow_queue_depth`.
- Bootstraps telemetry through `github.com/eshu-hq/eshu-sdk/otel`
  (`service_name="workflow-claim-plane"`, `service_namespace="eshu"`) and
  serves `/healthz`, `/readyz`, and `/metrics` on `--admin-listen` (default
  `:8081`).

See [docs/reference/README.md](../../docs/reference/README.md) and
[docs/reference/telemetry.md](../../docs/reference/telemetry.md).
