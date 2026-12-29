# Telemetry reference

Both `claim-plane` and `workflow-coordinator` bootstrap OpenTelemetry traces
and metrics, a private Prometheus registry, W3C trace propagation, and
canonical JSON logs through `github.com/eshu-hq/eshu-sdk/otel`
(`BootstrapService`).

| Binary | `service_name` | `service_namespace` | `component` | `runtime_role` | Admin `/metrics` |
| --- | --- | --- | --- | --- | --- |
| `claim-plane` | `workflow-claim-plane` | `eshu` | `claim-plane` | `serve` | `:8081/metrics` |
| `workflow-coordinator` | `workflow-coordinator` | `eshu` | `workflow-coordinator` | `coordinator` | `:8082/metrics` |

## Prometheus metrics

All seven `workflow_*` metrics are registered onto each service's private
`ServiceRuntime.Registry` (never `prometheus.DefaultRegisterer`) alongside Go
and process runtime collectors and OTEL HTTP metrics, and served at
`GET /metrics` on the admin listener.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `workflow_claim_grants_total` | Counter | `result`, `signal` | `ClaimNext` outcomes by result (`issued`, `deferred`, `idle`) and pacing deferral signal (empty when not deferred); errors are recorded on `workflow_claim_mutations_total`. |
| `workflow_claim_mutations_total` | Counter | `operation`, `code` | Claim, control, report, read, and coordinator mutations by operation name and result code (`ok`, protocol error code, `internal`, `core_<status>`, or `error`). |
| `workflow_commit_pins_total` | Counter | `result` | `ValidateAndPinClaimForCommit` outcomes (`pinned`, protocol error code, or `internal`). |
| `workflow_commit_pin_duration_seconds` | Histogram | `operation`, `code` | `ValidateAndPinClaimForCommit` server-side latency in seconds (`prometheus.DefBuckets`), labeled by operation and result code. |
| `workflow_claim_reaps_total` | Counter | _(none)_ | Expired claims reaped by the claim-plane reaper or coordinator reap pass. |
| `workflow_claim_degraded_total` | Counter | `reason` | Degraded-mode fail-open decisions by reason (`pacing_depths`, `pacing_latch_read`, `pacing_latch_advance`, `quota_floor`). |
| `workflow_queue_depth` | Gauge | `collector_kind`, `state` | Outstanding work items per collector family and state (`pending`, `claimed`). |

## OpenTelemetry spans

Operation and coordinator spans use instrumentation scope
`eshu-workflow/claim-plane`. Every operation span sets `workflow.operation`;
failed spans additionally set `workflow.error_code` and span status `Error`.

### Protocol operation spans (22 routes)

Inbound requests to `claim-plane` are wrapped by `sdkotel.WrapHTTPHandler`
(creating a server span `POST /workflow.v1/<Operation>` for matched routes or
`workflow.v1` for unmatched requests, while excluding `/healthz`, `/readyz`,
and `/metrics`), which parents each protocol operation span below:

| Plane | Span name | Route |
| --- | --- | --- |
| Claim | `ClaimNext` | `POST /workflow.v1/ClaimNext` |
| Claim | `CheckClaimPacing` | `POST /workflow.v1/CheckClaimPacing` |
| Claim | `HeartbeatClaim` | `POST /workflow.v1/HeartbeatClaim` |
| Claim | `CompleteClaim` | `POST /workflow.v1/CompleteClaim` |
| Claim | `ReleaseClaim` | `POST /workflow.v1/ReleaseClaim` |
| Claim | `FailClaimRetryable` | `POST /workflow.v1/FailClaimRetryable` |
| Claim | `FailClaimTerminal` | `POST /workflow.v1/FailClaimTerminal` |
| Claim | `ValidateAndPinClaimForCommit` | `POST /workflow.v1/ValidateAndPinClaimForCommit` |
| Commit proxy | `CommitClaimFacts` | `POST /workflow.v1/CommitClaimFacts` |
| Control | `CreateRun` | `POST /workflow.v1/CreateRun` |
| Control | `EnqueueWorkItems` | `POST /workflow.v1/EnqueueWorkItems` |
| Control | `ReconcileCollectorInstances` | `POST /workflow.v1/ReconcileCollectorInstances` |
| Control | `UpsertCompletenessStates` | `POST /workflow.v1/UpsertCompletenessStates` |
| Control | `ReconcileWorkflowRuns` | `POST /workflow.v1/ReconcileWorkflowRuns` |
| Control | `ReapExpiredClaims` | `POST /workflow.v1/ReapExpiredClaims` |
| Report | `ReportRunProgress` | `POST /workflow.v1/ReportRunProgress` |
| Read | `GetRunStatus` | `POST /workflow.v1/GetRunStatus` |
| Read | `ListRuns` | `POST /workflow.v1/ListRuns` |
| Read | `GetRunCompleteness` | `POST /workflow.v1/GetRunCompleteness` |
| Read | `ListCollectorInstances` | `POST /workflow.v1/ListCollectorInstances` |
| Read | `QueueDepthSnapshot` | `POST /workflow.v1/QueueDepthSnapshot` |
| Read | `CoordinatorStatusSnapshot` | `POST /workflow.v1/CoordinatorStatusSnapshot` |

### Coordinator loop spans (3 loops)

| Span name | Trigger |
| --- | --- |
| `coordinator.reconcile` | Instance reconciliation, queue-depth observation, and scheduled work admission pass. |
| `coordinator.reap` | Active-mode expired-claim reap pass. |
| `coordinator.reconcile_runs` | Active-mode drained-run reconciliation pass. |

## W3C trace propagation

Both services install Eshu's composite W3C `TraceContext` + `Baggage`
propagator (`traceparent`, `tracestate`, `baggage`):

- **Inbound (`server.Server.Handler`)**: `sdkotel.WrapHTTPHandler` extracts
  `traceparent` and `tracestate` on protocol routes, parenting every operation
  span under the caller's trace. Probe and scrape paths (`/healthz`, `/readyz`,
  `/metrics`) are excluded via `otelhttp.WithFilter`.
- **Outbound (`client.Client`)**: HTTP requests use `sdkotel.NewHTTPClient`,
  injecting child `traceparent` and preserving `tracestate` across every
  `workflow.v1` call (for example from `workflow-coordinator` to `claim-plane`).
- **Commit proxy (`CommitClaimFacts`)**: `server/handlers_commit.go` and the
  `claim-plane` commit forwarder client propagate child `traceparent` and
  `tracestate` headers when forwarding commit payloads to Eshu core.

## Canonical JSON logs

Both binaries log JSON to stdout through `telemetrycontract.NewLoggerWithWriter`
(created by `BootstrapService`). Every record includes:

- `timestamp` — UTC RFC3339Nano timestamp
- `severity_text` — log level (`DEBUG`, `INFO`, `WARN`, `ERROR`)
- `message` — human-readable event message
- `service_name` — `workflow-claim-plane` or `workflow-coordinator`
- `service_namespace` — `eshu`
- `component` — `claim-plane` or `workflow-coordinator`
- `runtime_role` — `serve` or `coordinator`

When logged with an active span context (`*Context` methods), `TraceHandler`
also injects top-level `trace_id`, `span_id`, and `severity_number`
(`5` debug, `9` info, `13` warn, `17` error).

## OTLP environment variables

OTLP trace and metric export is optional and configured through standard
OpenTelemetry environment variables resolved by `eshu-sdk/otel`:

| Variable | Default | Purpose |
| --- | --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (disabled) | OTLP collector endpoint (`host:port` or `http(s)://host:port[/prefix]`). When unset, no OTLP exporter is attached; `/metrics` and canonical JSON logs still run. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` | Transport protocol: `grpc` or `http/protobuf` (also accepts `http`). Unsupported values fail startup with exit code `1`. |
| `OTEL_EXPORTER_OTLP_INSECURE` | `false` | Set `true` to disable TLS for bare `host:port` endpoints (`http://` URLs enable insecure transport automatically). |

On SIGINT or SIGTERM, both binaries drain HTTP listeners and call
`ServiceRuntime.Shutdown(ctx)` with a 5-second timeout to flush pending spans
and metrics before exit.
