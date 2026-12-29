# Package `internal/telemetry`

Internal OpenTelemetry span helpers and Prometheus instrument registry shared
by `server`, `store`, `coordinator`, and both command binaries.

## Responsibilities

- Provides nil-safe `Instruments` registering the seven `workflow_*` Prometheus
  metrics onto a caller-supplied `*prometheus.Registry` (the private
  `ServiceRuntime.Registry` from `github.com/eshu-hq/eshu-sdk/otel`).
- Starts and marks spans under instrumentation scope
  `eshu-workflow/claim-plane` (`Start`, `Fail`, `Tracer`).
- Provides `Logger` nil-safe fallback helper returning a discard `*slog.Logger`
  when tests omit a logger.

Service-level OTLP exporters, W3C propagation, and canonical JSON logging are
bootstrapped in `cmd/claim-plane` and `cmd/workflow-coordinator` via
`eshu-sdk/otel.BootstrapService`. See
[docs/reference/telemetry.md](../../docs/reference/telemetry.md).
