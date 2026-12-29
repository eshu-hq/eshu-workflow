# Package `client`

HTTP client for the `workflow.v1` protocol served by `claim-plane`.

## Responsibilities

- Drives all 21 `workflow.v1` routes across the claim, commit-proxy, control,
  report, and read planes (`client.go`, `control.go`, `read.go`).
- Maps non-200 JSON error envelopes to `*workflowv1.ProtocolError` so callers
  distinguish stale fences, conflicts, and transport errors.
- Wraps outbound requests with `github.com/eshu-hq/eshu-sdk/otel`
  (`NewHTTPClient`) so W3C `traceparent` and `tracestate` headers propagate
  from callers such as `workflow-coordinator` into `claim-plane`.

## Boundaries

Never accesses a database or imports Eshu core internals. See
[docs/guides/build-a-client.md](../docs/guides/build-a-client.md) and
[docs/reference/telemetry.md](../docs/reference/telemetry.md).
