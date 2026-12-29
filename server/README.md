# Package `server`

HTTP handler layer exposing the 21 `workflow.v1` protocol routes over a
`ClaimStore` implementation.

## Responsibilities

- Validates `workflow.v1` protocol version headers, request size caps, and wire
  payload invariants before touching storage.
- Wraps `Server.Handler()` with `sdkotel.WrapHTTPHandler` (excluding `/healthz`,
  `/readyz`, and `/metrics`), starts one operation span per route, records
  Prometheus metrics, and emits trace-correlated canonical JSON logs.
- Proxies `CommitClaimFacts` byte-for-byte to Eshu core when configured,
  propagating child W3C `traceparent` and `tracestate` headers and failing
  closed when unconfigured.

See [docs/reference/telemetry.md](../docs/reference/telemetry.md).
