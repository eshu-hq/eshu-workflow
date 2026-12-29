# Package `workflowv1`

Symbol-compatible re-export layer over the canonical stdlib-only wire contract
module `github.com/eshu-hq/eshu-sdk/workflowv1`.

## Import boundary

`TestImportBoundaryStaysStdlibOnly` enforces that this package imports only the
Go standard library and `github.com/eshu-hq/eshu-sdk/workflowv1` (directly and
transitively). Never add OpenTelemetry, Prometheus, Postgres, or other
third-party imports here.
