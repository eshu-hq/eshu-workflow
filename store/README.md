# Package `store` (`claimstore`)

Postgres persistence layer backing `claim-plane` behind the `workflow.v1`
protocol.

## Responsibilities

- Owns schema migrations (`migrations/001` through `004`) and transactional
  claim leasing, fencing, heartbeats, completion, retries, dead-lettering,
  commit pinning, pacing latches, hourly quotas, and run/completeness state.
- Serves read-only `CoordinatorStatusSnapshot` aggregates over workflow state;
  pending work-item counts, `oldest_pending_age_seconds`, and collector
  backpressure exclude pending rows older than 7 days by
  `COALESCE(visible_at, created_at)` or owned by disabled, non-claiming, or
  deactivated collector instances.
- Fails open on degraded pacing or quota storage reads while recording
  `workflow_claim_degraded_total` and emitting trace-correlated warn logs.

No other service may read or write these tables directly; all cross-service
access travels over `workflow.v1` HTTP routes.
