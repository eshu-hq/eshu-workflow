# Package `store` (`claimstore`)

Postgres persistence layer backing `claim-plane` behind the `workflow.v1`
protocol.

## Responsibilities

- Owns schema migrations (`migrations/001` through `004`) and transactional
  claim leasing, fencing, heartbeats, completion, retries, dead-lettering,
  commit pinning, pacing latches, hourly quotas, and run/completeness state.
- Serves read-only `CoordinatorStatusSnapshot` aggregates over workflow state;
  pending work-item counts, `oldest_pending_age_seconds`, collector
  backpressure, `registry_collectors.active_scopes`, and
  `registry_metadata_targets.stale` all apply the same active-pending filter,
  excluding pending rows older than `pendingRetentionDays` (7 days, mirroring
  Eshu core until `CoordinatorStatusSnapshotRequest` carries a retention
  window) by `COALESCE(visible_at, created_at)` or owned by disabled,
  non-claiming, or deactivated collector instances. Pending rows whose
  `collector_instance_id` has not yet been reconciled in `collector_instances`
  are intentionally retained via `NOT EXISTS` polarity during the 7-day grace
  window so startup work is not hidden before `ReconcileInstances` runs, and
  age out after 7 days.
- Fails open on degraded pacing or quota storage reads while recording
  `workflow_claim_degraded_total` and emitting trace-correlated warn logs.

No other service may read or write these tables directly; all cross-service
access travels over `workflow.v1` HTTP routes.
