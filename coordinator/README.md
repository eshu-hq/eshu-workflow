# Package `coordinator`

Workflow planning, fairness-ordered scheduling, and reconciliation loops built
on top of the `workflow.v1` HTTP control plane.

## Responsibilities

- Reconciles desired collector instances, observes queue depth, and (in active
  mode with claims enabled) plans deterministic runs and enqueues work items
  with open-run duplicate-plan guarding.
- Runs active-mode expired-claim reaping (`coordinator.reap`) and drained-run
  reconciliation (`coordinator.reconcile_runs`).
- Isolates failing collector families so one unhealthy family cannot starve
  other families in the same pass.
- Emits OpenTelemetry spans (`coordinator.reconcile`, `coordinator.reap`,
  `coordinator.reconcile_runs`), Prometheus counters/gauges, and trace-correlated
  structured logs.

See [docs/reference/telemetry.md](../docs/reference/telemetry.md).
