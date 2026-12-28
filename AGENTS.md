# eshu-workflow Agent Rules

This repo owns workflow planning, claim coordination, scheduling, and
workflow-owned state behind the versioned `workflow.v1` protocol.

## Non-negotiables

- No shared tables: every cross-service read or write travels through a
  `workflowv1` route. Never import Eshu core internals or another
  service repository; the boundary test enforces the import boundary
  (stdlib + pinned `pgx`/`otel`/SDK contract modules such as
  `github.com/eshu-hq/eshu-sdk/workflowv1` — `workflowv1/` stays stdlib +
  `eshu-sdk/workflowv1` only).
- Closed enums reject unknowns: a new member is a major protocol bump.
  `CollectorKind` stays open but never blank.
- TDD for behavior; `make ci` (lint, test, race with coverage floor)
  before every push. Floor may only rise.
- Keep every `.go` file under 500 lines with the MIT SPDX header.
- Never push to `main`. No AI attribution in commits, PRs, or docs.
