# Core and workflow-service version compatibility

Which versions of Eshu core and `eshu-workflow` may talk to each other.
The protocol rule is pinned by test; the pairs below are dated
snapshots, honestly labeled, not support guarantees beyond that rule.

## Protocol support

Oldest supported equals newest supported: **`workflow.v1`, major 1**.
The canonical wire contract module is
`github.com/eshu-hq/eshu-sdk/workflowv1` (pinned in `go.mod`), re-exported by
`workflowv1/` in this repository for symbol compatibility. Since
`eshu-sdk/workflowv1 v0.1.0`, `ClaimMutation.Validate` requires non-empty
`FailureOperation` tokens must match `^[a-z0-9_]{1,128}$` (rejecting
uppercase, whitespace, or URL-shaped strings).
There is exactly one protocol generation, pinned by
`workflowv1/version_test.go` (`TestProtocolIdentity` pins the name and
major; `TestSupportedAcceptsCurrentMajorOnly` rejects every other
major). Cross-major calls fail closed: the server validates the
`Workflow-Protocol-Version` header on every request
(`server/server.go`, via `workflowv1.CheckVersion`), and the client
sends it (`client/client.go`). A new closed-enum member is a major
protocol bump while any reader rejects unknowns (`workflowv1/doc.go`);
`CollectorKind` stays open but never blank.

Support rule: an Eshu core build and an `eshu-workflow` build are a
supported pair if and only if both speak the same protocol major. Today
that means v1 with v1. No v2 exists; the day one lands, this matrix
needs a v1/v2 row and a migration note.

## eshu-workflow releases

| Tag | Commit | Date | Protocol |
| --- | --- | --- | --- |
| `v0.1.0` | `09e23b93` | 2026-10-28 | v1 (verified at tag) |
| `v0.1.1` | `8311ed69` | 2026-11-01 | v1 (verified at tag) |
| `v0.2.0` | `38b15299` | 2026-11-06 | v1 (verified at tag) |
| `v0.3.0` | `e860af18` | 2026-12-25 | v1 (verified at tag) |

`image-publish.yml` publishes `ghcr.io/eshu-hq/eshu-workflow`: pushes
to `main` publish the moving `:main`/`:latest` plus immutable
`:sha-<long-sha>` tags; a version-tag push publishes exactly that tag.
GitHub Releases are published starting at `v0.2.0` (`v0.1.0` and `v0.1.1`
are tag-only); deploy pins use digests, never hand-typed tags.

## Dated build-pair snapshots

Snapshots of what was observed in deployments on the date given. A
snapshot is an operational record, not a support promise: only the
protocol rule above defines compatibility.

| Observed | eshu-workflow build | Core counterpart | Protocol | Status |
| --- | --- | --- | --- | --- |
| 2026-11-04 | `ghcr.io/eshu-hq/eshu-workflow@sha256:e1b564af…e47a4` (tag `v0.1.1`, SLSA-attested, both deployments ready 1/1) | Core built-in workflow path; claim-plane URL unset everywhere | v1 / n/a | Idle: deployed but receiving no traffic |

`eshu-workflow` is wired alongside Eshu core in
[`eshu-deploy`](https://github.com/eshu-hq/eshu-deploy) over `workflow.v1`.
The `2026-11-04` row above remains the latest dated snapshot recorded in
this file; add a new dated row with image digests and verification links
whenever a fresh deployment observation is captured. By default,
`workflow-coordinator` still starts in standby mode (`--deployment-mode dark`,
`--claims-enabled=false`) until enabled by deployment configuration.

## Credential and provenance notes

- Artifact provenance: main and tag images carry provenance, cosign,
  SBOM, and attestation hardening (`image-publish.yml`); the digest
  above was verified back to its CI build run and tag via its SLSA
  attestation. Full digest:
  `sha256:e1b564afa5f72167e3911aea7c881973c74bab123183c03d9d6af5a2d80e47a4`.
  CI build run:
  <https://github.com/eshu-hq/eshu-workflow/actions/runs/41332377147>
  (`image-publish.yml@refs/tags/v0.1.1`, commit `8311ed69`).
- Vulnerability response: [docs/vuln-response.md](vuln-response.md).
- Credentials: the service holds no credentials beyond its database
  URL; CI uses throwaway Postgres credentials
  ([CONTRIBUTING.md](../CONTRIBUTING.md)).
