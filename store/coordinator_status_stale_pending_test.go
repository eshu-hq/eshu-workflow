// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"math"
	"testing"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

func workItemStatusCount(counts []workflowv1.NamedCount, status string) int64 {
	for _, entry := range counts {
		if entry.Name == status {
			return entry.Count
		}
	}
	return 0
}

func findBackpressureRow(
	rows []workflowv1.CollectorBackpressureRow,
	kind workflowv1.CollectorKind,
	instanceID string,
) *workflowv1.CollectorBackpressureRow {
	for i := range rows {
		if rows[i].CollectorKind == kind && rows[i].CollectorInstanceID == instanceID {
			return &rows[i]
		}
	}
	return nil
}

func TestCoordinatorStatusSnapshotExcludesStaleAndInactivePendingItems(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	now := time.Date(2026, 12, 31, 5, 0, 0, 0, time.UTC)

	if err := st.ReconcileInstances(ctx, now, []workflowv1.DesiredCollectorInstance{
		{
			InstanceID: "jira-active", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
		{
			InstanceID: "jira-disabled", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: false, ClaimsEnabled: false,
		},
		{
			InstanceID: "jira-no-claims", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: false,
		},
		{
			InstanceID: "jira-enabled-false-only", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
		{
			InstanceID: "jira-deactivated-only", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
	}); err != nil {
		t.Fatalf("reconcile instances: %v", err)
	}

	// Direct SQL updates synthesize single-flag states (enabled=false alone,
	// and deactivated_at IS NOT NULL alone) for SQL-level defence-in-depth
	// verification of every OR branch in activeCollectorInstancePendingGuard;
	// ReconcileInstances clears deactivated_at on activation so that state is
	// not produced by the reconciler alone.
	if _, err := pool.Exec(ctx, `
UPDATE collector_instances
SET enabled = FALSE, claims_enabled = TRUE, deactivated_at = NULL
WHERE instance_id = 'jira-enabled-false-only'`); err != nil {
		t.Fatalf("set enabled=false only: %v", err)
	}
	if _, err := pool.Exec(ctx, `
UPDATE collector_instances
SET enabled = TRUE, claims_enabled = TRUE, deactivated_at = $1
WHERE instance_id = 'jira-deactivated-only'`, now.Add(-time.Hour)); err != nil {
		t.Fatalf("set deactivated_at only: %v", err)
	}

	runID := seedRun(t, ctx, st)
	makeItem := func(id, inst string, status workflowv1.WorkItemStatus, createdAt, visibleAt time.Time, failureClass string) workflowv1.WorkItem {
		return workflowv1.WorkItem{
			WorkItemID:          id,
			RunID:               runID,
			CollectorKind:       "jira",
			CollectorInstanceID: inst,
			SourceSystem:        "jira",
			ScopeID:             "scope-" + id,
			AcceptanceUnitID:    "au-" + id,
			SourceRunID:         "sr-" + id,
			GenerationID:        "gen-" + id,
			Status:              status,
			VisibleAt:           visibleAt,
			LastFailureClass:    failureClass,
			CreatedAt:           createdAt,
			UpdatedAt:           createdAt,
		}
	}

	items := []workflowv1.WorkItem{
		// Active instance: recent unclaimed pending (2h old) -> MUST count.
		makeItem("active-recent", "jira-active", workflowv1.WorkItemStatusPending, now.Add(-2*time.Hour), time.Time{}, ""),
		// Active instance: old created_at (30d) but future visible_at (+5m) ->
		// COALESCE(visible_at, created_at) is within 7d -> MUST count as pending + retrying + failure class.
		makeItem("active-retry-future", "jira-active", workflowv1.WorkItemStatusPending, now.Add(-30*24*time.Hour), now.Add(5*time.Minute), "rate_limited"),
		// Active instance: stale unclaimed pending (>7d old, NULL visible_at) -> MUST be excluded.
		makeItem("active-stale-created", "jira-active", workflowv1.WorkItemStatusPending, now.Add(-17*24*time.Hour-12*time.Hour), time.Time{}, ""),
		// Active instance: stale pending with visible_at older than 7d -> MUST be excluded.
		makeItem("active-stale-visible", "jira-active", workflowv1.WorkItemStatusPending, now.Add(-10*24*time.Hour), now.Add(-7*24*time.Hour-time.Minute), ""),
		// Disabled instance: recent pending and future-visible pending with failure class -> MUST be excluded.
		makeItem("disabled-pending", "jira-disabled", workflowv1.WorkItemStatusPending, now.Add(-10*time.Minute), time.Time{}, ""),
		makeItem("disabled-retry-pending", "jira-disabled", workflowv1.WorkItemStatusPending, now.Add(-10*time.Minute), now.Add(3*time.Minute), "disabled_retry_leak"),
		// Disabled instance: non-pending failed_terminal -> MUST still count in counts, backpressure, and failure classes.
		makeItem("disabled-terminal", "jira-disabled", workflowv1.WorkItemStatusFailedTerminal, now.Add(-20*time.Minute), time.Time{}, "real_terminal"),
		// Claims-disabled instance: recent pending -> MUST be excluded.
		makeItem("no-claims-pending", "jira-no-claims", workflowv1.WorkItemStatusPending, now.Add(-5*time.Minute), time.Time{}, ""),
		// enabled=false only instance: recent pending -> MUST be excluded.
		makeItem("enabled-false-only-pending", "jira-enabled-false-only", workflowv1.WorkItemStatusPending, now.Add(-5*time.Minute), time.Time{}, ""),
		// deactivated_at IS NOT NULL only instance: recent pending -> MUST be excluded.
		makeItem("deactivated-only-pending", "jira-deactivated-only", workflowv1.WorkItemStatusPending, now.Add(-5*time.Minute), time.Time{}, ""),
	}
	if _, err := st.Enqueue(ctx, items); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot: %v", err)
	}

	if got := workItemStatusCount(snap.WorkItemStatusCounts, "pending"); got != 2 {
		t.Fatalf("work_item pending count = %d, want 2 (counts=%+v)", got, snap.WorkItemStatusCounts)
	}
	if got := workItemStatusCount(snap.WorkItemStatusCounts, "failed_terminal"); got != 1 {
		t.Fatalf("work_item failed_terminal count = %d, want 1 (counts=%+v)", got, snap.WorkItemStatusCounts)
	}

	wantAge := (2 * time.Hour).Seconds()
	if math.Abs(snap.OldestPendingAgeSeconds-wantAge) > 1.0 {
		t.Fatalf("oldest_pending_age_seconds = %v, want %v (+/- 1s)", snap.OldestPendingAgeSeconds, wantAge)
	}

	activeBP := findBackpressureRow(snap.CollectorBackpressure, "jira", "jira-active")
	if activeBP == nil {
		t.Fatalf("missing jira-active backpressure row: %+v", snap.CollectorBackpressure)
	}
	if activeBP.Pending != 2 || activeBP.Retrying != 1 {
		t.Fatalf("jira-active backpressure = %+v, want pending=2 retrying=1", activeBP)
	}
	if math.Abs(activeBP.OldestPendingAgeSeconds-wantAge) > 1.0 {
		t.Fatalf("jira-active oldest_pending_age_seconds = %v, want %v (+/- 1s)", activeBP.OldestPendingAgeSeconds, wantAge)
	}
	if len(activeBP.FailureClassCounts) != 1 || activeBP.FailureClassCounts[0] != (workflowv1.NamedCount{Name: "rate_limited", Count: 1}) {
		t.Fatalf("jira-active failure classes = %+v, want [rate_limited:1]", activeBP.FailureClassCounts)
	}

	disabledBP := findBackpressureRow(snap.CollectorBackpressure, "jira", "jira-disabled")
	if disabledBP == nil {
		t.Fatalf("missing jira-disabled backpressure row for failed_terminal item: %+v", snap.CollectorBackpressure)
	}
	if disabledBP.Pending != 0 || disabledBP.Retrying != 0 || disabledBP.TerminalFailed != 1 || disabledBP.OldestPendingAgeSeconds != 0 {
		t.Fatalf("jira-disabled backpressure = %+v, want pending=0 retrying=0 terminal=1 oldest_pending=0", disabledBP)
	}
	if len(disabledBP.FailureClassCounts) != 1 || disabledBP.FailureClassCounts[0] != (workflowv1.NamedCount{Name: "real_terminal", Count: 1}) {
		t.Fatalf("jira-disabled failure classes = %+v, want only [real_terminal:1] without disabled_retry_leak", disabledBP.FailureClassCounts)
	}

	for _, excludedInst := range []string{"jira-no-claims", "jira-enabled-false-only", "jira-deactivated-only"} {
		if row := findBackpressureRow(snap.CollectorBackpressure, "jira", excludedInst); row != nil {
			t.Fatalf("unexpected backpressure row for %s: %+v", excludedInst, row)
		}
	}
}

func TestCoordinatorStatusSnapshotStalePendingOnlyReportsZeroAndRespectsSevenDayBoundary(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Date(2026, 12, 31, 5, 0, 0, 0, time.UTC)

	if err := st.ReconcileInstances(ctx, now, []workflowv1.DesiredCollectorInstance{
		{
			InstanceID: "jira-active", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
		{
			InstanceID: "jira-deactivated", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: false, ClaimsEnabled: false,
		},
	}); err != nil {
		t.Fatalf("reconcile instances: %v", err)
	}

	runID := seedRun(t, ctx, st)
	makePending := func(id, inst string, createdAt time.Time) workflowv1.WorkItem {
		return workflowv1.WorkItem{
			WorkItemID:          id,
			RunID:               runID,
			CollectorKind:       "jira",
			CollectorInstanceID: inst,
			SourceSystem:        "jira",
			ScopeID:             "scope-" + id,
			AcceptanceUnitID:    "au-" + id,
			SourceRunID:         "sr-" + id,
			GenerationID:        "gen-" + id,
			Status:              workflowv1.WorkItemStatusPending,
			CreatedAt:           createdAt,
			UpdatedAt:           createdAt,
		}
	}

	// Only stale (>7d) and deactivated pending items exist.
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makePending("deactivated-old-1", "jira-deactivated", now.Add(-52*24*time.Hour)),
		makePending("deactivated-old-2", "jira-deactivated", now.Add(-52*24*time.Hour)),
		makePending("active-just-past-7d", "jira-active", now.Add(-7*24*time.Hour-time.Second)),
	}); err != nil {
		t.Fatalf("enqueue stale only: %v", err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot (stale only): %v", err)
	}
	if got := workItemStatusCount(snap.WorkItemStatusCounts, "pending"); got != 0 {
		t.Fatalf("stale-only pending count = %d, want 0 (counts=%+v)", got, snap.WorkItemStatusCounts)
	}
	if snap.OldestPendingAgeSeconds != 0 {
		t.Fatalf("stale-only oldest_pending_age_seconds = %v, want 0", snap.OldestPendingAgeSeconds)
	}
	if len(snap.CollectorBackpressure) != 0 {
		t.Fatalf("stale-only backpressure = %+v, want empty", snap.CollectorBackpressure)
	}

	// Add a pending item exactly at the 7-day inclusive boundary (>= now - 7d).
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makePending("active-exact-7d", "jira-active", now.Add(-7*24*time.Hour)),
	}); err != nil {
		t.Fatalf("enqueue boundary item: %v", err)
	}

	boundarySnap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot (exact 7d): %v", err)
	}
	if got := workItemStatusCount(boundarySnap.WorkItemStatusCounts, "pending"); got != 1 {
		t.Fatalf("boundary pending count = %d, want 1", got)
	}
	wantBoundaryAge := (7 * 24 * time.Hour).Seconds()
	if math.Abs(boundarySnap.OldestPendingAgeSeconds-wantBoundaryAge) > 1.0 {
		t.Fatalf("boundary oldest_pending_age_seconds = %v, want %v (+/- 1s)", boundarySnap.OldestPendingAgeSeconds, wantBoundaryAge)
	}
	bp := findBackpressureRow(boundarySnap.CollectorBackpressure, "jira", "jira-active")
	if bp == nil || bp.Pending != 1 {
		t.Fatalf("boundary jira-active backpressure = %+v, want pending=1", bp)
	}
}

func findRegistryCollectorRow(
	rows []workflowv1.RegistryCollectorWorkCounts,
	kind workflowv1.CollectorKind,
) *workflowv1.RegistryCollectorWorkCounts {
	for i := range rows {
		if rows[i].CollectorKind == kind {
			return &rows[i]
		}
	}
	return nil
}

func findRegistryMetadataTarget(
	rows []workflowv1.RegistryMetadataEcosystemCounts,
	ecosystem string,
) *workflowv1.RegistryMetadataEcosystemCounts {
	for i := range rows {
		if rows[i].Ecosystem == ecosystem {
			return &rows[i]
		}
	}
	return nil
}

func TestCoordinatorStatusSnapshotUndeclaredInstancePendingGraceWindow(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Date(2026, 12, 31, 5, 0, 0, 0, time.UTC)

	// Intentionally never reconcile "jira-undeclared" in collector_instances:
	// NOT EXISTS parity with Eshu core retains undeclared pending rows for the
	// 7-day grace window (startup before ReconcileInstances) and ages them out
	// once older than 7 days.
	runID := seedRun(t, ctx, st)
	makeUndeclared := func(id string, createdAt time.Time) workflowv1.WorkItem {
		return workflowv1.WorkItem{
			WorkItemID:          id,
			RunID:               runID,
			CollectorKind:       "jira",
			CollectorInstanceID: "jira-undeclared",
			SourceSystem:        "jira",
			ScopeID:             "scope-" + id,
			AcceptanceUnitID:    "au-" + id,
			SourceRunID:         "sr-" + id,
			GenerationID:        "gen-" + id,
			Status:              workflowv1.WorkItemStatusPending,
			CreatedAt:           createdAt,
			UpdatedAt:           createdAt,
		}
	}

	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makeUndeclared("undeclared-recent", now.Add(-30*time.Minute)),
		makeUndeclared("undeclared-stale", now.Add(-8*24*time.Hour)),
	}); err != nil {
		t.Fatalf("enqueue undeclared items: %v", err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot: %v", err)
	}
	if got := workItemStatusCount(snap.WorkItemStatusCounts, "pending"); got != 1 {
		t.Fatalf("undeclared pending count = %d, want 1 (recent retained, >7d excluded; counts=%+v)",
			got, snap.WorkItemStatusCounts)
	}
	wantAge := (30 * time.Minute).Seconds()
	if math.Abs(snap.OldestPendingAgeSeconds-wantAge) > 1.0 {
		t.Fatalf("undeclared oldest_pending_age_seconds = %v, want %v (+/- 1s)",
			snap.OldestPendingAgeSeconds, wantAge)
	}
	bp := findBackpressureRow(snap.CollectorBackpressure, "jira", "jira-undeclared")
	if bp == nil || bp.Pending != 1 {
		t.Fatalf("undeclared backpressure = %+v, want pending=1", bp)
	}
}

func TestCoordinatorStatusSnapshotRegistryActiveScopesAndStaleTargetsFilterPending(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Date(2026, 12, 31, 5, 0, 0, 0, time.UTC)

	if err := st.ReconcileInstances(ctx, now, []workflowv1.DesiredCollectorInstance{
		{
			InstanceID: "pkg-active", CollectorKind: "package_registry",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
		{
			InstanceID: "pkg-disabled", CollectorKind: "package_registry",
			Mode: workflowv1.CollectorModeScheduled, Enabled: false, ClaimsEnabled: false,
		},
		{
			InstanceID: "pkg-no-claims", CollectorKind: "package_registry",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: false,
		},
	}); err != nil {
		t.Fatalf("reconcile package_registry instances: %v", err)
	}

	runID := seedRun(t, ctx, st)
	makePkgPending := func(id, inst, eco string, age time.Duration) workflowv1.WorkItem {
		at := now.Add(-age)
		return workflowv1.WorkItem{
			WorkItemID:          id,
			RunID:               runID,
			CollectorKind:       "package_registry",
			CollectorInstanceID: inst,
			SourceSystem:        eco,
			ScopeID:             eco + ":" + id,
			AcceptanceUnitID:    "au-" + id,
			SourceRunID:         "sr-" + id,
			GenerationID:        "gen-" + id,
			ClaimEcosystem:      eco,
			Status:              workflowv1.WorkItemStatusPending,
			CreatedAt:           at,
			UpdatedAt:           at,
		}
	}

	// Enqueue only disabled, non-claiming, and >7d-stale pending items (all >24h old).
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makePkgPending("disabled-30h", "pkg-disabled", "npm", 30*time.Hour),
		makePkgPending("noclaims-30h", "pkg-no-claims", "npm", 30*time.Hour),
		makePkgPending("active-8d", "pkg-active", "pypi", 8*24*time.Hour),
	}); err != nil {
		t.Fatalf("enqueue inactive/stale registry pending items: %v", err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot (inactive/stale only): %v", err)
	}
	if got := workItemStatusCount(snap.WorkItemStatusCounts, "pending"); got != 0 {
		t.Fatalf("inactive/stale pending count = %d, want 0 (counts=%+v)", got, snap.WorkItemStatusCounts)
	}
	pkgRow := findRegistryCollectorRow(snap.RegistryCollectors, "package_registry")
	if pkgRow == nil || pkgRow.ActiveScopes != 0 {
		t.Fatalf("inactive/stale package_registry row = %+v, want active_scopes=0", pkgRow)
	}
	npmTarget := findRegistryMetadataTarget(snap.RegistryMetadataTargets, "npm")
	if npmTarget == nil || npmTarget.Planned != 2 || npmTarget.Stale != 0 {
		t.Fatalf("inactive/stale npm target = %+v, want planned=2 stale=0", npmTarget)
	}
	pypiTarget := findRegistryMetadataTarget(snap.RegistryMetadataTargets, "pypi")
	if pypiTarget == nil || pypiTarget.Planned != 1 || pypiTarget.Stale != 0 {
		t.Fatalf("inactive/stale pypi target = %+v, want planned=1 stale=0", pypiTarget)
	}

	// Add one active recent (<7d, >24h) package_registry pending item.
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makePkgPending("active-30h", "pkg-active", "cargo", 30*time.Hour),
	}); err != nil {
		t.Fatalf("enqueue active registry pending item: %v", err)
	}

	activeSnap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot (with active item): %v", err)
	}
	if got := workItemStatusCount(activeSnap.WorkItemStatusCounts, "pending"); got != 1 {
		t.Fatalf("active pending count = %d, want 1", got)
	}
	activePkgRow := findRegistryCollectorRow(activeSnap.RegistryCollectors, "package_registry")
	if activePkgRow == nil || activePkgRow.ActiveScopes != 1 {
		t.Fatalf("active package_registry row = %+v, want active_scopes=1", activePkgRow)
	}
	cargoTarget := findRegistryMetadataTarget(activeSnap.RegistryMetadataTargets, "cargo")
	if cargoTarget == nil || cargoTarget.Planned != 1 || cargoTarget.Stale != 1 {
		t.Fatalf("active cargo target = %+v, want planned=1 stale=1", cargoTarget)
	}
	if npmAfter := findRegistryMetadataTarget(activeSnap.RegistryMetadataTargets, "npm"); npmAfter == nil || npmAfter.Stale != 0 {
		t.Fatalf("npm target after active enqueue = %+v, want stale=0", npmAfter)
	}
	if pypiAfter := findRegistryMetadataTarget(activeSnap.RegistryMetadataTargets, "pypi"); pypiAfter == nil || pypiAfter.Stale != 0 {
		t.Fatalf("pypi target after active enqueue = %+v, want stale=0", pypiAfter)
	}
}
