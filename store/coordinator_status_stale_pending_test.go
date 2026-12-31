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

	// Isolate the single-flag states enabled=false (alone) and
	// deactivated_at IS NOT NULL (alone) so every OR branch is proven.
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
