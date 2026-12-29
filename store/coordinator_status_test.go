// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"math"
	"testing"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

func TestCoordinatorStatusSnapshotEmptyAndValidation(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)

	if _, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{
		RecentFailureWindowSeconds: -1,
	}, now); !isCode(err, workflowv1.CodeInvalid) {
		t.Fatalf("negative window error = %v, want invalid", err)
	}
	if _, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{
		RecentFailureWindowSeconds: math.MaxInt64,
	}, now); !isCode(err, workflowv1.CodeInvalid) {
		t.Fatalf("overflow window error = %v, want invalid", err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("empty snapshot: %v", err)
	}
	if !snap.AsOf.Equal(now) {
		t.Fatalf("as_of = %s, want %s", snap.AsOf, now)
	}
	if len(snap.CollectorInstances) != 0 || len(snap.RunStatusCounts) != 0 ||
		len(snap.WorkItemStatusCounts) != 0 || len(snap.CompletenessCounts) != 0 ||
		len(snap.CollectorBackpressure) != 0 || len(snap.UnresolvedTerminalFailures) != 0 {
		t.Fatalf("expected empty aggregates, got %+v", snap)
	}
	if snap.RecentFailures == nil || snap.RecentFailures.WindowSeconds != workflowv1.DefaultRecentFailureWindowSeconds {
		t.Fatalf("recent failures = %+v, want default window", snap.RecentFailures)
	}
	if len(snap.RegistryCollectors) != 2 {
		t.Fatalf("registry collectors = %+v, want oci_registry and package_registry", snap.RegistryCollectors)
	}
}

func TestCoordinatorStatusSnapshotAggregatesAndFencing(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)

	// Reconcile enabled (with scan_interval), disabled, and registry instances.
	if err := st.ReconcileInstances(ctx, now, []workflowv1.DesiredCollectorInstance{
		{
			InstanceID: "jira-primary", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
			Configuration: `{"scan_interval":"20m"}`,
		},
		{
			InstanceID: "jira-disabled", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: false, ClaimsEnabled: false,
		},
		{
			InstanceID: "pkg-primary", CollectorKind: "package_registry",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
			Configuration: `{"scan_interval":"not-a-duration"}`,
		},
		{
			InstanceID: "oci-primary", CollectorKind: "oci_registry",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
		},
	}); err != nil {
		t.Fatalf("reconcile instances: %v", err)
	}

	// Seed runs: active, recent failed, aged failed.
	createRunAt(t, st, ctx, "run-active", workflowv1.RunStatusCollectionActive, now.Add(-5*time.Minute))
	createRunAt(t, st, ctx, "run-fail-recent", workflowv1.RunStatusFailed, now.Add(-10*time.Minute))
	createRunAt(t, st, ctx, "run-fail-old", workflowv1.RunStatusFailed, now.Add(-2*time.Hour))

	// Seed completeness: recent blocked + aged blocked + complete.
	if err := st.UpsertCompleteness(ctx, []workflowv1.CompletenessState{
		{
			RunID: "run-active", CollectorKind: "jira", Keyspace: "facts", PhaseName: "p1",
			Status: "blocked", ObservedAt: now.Add(-5 * time.Minute), UpdatedAt: now.Add(-5 * time.Minute),
		},
		{
			RunID: "run-fail-old", CollectorKind: "jira", Keyspace: "facts", PhaseName: "p2",
			Status: "blocked", ObservedAt: now.Add(-2 * time.Hour), UpdatedAt: now.Add(-2 * time.Hour),
		},
		{
			RunID: "run-active", CollectorKind: "jira", Keyspace: "facts", PhaseName: "p3",
			Status: "complete", ObservedAt: now.Add(-1 * time.Minute), UpdatedAt: now.Add(-1 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("upsert completeness: %v", err)
	}

	// Seed work items: pending (aged 120s), claimed (one active, one overdue),
	// retrying (visible in future with failure class), expired (recent).
	pendingItem := seedItem("run-active", "wi-pending", false)
	pendingItem.CreatedAt = now.Add(-2 * time.Minute)
	pendingItem.UpdatedAt = now.Add(-2 * time.Minute)

	claimTarget := seedItem("run-active", "wi-claimed-ok", false)
	claimTarget.CreatedAt = now.Add(-90 * time.Second)
	claimTarget.UpdatedAt = now.Add(-90 * time.Second)

	overdueTarget := seedItem("run-active", "wi-claimed-overdue", false)
	overdueTarget.CreatedAt = now.Add(-80 * time.Second)
	overdueTarget.UpdatedAt = now.Add(-80 * time.Second)

	retryItem := seedItem("run-active", "wi-retrying", false)
	retryItem.Status = workflowv1.WorkItemStatusFailedRetryable
	retryItem.VisibleAt = now.Add(45 * time.Second)
	retryItem.LastFailureClass = "rate_limited"
	retryItem.CreatedAt = now.Add(-1 * time.Minute)
	retryItem.UpdatedAt = now.Add(-30 * time.Second)

	expiredItem := seedItem("run-active", "wi-expired", false)
	expiredItem.Status = workflowv1.WorkItemStatusExpired
	expiredItem.LastFailureClass = "lease_expired"
	expiredItem.CreatedAt = now.Add(-10 * time.Minute)
	expiredItem.UpdatedAt = now.Add(-5 * time.Minute)

	// Registry items: package_registry (npm + pypi) and oci_registry.
	pkgDone := workflowv1.WorkItem{
		WorkItemID: "pkg-done", RunID: "run-active",
		CollectorKind: "package_registry", CollectorInstanceID: "pkg-primary",
		SourceSystem: "npm", ScopeID: "npm:lodash",
		AcceptanceUnitID: "au-pkg-1", SourceRunID: "sr-pkg-1", GenerationID: "gen-pkg-1",
		ClaimEcosystem: "npm", Status: workflowv1.WorkItemStatusCompleted,
		CreatedAt: now.Add(-2 * time.Hour), UpdatedAt: now.Add(-1 * time.Hour),
	}
	pkgStale := workflowv1.WorkItem{
		WorkItemID: "pkg-stale", RunID: "run-active",
		CollectorKind: "package_registry", CollectorInstanceID: "pkg-primary",
		SourceSystem: "pypi", ScopeID: "pypi:requests",
		AcceptanceUnitID: "au-pkg-2", SourceRunID: "sr-pkg-2", GenerationID: "gen-pkg-2",
		ClaimEcosystem: "pypi", Status: workflowv1.WorkItemStatusFailedRetryable,
		LastFailureClass: " registry_rate_limited ",
		CreatedAt:        now.Add(-48 * time.Hour), UpdatedAt: now.Add(-30 * time.Hour),
	}
	ociTerminal := workflowv1.WorkItem{
		WorkItemID: "oci-term", RunID: "run-active",
		CollectorKind: "oci_registry", CollectorInstanceID: "oci-primary",
		SourceSystem: "oci", ScopeID: "oci:app",
		AcceptanceUnitID: "au-oci-1", SourceRunID: "sr-oci-1", GenerationID: "gen-oci-1",
		Status: workflowv1.WorkItemStatusFailedTerminal, LastFailureClass: "auth_denied",
		CreatedAt: now.Add(-20 * time.Minute), UpdatedAt: now.Add(-10 * time.Minute),
	}

	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		claimTarget, overdueTarget, pendingItem, retryItem, expiredItem,
		pkgDone, pkgStale, ociTerminal,
	}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Claim two jira items: one overdue (lease expired 10s ago), one active (lease valid +50s).
	if resp, err := st.ClaimNext(ctx, workflowv1.ClaimSelector{
		CollectorKind: "jira", CollectorInstanceID: "jira-primary",
		OwnerID: "owner-1", ClaimID: "claim-overdue",
	}, now.Add(-70*time.Second), 60*time.Second); err != nil || !resp.Issued {
		t.Fatalf("claim overdue: resp=%+v err=%v", resp, err)
	}
	if resp, err := st.ClaimNext(ctx, workflowv1.ClaimSelector{
		CollectorKind: "jira", CollectorInstanceID: "jira-primary",
		OwnerID: "owner-2", ClaimID: "claim-active",
	}, now.Add(-10*time.Second), 60*time.Second); err != nil || !resp.Issued {
		t.Fatalf("claim active: resp=%+v err=%v", resp, err)
	}

	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{
		RecentFailureWindowSeconds: 1800,
	}, now)
	if err != nil {
		t.Fatalf("CoordinatorStatusSnapshot: %v", err)
	}
	if len(snap.CollectorInstances) != 4 {
		t.Fatalf("instances = %d, want 4", len(snap.CollectorInstances))
	}
	if snap.ActiveClaims != 2 || snap.OverdueClaims != 1 {
		t.Fatalf("claims = active:%d overdue:%d, want 2/1", snap.ActiveClaims, snap.OverdueClaims)
	}
	if snap.OldestPendingAgeSeconds < 70 {
		t.Fatalf("oldest_pending_age_seconds = %v, want >= 70", snap.OldestPendingAgeSeconds)
	}
	if snap.RecentFailures == nil ||
		snap.RecentFailures.FailedRuns != 1 ||
		snap.RecentFailures.BlockedCompleteness != 1 ||
		snap.RecentFailures.TerminalWorkItems != 2 {
		t.Fatalf("recent failures = %+v, want failed_runs=1 blocked=1 terminal=2", snap.RecentFailures)
	}

	// Verify backpressure row for jira-primary includes failure classes and active claims.
	var jiraBP *workflowv1.CollectorBackpressureRow
	for i := range snap.CollectorBackpressure {
		if snap.CollectorBackpressure[i].CollectorInstanceID == "jira-primary" {
			jiraBP = &snap.CollectorBackpressure[i]
		}
	}
	if jiraBP == nil {
		t.Fatalf("missing jira-primary backpressure row: %+v", snap.CollectorBackpressure)
	}
	if jiraBP.Pending != 1 || jiraBP.Claimed != 2 || jiraBP.Retrying != 1 || jiraBP.Expired != 1 ||
		jiraBP.ActiveClaims != 2 || jiraBP.OverdueClaims != 1 || jiraBP.NextRetryDelaySeconds < 40 {
		t.Fatalf("jira backpressure = %+v", jiraBP)
	}
	if len(jiraBP.FailureClassCounts) != 2 {
		t.Fatalf("jira failure class counts = %+v, want 2 (lease_expired, rate_limited)", jiraBP.FailureClassCounts)
	}

	// Verify registry collectors and metadata targets.
	if len(snap.RegistryCollectors) != 2 {
		t.Fatalf("registry collectors = %+v, want 2", snap.RegistryCollectors)
	}
	ociRow, pkgRow := snap.RegistryCollectors[0], snap.RegistryCollectors[1]
	if ociRow.CollectorKind != "oci_registry" || ociRow.ConfiguredInstances != 1 || ociRow.TerminalFailures != 1 ||
		len(ociRow.FailureClassCounts) != 1 || ociRow.FailureClassCounts[0].Name != "auth_denied" {
		t.Fatalf("oci_registry row = %+v", ociRow)
	}
	if pkgRow.CollectorKind != "package_registry" || pkgRow.ConfiguredInstances != 1 ||
		pkgRow.ActiveScopes != 1 || pkgRow.RecentCompletedGenerations != 1 ||
		pkgRow.RetryableFailures != 1 || pkgRow.LastCompletedAt.IsZero() {
		t.Fatalf("package_registry row = %+v", pkgRow)
	}
	if len(snap.RegistryMetadataTargets) != 2 ||
		snap.RegistryMetadataTargets[0].Ecosystem != "npm" || snap.RegistryMetadataTargets[0].Completed != 1 ||
		snap.RegistryMetadataTargets[1].Ecosystem != "pypi" || snap.RegistryMetadataTargets[1].Stale != 1 ||
		snap.RegistryMetadataTargets[1].RateLimited != 1 {
		t.Fatalf("registry metadata targets = %+v", snap.RegistryMetadataTargets)
	}
}

func TestCoordinatorStatusSnapshotUnresolvedTerminalFailuresAndCutoffs(t *testing.T) {
	st, ctx := openFreshStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)

	if err := st.ReconcileInstances(ctx, now, []workflowv1.DesiredCollectorInstance{
		{
			InstanceID: "jira-primary", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: true, ClaimsEnabled: true,
			Configuration: `{"scan_interval":"20m"}`, // 3x = 60m derived window
		},
		{
			InstanceID: "jira-disabled", CollectorKind: "jira",
			Mode: workflowv1.CollectorModeScheduled, Enabled: false, ClaimsEnabled: false,
		},
	}); err != nil {
		t.Fatalf("reconcile instances: %v", err)
	}

	runID := seedRun(t, ctx, st)
	makeItem := func(id, inst, scope string, status workflowv1.WorkItemStatus, class string, at time.Time) workflowv1.WorkItem {
		return workflowv1.WorkItem{
			WorkItemID: id, RunID: runID, CollectorKind: "jira",
			CollectorInstanceID: inst, SourceSystem: "jira", ScopeID: scope,
			AcceptanceUnitID: "au-" + id, SourceRunID: "sr-" + id, GenerationID: "gen-" + id,
			Status: status, LastFailureClass: class, CreatedAt: at, UpdatedAt: at,
		}
	}

	// Scope A: completed at -50m, then failed_terminal (auth) at -45m (within 60m derived window),
	// and newer failed_terminal (auth) at -10m -> DISTINCT ON keeps -10m with prior_completed_at = -50m.
	// Also different class (quota) at -20m on same scope A -> kept alongside auth!
	// Scope B: failed_terminal at -20m, then completed at -5m -> resolved, must NOT appear!
	// Scope C: failed_terminal at -90m -> outside 60m derived window, must NOT appear!
	// Disabled instance: failed_terminal at -5m -> disabled instance excluded!
	priorCompleted := now.Add(-50 * time.Minute)
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{
		makeItem("a-done", "jira-primary", "scope-a", workflowv1.WorkItemStatusCompleted, "", priorCompleted),
		makeItem("a-fail-old", "jira-primary", "scope-a", workflowv1.WorkItemStatusFailedTerminal, "auth_failed", now.Add(-45*time.Minute)),
		makeItem("a-fail-new", "jira-primary", "scope-a", workflowv1.WorkItemStatusFailedTerminal, "auth_failed", now.Add(-10*time.Minute)),
		makeItem("a-fail-quota", "jira-primary", "scope-a", workflowv1.WorkItemStatusFailedTerminal, "quota_exceeded", now.Add(-20*time.Minute)),
		makeItem("b-fail", "jira-primary", "scope-b", workflowv1.WorkItemStatusFailedTerminal, "auth_failed", now.Add(-20*time.Minute)),
		makeItem("b-done", "jira-primary", "scope-b", workflowv1.WorkItemStatusCompleted, "", now.Add(-5*time.Minute)),
		makeItem("c-aged", "jira-primary", "scope-c", workflowv1.WorkItemStatusFailedTerminal, "auth_failed", now.Add(-90*time.Minute)),
		makeItem("disabled-fail", "jira-disabled", "scope-d", workflowv1.WorkItemStatusFailedTerminal, "auth_failed", now.Add(-5*time.Minute)),
	}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Default derived 60m cutoff (3 x 20m scan_interval).
	snap, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{}, now)
	if err != nil {
		t.Fatalf("default cutoff snapshot: %v", err)
	}
	if len(snap.UnresolvedTerminalFailures) != 2 {
		t.Fatalf("unresolved = %+v, want 2 (a-fail-new, a-fail-quota)", snap.UnresolvedTerminalFailures)
	}
	if snap.UnresolvedTerminalFailures[0].WorkItemID != "a-fail-new" ||
		!snap.UnresolvedTerminalFailures[0].PriorCompletedAt.Equal(priorCompleted) {
		t.Fatalf("first failure = %+v, want a-fail-new with prior_completed_at=%s",
			snap.UnresolvedTerminalFailures[0], priorCompleted)
	}
	if snap.UnresolvedTerminalFailures[1].WorkItemID != "a-fail-quota" ||
		!snap.UnresolvedTerminalFailures[1].PriorCompletedAt.Equal(priorCompleted) {
		t.Fatalf("second failure = %+v, want a-fail-quota with prior_completed_at=%s",
			snap.UnresolvedTerminalFailures[1], priorCompleted)
	}

	// Explicit cutoff override narrows to last 15m -> only a-fail-new remains.
	narrow, err := st.CoordinatorStatusSnapshot(ctx, workflowv1.CoordinatorStatusSnapshotRequest{
		TerminalFailureCutoffs: []workflowv1.TerminalFailureCutoff{{
			CollectorKind: "jira", InstanceID: "jira-primary", Cutoff: now.Add(-15 * time.Minute),
		}},
	}, now)
	if err != nil {
		t.Fatalf("narrow cutoff snapshot: %v", err)
	}
	if len(narrow.UnresolvedTerminalFailures) != 1 || narrow.UnresolvedTerminalFailures[0].WorkItemID != "a-fail-new" {
		t.Fatalf("narrow unresolved = %+v, want only a-fail-new", narrow.UnresolvedTerminalFailures)
	}
}
