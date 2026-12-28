// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package coordinator_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/eshu-hq/eshu-sdk/workflowv1"
	"github.com/eshu-hq/eshu-workflow/coordinator"
	"github.com/eshu-hq/eshu-workflow/internal/telemetry"
)

// orderTrackingPlane embeds fakePlane and allows injecting targeted control-plane
// answers and errors without complicating the shared fake.
type orderTrackingPlane struct {
	*fakePlane
	mu                     sync.Mutex
	createdCollector       []string
	listInstancesErr       error
	listRunsErr            error
	createRunErr           error
	enqueueErr             error
	enqueueOverride        *int
	reapErr                error
	reapReturn             []workflowv1.Claim
	reconcileRunsErr       error
	reconcileRunsCount     int
	depthFamilies          []workflowv1.FamilyQueueDepth
	failReconcileAfter     int
	reconcileCalls         int
	failReapAfter          int
	reapCalls              int
	failReconcileRunsAfter int
	reconcileRunsCalls     int
}

func (p *orderTrackingPlane) ReconcileCollectorInstances(ctx context.Context, now time.Time, desired []workflowv1.DesiredCollectorInstance) error {
	p.mu.Lock()
	p.reconcileCalls++
	failNow := p.failReconcileAfter > 0 && p.reconcileCalls > p.failReconcileAfter
	p.mu.Unlock()
	if failNow {
		return errors.New("periodic reconcile failed")
	}
	return p.fakePlane.ReconcileCollectorInstances(ctx, now, desired)
}

func (p *orderTrackingPlane) ListCollectorInstances(ctx context.Context) ([]workflowv1.CollectorInstance, error) {
	if p.listInstancesErr != nil {
		return nil, p.listInstancesErr
	}
	return p.fakePlane.ListCollectorInstances(ctx)
}

func (p *orderTrackingPlane) ListRuns(ctx context.Context, req workflowv1.ListRunsRequest) (workflowv1.ListRunsResponse, error) {
	if p.listRunsErr != nil {
		return workflowv1.ListRunsResponse{}, p.listRunsErr
	}
	return p.fakePlane.ListRuns(ctx, req)
}

func (p *orderTrackingPlane) CreateRun(ctx context.Context, run workflowv1.Run) error {
	if p.createRunErr != nil {
		return p.createRunErr
	}
	p.mu.Lock()
	p.createdCollector = append(p.createdCollector, run.RequestedCollector)
	p.mu.Unlock()
	return p.fakePlane.CreateRun(ctx, run)
}

func (p *orderTrackingPlane) EnqueueWorkItems(ctx context.Context, items []workflowv1.WorkItem) (int, error) {
	if p.enqueueErr != nil {
		return 0, p.enqueueErr
	}
	if p.enqueueOverride != nil {
		return *p.enqueueOverride, nil
	}
	return p.fakePlane.EnqueueWorkItems(ctx, items)
}

func (p *orderTrackingPlane) ReapExpiredClaims(ctx context.Context, now time.Time, limit int, delay time.Duration) ([]workflowv1.Claim, error) {
	p.mu.Lock()
	p.reapCalls++
	failNow := p.failReapAfter > 0 && p.reapCalls > p.failReapAfter
	p.mu.Unlock()
	if failNow {
		return nil, errors.New("periodic reap failed")
	}
	if p.reapErr != nil {
		return nil, p.reapErr
	}
	if p.reapReturn != nil {
		return p.reapReturn, nil
	}
	return p.fakePlane.ReapExpiredClaims(ctx, now, limit, delay)
}

func (p *orderTrackingPlane) ReconcileWorkflowRuns(ctx context.Context, now time.Time) (int, error) {
	p.mu.Lock()
	p.reconcileRunsCalls++
	failNow := p.failReconcileRunsAfter > 0 && p.reconcileRunsCalls > p.failReconcileRunsAfter
	p.mu.Unlock()
	if failNow {
		return 0, errors.New("periodic run reconcile failed")
	}
	if p.reconcileRunsErr != nil {
		return 0, p.reconcileRunsErr
	}
	if p.reconcileRunsCount > 0 {
		return p.reconcileRunsCount, nil
	}
	return p.fakePlane.ReconcileWorkflowRuns(ctx, now)
}

func (p *orderTrackingPlane) QueueDepthSnapshot(ctx context.Context) (workflowv1.QueueDepthSnapshot, error) {
	if len(p.depthFamilies) > 0 {
		return workflowv1.QueueDepthSnapshot{
			Families: p.depthFamilies,
			AsOf:     time.Now().UTC(),
		}, nil
	}
	return p.fakePlane.QueueDepthSnapshot(ctx)
}

// TestSkewedWeightsStillPlanStarvationTail verifies that when a heavy family
// consumes every weighted round-robin draw for the pass, unreached families
// still plan in deterministic sorted order rather than starving.
func TestSkewedWeightsStillPlanStarvationTail(t *testing.T) {
	plane := &orderTrackingPlane{
		fakePlane: newFakePlane(),
		depthFamilies: []workflowv1.FamilyQueueDepth{
			{CollectorKind: "jira", Pending: 7, Claimed: 2},
		},
	}
	planners := coordinator.NewRegistry()
	for _, kind := range []string{"jira", "pagerduty", "loki", "github"} {
		planners.Register(workflowv1.CollectorKind(kind), &recordingPlanner{
			targets: []coordinator.PlanTarget{{ScopeID: "scope-a"}},
		})
	}

	heavy := schedulableInstance("jira-1", "jira")
	heavy.Configuration = `{"fairness_weight":20,"targets":[{"scope_id":"scope-a"}]}`
	disabled := schedulableInstance("jira-disabled", "jira")
	disabled.Enabled = false

	reg := prometheus.NewRegistry()
	svc := coordinator.Service{
		Config: activeConfig(
			heavy,
			disabled,
			schedulableInstance("pd-1", "pagerduty"),
			schedulableInstance("loki-2", "loki"),
			schedulableInstance("loki-1", "loki"),
			schedulableInstance("gh-1", "github"),
		),
		Plane:       plane,
		Planners:    planners,
		Instruments: telemetry.NewInstruments(reg),
		Logger:      slog.New(slog.DiscardHandler),
	}

	if err := svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	want := []string{"jira-1", "gh-1", "loki-1", "loki-2", "pd-1"}
	if strings.Join(plane.createdCollector, ",") != strings.Join(want, ",") {
		t.Fatalf("planned order = %v, want %v", plane.createdCollector, want)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	foundDepth := false
	for _, mf := range families {
		if mf.GetName() == "workflow_queue_depth" && len(mf.GetMetric()) >= 2 {
			foundDepth = true
		}
	}
	if !foundDepth {
		t.Fatal("expected workflow_queue_depth metrics to be recorded from snapshot")
	}
}

func TestReconcileHandlesZeroSchedulableAndBadFairnessWeight(t *testing.T) {
	plane := newFakePlane()
	off := schedulableInstance("jira-off", "jira")
	off.ClaimsEnabled = false
	svc := coordinator.Service{
		Config:   activeConfig(off),
		Plane:    plane,
		Planners: coordinator.NewRegistry(),
		Logger:   slog.New(slog.DiscardHandler),
	}
	if err := svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile with zero schedulable instances: %v", err)
	}

	badWeight := schedulableInstance("jira-bad", "jira")
	badWeight.Configuration = `{"fairness_weight":0}`
	svc.Config = activeConfig(badWeight)
	if err := svc.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "order families") {
		t.Fatalf("expected fairness weight failure, got %v", err)
	}
}

func TestPlaneErrorsSurfaceAcrossCoordinatorPasses(t *testing.T) {
	planners := coordinator.NewRegistry()
	planners.Register("jira", &recordingPlanner{targets: []coordinator.PlanTarget{{ScopeID: "scope-a"}}})
	baseCfg := activeConfig(schedulableInstance("jira-primary", "jira"))

	t.Run("list instances error", func(t *testing.T) {
		plane := &orderTrackingPlane{fakePlane: newFakePlane(), listInstancesErr: errors.New("db down")}
		svc := coordinator.Service{Config: baseCfg, Plane: plane, Planners: planners}
		if err := svc.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "list durable collector instances") {
			t.Fatalf("got %v, want list durable collector instances error", err)
		}
	})

	t.Run("guard list runs error", func(t *testing.T) {
		plane := &orderTrackingPlane{fakePlane: newFakePlane(), listRunsErr: errors.New("runs unavailable")}
		svc := coordinator.Service{Config: baseCfg, Plane: plane, Planners: planners}
		if err := svc.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "guard:") {
			t.Fatalf("got %v, want guard error", err)
		}
	})

	t.Run("create run error", func(t *testing.T) {
		plane := &orderTrackingPlane{fakePlane: newFakePlane(), createRunErr: errors.New("create rejected")}
		svc := coordinator.Service{Config: baseCfg, Plane: plane, Planners: planners}
		if err := svc.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "create run:") {
			t.Fatalf("got %v, want create run error", err)
		}
	})

	t.Run("enqueue error and invalid admission count", func(t *testing.T) {
		plane := &orderTrackingPlane{fakePlane: newFakePlane(), enqueueErr: errors.New("enqueue rejected")}
		svc := coordinator.Service{Config: baseCfg, Plane: plane, Planners: planners}
		if err := svc.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "enqueue:") {
			t.Fatalf("got %v, want enqueue error", err)
		}

		overInserted := 99
		plane2 := &orderTrackingPlane{fakePlane: newFakePlane(), enqueueOverride: &overInserted}
		svc2 := coordinator.Service{Config: baseCfg, Plane: plane2, Planners: planners}
		if err := svc2.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "admission:") {
			t.Fatalf("got %v, want admission validation error", err)
		}
	})

	t.Run("reap and reconcile runs counts and errors", func(t *testing.T) {
		plane := &orderTrackingPlane{
			fakePlane:          newFakePlane(),
			reapReturn:         []workflowv1.Claim{{ClaimID: "c-1"}},
			reconcileRunsCount: 2,
		}
		svc := coordinator.Service{Config: baseCfg, Plane: plane, Planners: planners, Logger: slog.New(slog.DiscardHandler)}
		if err := svc.Reap(context.Background()); err != nil {
			t.Fatalf("reap with claims: %v", err)
		}
		if err := svc.ReconcileRuns(context.Background()); err != nil {
			t.Fatalf("reconcile runs with transitions: %v", err)
		}

		plane.reapErr = errors.New("reap boom")
		plane.reconcileRunsErr = errors.New("runs boom")
		if err := svc.Reap(context.Background()); err == nil || !strings.Contains(err.Error(), "reap expired claims") {
			t.Fatalf("got %v, want reap error", err)
		}
		if err := svc.ReconcileRuns(context.Background()); err == nil || !strings.Contains(err.Error(), "reconcile workflow runs") {
			t.Fatalf("got %v, want reconcile workflow runs error", err)
		}
	})
}

func TestRunZeroConfigDefaultsCancelDuringRetryAndTickError(t *testing.T) {
	// Zero Config fills defaults (dark mode) and shuts down on ctx cancel.
	plane := newFakePlane()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	svc := coordinator.Service{Plane: plane, Planners: coordinator.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}
	if err := svc.Run(ctx); err != nil {
		t.Fatalf("run with zero config defaults: %v", err)
	}

	// Context cancellation during startup retry backoff returns promptly.
	retryPlane := newFakePlane()
	retryPlane.reconcileFailures = 10
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer retryCancel()
	retryCfg := coordinator.Config{
		StartupReconcileAttempts: 5,
		StartupReconcileInterval: time.Second,
	}
	retrySvc := coordinator.Service{Config: retryCfg, Plane: retryPlane, Planners: coordinator.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}
	if err := retrySvc.Run(retryCtx); err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded during startup backoff, got %v", err)
	}

	// Periodic reconcile, reap, and run-reconcile tick failures return from Run.
	tickPlane := &orderTrackingPlane{fakePlane: newFakePlane(), failReconcileAfter: 1}
	tickCfg := coordinator.Config{ReconcileInterval: 5 * time.Millisecond}
	tickSvc := coordinator.Service{Config: tickCfg, Plane: tickPlane, Planners: coordinator.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}
	if err := tickSvc.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "reconcile collector instances") {
		t.Fatalf("expected periodic reconcile error, got %v", err)
	}

	reapPlane := &orderTrackingPlane{fakePlane: newFakePlane(), failReapAfter: 1}
	reapCfg := activeConfig()
	reapCfg.ReapInterval = 5 * time.Millisecond
	reapSvc := coordinator.Service{Config: reapCfg, Plane: reapPlane, Planners: coordinator.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}
	if err := reapSvc.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "reap expired claims") {
		t.Fatalf("expected periodic reap error, got %v", err)
	}

	runsPlane := &orderTrackingPlane{fakePlane: newFakePlane(), failReconcileRunsAfter: 1}
	runsCfg := activeConfig()
	runsCfg.RunReconcileInterval = 5 * time.Millisecond
	runsSvc := coordinator.Service{Config: runsCfg, Plane: runsPlane, Planners: coordinator.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}
	if err := runsSvc.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "reconcile workflow runs") {
		t.Fatalf("expected periodic run-reconcile error, got %v", err)
	}
}
