// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// TestClaimWithFloorWrapsQuotaCauseAndFloorError proves that when both the
// quota-gated claim and the degraded floor fallback fail, the returned error
// preserves both causes in its unwrap chain (issue #66).
func TestClaimWithFloorWrapsQuotaCauseAndFloorError(t *testing.T) {
	t.Parallel()

	pool, err := pgxpool.New(context.Background(), "postgres://127.0.0.1:1/unused?sslmode=disable")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	st := &Store{
		pool:      pool,
		floor:     1,
		floorUsed: map[floorKey]int{},
		logger:    slog.New(slog.DiscardHandler),
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cause := errors.New("quota-gated claim sentinel")
	floorErr := context.Canceled
	selector := workflowv1.ClaimSelector{
		CollectorKind:       workflowv1.CollectorKind("jira"),
		CollectorInstanceID: "jira-primary",
		OwnerID:             "owner-1",
		ClaimID:             "claim-1",
	}

	_, gotErr := st.claimWithFloor(ctx, selector, time.Now().UTC(), time.Minute, cause)
	if gotErr == nil {
		t.Fatal("claimWithFloor() error = nil, want wrapped error")
	}
	if !errors.Is(gotErr, floorErr) {
		t.Errorf("errors.Is(gotErr, floorErr) = false, want true (gotErr = %v)", gotErr)
	}
	if !errors.Is(gotErr, cause) {
		t.Errorf("errors.Is(gotErr, cause) = false, want true (gotErr = %v)", gotErr)
	}
}
