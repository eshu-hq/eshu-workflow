// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/eshu-hq/eshu-workflow/store"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// claimRow mirrors the failure columns of one workflow_claims row.
type claimRow struct {
	status            string
	failureClass      *string
	failureMessage    *string
	failureOperation  *string
	failureStatusCode *int
	failureTerminal   *bool
}

// itemRow mirrors the last_failure columns of one workflow_work_items row.
type itemRow struct {
	status              string
	attemptCount        int
	currentFencingToken int64
	currentClaimID      *string
	visibleAt           *time.Time
	lastFailureClass    *string
	lastFailureMessage  *string
	lastFailureOp       *string
	lastFailureCode     *int
	lastFailureTerminal *bool
}

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), testDSN(t))
	if err != nil {
		t.Fatalf("open test pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func readClaimRow(t *testing.T, pool *pgxpool.Pool, claimID string) claimRow {
	t.Helper()
	var row claimRow
	err := pool.QueryRow(context.Background(), `
SELECT status, failure_class, failure_message, failure_operation,
       failure_status_code, failure_terminal
FROM workflow_claims WHERE claim_id = $1`, claimID).Scan(
		&row.status, &row.failureClass, &row.failureMessage,
		&row.failureOperation, &row.failureStatusCode, &row.failureTerminal,
	)
	if err != nil {
		t.Fatalf("read claim %q: %v", claimID, err)
	}
	return row
}

func readItemRow(t *testing.T, pool *pgxpool.Pool, itemID string) itemRow {
	t.Helper()
	var row itemRow
	err := pool.QueryRow(context.Background(), `
SELECT status, attempt_count, current_fencing_token, current_claim_id,
       visible_at, last_failure_class, last_failure_message,
       last_failure_operation, last_failure_status_code, last_failure_terminal
FROM workflow_work_items WHERE work_item_id = $1`, itemID).Scan(
		&row.status, &row.attemptCount, &row.currentFencingToken,
		&row.currentClaimID, &row.visibleAt, &row.lastFailureClass,
		&row.lastFailureMessage, &row.lastFailureOp, &row.lastFailureCode,
		&row.lastFailureTerminal,
	)
	if err != nil {
		t.Fatalf("read item %q: %v", itemID, err)
	}
	return row
}

func forceVisible(t *testing.T, pool *pgxpool.Pool, itemID string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE workflow_work_items SET visible_at = $2 WHERE work_item_id = $1`,
		itemID, time.Unix(0, 0).UTC()); err != nil {
		t.Fatalf("force visible %q: %v", itemID, err)
	}
}

func seedAndClaim(
	t *testing.T, ctx context.Context, st *claimstore.Store, runID, itemID, claimID string,
) workflowv1.ClaimedWorkItem {
	t.Helper()
	if _, err := st.Enqueue(ctx, []workflowv1.WorkItem{seedItem(runID, itemID, false)}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return claimOne(t, ctx, st, claimID, "owner-1", time.Minute).Grant
}

// claimAttempt reclaims an already-seeded pending item for its next epoch.
func claimAttempt(
	t *testing.T, ctx context.Context, st *claimstore.Store, pool *pgxpool.Pool, itemID, claimID string,
) workflowv1.ClaimedWorkItem {
	t.Helper()
	forceVisible(t, pool, itemID)
	return claimOne(t, ctx, st, claimID, "owner-1", time.Minute).Grant
}

func failRetryableMutation(grant workflowv1.ClaimedWorkItem, observed time.Time) workflowv1.ClaimMutation {
	m := mutationFor(grant, time.Minute)
	m.ObservedAt = observed
	return m
}

func strVal(t *testing.T, p *string) string {
	t.Helper()
	if p == nil {
		t.Fatal("expected a non-NULL text column, got NULL")
	}
	return *p
}

// TestFailRetryableBlankTelemetryStampsFallbacks requires blank and
// space-only caller telemetry to stamp the bounded fallbacks on both the
// claim row and the work item's last_failure columns, never NULL.
func TestFailRetryableBlankTelemetryStampsFallbacks(t *testing.T) {
	for _, blank := range []string{"", "   "} {
		st, ctx := openFreshStore(t)
		pool := openTestPool(t)
		runID := seedRun(t, ctx, st)
		grant := seedAndClaim(t, ctx, st, runID, "blank-1", "blank-claim")
		m := failRetryableMutation(grant, time.Now().UTC())
		m.FailureClass = blank
		m.FailureMessage = blank
		if err := st.FailRetryable(ctx, m); err != nil {
			t.Fatalf("fail retryable (blank=%q): %v", blank, err)
		}
		claim := readClaimRow(t, pool, "blank-claim")
		if claim.status != "failed_retryable" {
			t.Fatalf("blank=%q claim status = %q, want failed_retryable", blank, claim.status)
		}
		if got := strVal(t, claim.failureClass); got != "retryable" {
			t.Fatalf("blank=%q claim failure_class = %q, want retryable", blank, got)
		}
		if got := strVal(t, claim.failureMessage); got != "retryable claim failure recorded without caller telemetry" {
			t.Fatalf("blank=%q claim failure_message = %q, want the fallback message", blank, got)
		}
		item := readItemRow(t, pool, "blank-1")
		if item.status != "pending" {
			t.Fatalf("blank=%q item status = %q, want pending", blank, item.status)
		}
		if got := strVal(t, item.lastFailureClass); got != "retryable" {
			t.Fatalf("blank=%q item last_failure_class = %q, want retryable", blank, got)
		}
		if got := strVal(t, item.lastFailureMessage); got != "retryable claim failure recorded without caller telemetry" {
			t.Fatalf("blank=%q item last_failure_message = %q, want the fallback message", blank, got)
		}
	}
}

// TestFailRetryablePreservesCallerTelemetry requires non-empty caller
// telemetry to round-trip (space-trimmed by BTRIM only), with operation
// and status code preserved.
func TestFailRetryablePreservesCallerTelemetry(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, "tele-1", "tele-claim")
	m := failRetryableMutation(grant, time.Now().UTC())
	m.FailureClass = "  provider_error  "
	m.FailureMessage = "  \tboom happened\t  "
	m.FailureOperation = "collect_failure"
	m.FailureStatusCode = 503
	if err := st.FailRetryable(ctx, m); err != nil {
		t.Fatalf("fail retryable: %v", err)
	}
	claim := readClaimRow(t, pool, "tele-claim")
	if got := strVal(t, claim.failureClass); got != "provider_error" {
		t.Fatalf("claim failure_class = %q, want BTRIM-trimmed provider_error", got)
	}
	if got := strVal(t, claim.failureMessage); got != "\tboom happened\t" {
		t.Fatalf("claim failure_message = %q, want BTRIM (space-only) trimmed value", got)
	}
	if got := strVal(t, claim.failureOperation); got != "collect_failure" {
		t.Fatalf("claim failure_operation = %q, want collect_failure", got)
	}
	if claim.failureStatusCode == nil || *claim.failureStatusCode != 503 {
		t.Fatalf("claim failure_status_code = %v, want 503", claim.failureStatusCode)
	}
	item := readItemRow(t, pool, "tele-1")
	if got := strVal(t, item.lastFailureClass); got != "provider_error" {
		t.Fatalf("item last_failure_class = %q, want provider_error", got)
	}
	if got := strVal(t, item.lastFailureMessage); got != "\tboom happened\t" {
		t.Fatalf("item last_failure_message = %q, want BTRIM (space-only) trimmed value", got)
	}
	if got := strVal(t, item.lastFailureOp); got != "collect_failure" {
		t.Fatalf("item last_failure_operation = %q, want collect_failure", got)
	}
	if item.lastFailureCode == nil || *item.lastFailureCode != 503 {
		t.Fatalf("item last_failure_status_code = %v, want 503", item.lastFailureCode)
	}
	if item.lastFailureTerminal == nil || *item.lastFailureTerminal {
		t.Fatalf("item last_failure_terminal = %v, want false", item.lastFailureTerminal)
	}
}

// TestFailRetryableBackoffFloor requires a zero, stale, or equal VisibleAt
// to take the exponential floor (1s * 2^(attempt-1)) while a strictly
// future VisibleAt is honored unchanged, including sub-second horizons.
func TestFailRetryableBackoffFloor(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	runID := seedRun(t, ctx, st)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)

	grant := seedAndClaim(t, ctx, st, runID, "floor-1", "floor-claim-1")
	// Attempts 1..9 alternate zero / stale / equal VisibleAt; every leg
	// must land exactly on ObservedAt + floor.
	for attempt := 1; attempt <= 9; attempt++ {
		observed := base.Add(time.Duration(attempt) * time.Minute)
		m := failRetryableMutation(grant, observed)
		m.FailureClass = "provider_error"
		m.FailureMessage = "boom"
		switch attempt % 3 {
		case 1:
			m.VisibleAt = time.Time{}
		case 2:
			m.VisibleAt = observed.Add(-time.Hour)
		default:
			m.VisibleAt = observed
		}
		if err := st.FailRetryable(ctx, m); err != nil {
			t.Fatalf("attempt %d fail retryable: %v", attempt, err)
		}
		item := readItemRow(t, pool, "floor-1")
		wantSecs := int64(1) << (attempt - 1)
		want := observed.Add(time.Duration(wantSecs) * time.Second)
		if item.visibleAt == nil || !item.visibleAt.Equal(want) {
			t.Fatalf("attempt %d visible_at = %v, want %v (floor %ds)", attempt, item.visibleAt, want, wantSecs)
		}
		if item.status != "pending" {
			t.Fatalf("attempt %d item status = %q, want pending", attempt, item.status)
		}
		if attempt < 9 {
			grant = claimAttempt(t, ctx, st, pool, "floor-1", fmt.Sprintf("floor-claim-%d", attempt+1))
		}
	}

	// Strictly future VisibleAt, sub-second and far-future, honored as-is.
	// A fresh store keeps the still-pending floor-1 from being reclaimed
	// in place of the future-case items.
	st, ctx = openFreshStore(t)
	pool = openTestPool(t)
	runID = seedRun(t, ctx, st)
	for i, delta := range []time.Duration{500 * time.Millisecond, 2 * time.Hour} {
		itemID := "floor-future"
		claimID := "floor-future-claim"
		if i > 0 {
			g := claimAttempt(t, ctx, st, pool, itemID, fmt.Sprintf("%s-%d", claimID, i+1))
			grant = g
		} else {
			grant = seedAndClaim(t, ctx, st, runID, itemID, claimID)
		}
		observed := base.Add(30 * time.Minute)
		m := failRetryableMutation(grant, observed)
		m.VisibleAt = observed.Add(delta)
		if err := st.FailRetryable(ctx, m); err != nil {
			t.Fatalf("future case %d fail retryable: %v", i, err)
		}
		item := readItemRow(t, pool, itemID)
		if item.visibleAt == nil || !item.visibleAt.Equal(observed.Add(delta)) {
			t.Fatalf("future case %d visible_at = %v, want %v unchanged", i, item.visibleAt, observed.Add(delta))
		}
	}
}

// TestFailRetryableBackoffCap proves the 1h ceiling under an inflated
// budget: attempt 12 floors at 2048s, attempt 13 is capped at 3600s.
func TestFailRetryableBackoffCap(t *testing.T) {
	st, ctx := openFreshStore(t)
	if err := st.Configure(claimstore.Config{ClaimMaxAttempts: 20}); err != nil {
		t.Fatalf("configure: %v", err)
	}
	pool := openTestPool(t)
	runID := seedRun(t, ctx, st)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	grant := seedAndClaim(t, ctx, st, runID, "cap-1", "cap-claim-1")
	for attempt := 1; attempt <= 13; attempt++ {
		observed := base.Add(time.Duration(attempt) * time.Minute)
		m := failRetryableMutation(grant, observed)
		if err := st.FailRetryable(ctx, m); err != nil {
			t.Fatalf("attempt %d fail retryable: %v", attempt, err)
		}
		item := readItemRow(t, pool, "cap-1")
		if item.status != "pending" {
			t.Fatalf("attempt %d item status = %q, want pending (budget 20)", attempt, item.status)
		}
		switch attempt {
		case 12:
			want := observed.Add(2048 * time.Second)
			if item.visibleAt == nil || !item.visibleAt.Equal(want) {
				t.Fatalf("attempt 12 visible_at = %v, want %v (2048s floor)", item.visibleAt, want)
			}
		case 13:
			want := observed.Add(3600 * time.Second)
			if item.visibleAt == nil || !item.visibleAt.Equal(want) {
				t.Fatalf("attempt 13 visible_at = %v, want %v (1h cap)", item.visibleAt, want)
			}
		}
		if attempt < 13 {
			grant = claimAttempt(t, ctx, st, pool, "cap-1", fmt.Sprintf("cap-claim-%d", attempt+1))
		}
	}
}
