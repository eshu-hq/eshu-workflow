// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/eshu-hq/eshu-workflow/store"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// driveAttempts claims the item and fails it retryable max times,
// returning the final attempt's mutation. Claims after the first reclaim
// the requeued item by forcing visibility.
func driveAttempts(
	t *testing.T, st *claimstore.Store, pool *pgxpool.Pool, itemID string, max int,
	mutate func(attempt int, m *workflowv1.ClaimMutation),
) workflowv1.ClaimMutation {
	t.Helper()
	ctx := t.Context()
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, itemID, itemID+"-claim-1")
	var last workflowv1.ClaimMutation
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	for attempt := 1; attempt <= max; attempt++ {
		m := failRetryableMutation(grant, base.Add(time.Duration(attempt)*time.Minute))
		if mutate != nil {
			mutate(attempt, &m)
		}
		if err := st.FailRetryable(ctx, m); err != nil {
			t.Fatalf("attempt %d fail retryable: %v", attempt, err)
		}
		last = m
		if attempt < max {
			grant = claimAttempt(t, ctx, st, pool, itemID, fmt.Sprintf("%s-claim-%d", itemID, attempt+1))
		}
	}
	return last
}

// TestFailRetryableDeadLettersAtDefaultBudget requires attempts 1-9 to
// requeue and attempt 10 to dead-letter both rows atomically, preserving
// visible_at and never reclaiming. This store never calls Configure, so
// it also proves Open()-only stores default the budget to 10.
func TestFailRetryableDeadLettersAtDefaultBudget(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)

	// Attempts 1-9 requeue.
	driveAttempts(t, st, pool, "budget-1", 9, func(_ int, m *workflowv1.ClaimMutation) {
		m.FailureClass = "provider_error"
		m.FailureMessage = "boom"
	})
	item := readItemRow(t, pool, "budget-1")
	if item.status != "pending" || item.attemptCount != 9 {
		t.Fatalf("after 9 attempts item = status %q attempts %d, want pending/9", item.status, item.attemptCount)
	}
	if got := strVal(t, readClaimRow(t, pool, "budget-1-claim-9").failureClass); got != "provider_error" {
		t.Fatalf("attempt 9 claim failure_class = %q, want provider_error", got)
	}
	if readClaimRow(t, pool, "budget-1-claim-9").status != "failed_retryable" {
		t.Fatalf("attempt 9 claim status = %q, want failed_retryable", readClaimRow(t, pool, "budget-1-claim-9").status)
	}

	// Attempt 10 dead-letters. Caller telemetry is blank, so the
	// generated exhaustion message must land on both rows.
	grant := claimAttempt(t, ctx, st, pool, "budget-1", "budget-1-claim-10")
	before := readItemRow(t, pool, "budget-1")
	m := failRetryableMutation(grant, time.Now().UTC().Add(-30*time.Minute).Truncate(time.Millisecond))
	if err := st.FailRetryable(ctx, m); err != nil {
		t.Fatalf("attempt 10 fail retryable: %v", err)
	}
	claim := readClaimRow(t, pool, "budget-1-claim-10")
	if claim.status != "failed_terminal" {
		t.Fatalf("attempt 10 claim status = %q, want failed_terminal", claim.status)
	}
	if got := strVal(t, claim.failureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("attempt 10 claim failure_class = %q, want attempt_budget_exhausted", got)
	}
	wantMsg := "retryable claim failures exhausted retry budget 10 at attempt 10"
	if got := strVal(t, claim.failureMessage); got != wantMsg {
		t.Fatalf("attempt 10 claim failure_message = %q, want %q", got, wantMsg)
	}
	if claim.failureTerminal == nil || !*claim.failureTerminal {
		t.Fatalf("attempt 10 claim failure_terminal = %v, want true", claim.failureTerminal)
	}
	item = readItemRow(t, pool, "budget-1")
	if item.status != "failed_terminal" {
		t.Fatalf("attempt 10 item status = %q, want failed_terminal", item.status)
	}
	if got := strVal(t, item.lastFailureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("attempt 10 item last_failure_class = %q, want attempt_budget_exhausted", got)
	}
	if got := strVal(t, item.lastFailureMessage); got != wantMsg {
		t.Fatalf("attempt 10 item last_failure_message = %q, want %q", got, wantMsg)
	}
	if item.lastFailureTerminal == nil || !*item.lastFailureTerminal {
		t.Fatalf("attempt 10 item last_failure_terminal = %v, want true", item.lastFailureTerminal)
	}
	if before.visibleAt == nil || item.visibleAt == nil || !item.visibleAt.Equal(*before.visibleAt) {
		t.Fatalf("attempt 10 visible_at = %v, want preserved %v", item.visibleAt, before.visibleAt)
	}
	if item.currentFencingToken != grant.Claim.FencingToken {
		t.Fatalf("attempt 10 fencing token = %d, want preserved %d (replay gate)", item.currentFencingToken, grant.Claim.FencingToken)
	}

	// Never reclaimable: a fresh claim attempt issues nothing.
	resp, err := st.ClaimNext(ctx, workflowv1.ClaimSelector{
		CollectorKind: "jira", CollectorInstanceID: "jira-primary", OwnerID: "owner-2", ClaimID: "budget-1-claim-11",
	}, time.Now().UTC(), time.Minute)
	if err != nil {
		t.Fatalf("reclaim after dead-letter: %v", err)
	}
	if resp.Issued {
		t.Fatalf("dead-lettered item was reclaimed: %+v", resp.Grant)
	}

	// A caller message on the dead-letter leg is preserved (BTRIM), and
	// the class is still the budget class. Fresh item, budget 10 again.
	driveAttempts(t, st, pool, "budget-2", 10, func(attempt int, m *workflowv1.ClaimMutation) {
		if attempt == 10 {
			m.FailureClass = "provider_error"
			m.FailureMessage = "  still broken  "
			m.FailureOperation = "collect_failure"
			m.FailureStatusCode = 429
		}
	})
	claim = readClaimRow(t, pool, "budget-2-claim-10")
	if got := strVal(t, claim.failureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("budget-2 attempt 10 failure_class = %q, want attempt_budget_exhausted", got)
	}
	if got := strVal(t, claim.failureMessage); got != "still broken" {
		t.Fatalf("budget-2 attempt 10 failure_message = %q, want caller message preserved", got)
	}
	if got := strVal(t, claim.failureOperation); got != "collect_failure" {
		t.Fatalf("budget-2 attempt 10 failure_operation = %q, want collect_failure", got)
	}
	if claim.failureStatusCode == nil || *claim.failureStatusCode != 429 {
		t.Fatalf("budget-2 attempt 10 failure_status_code = %v, want 429", claim.failureStatusCode)
	}
	item = readItemRow(t, pool, "budget-2")
	if got := strVal(t, item.lastFailureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("budget-2 item last_failure_class = %q, want attempt_budget_exhausted", got)
	}
	if got := strVal(t, item.lastFailureMessage); got != "still broken" {
		t.Fatalf("budget-2 item last_failure_message = %q, want still broken", got)
	}
	if got := strVal(t, item.lastFailureOp); got != "collect_failure" {
		t.Fatalf("budget-2 item last_failure_operation = %q, want collect_failure", got)
	}
	if item.lastFailureCode == nil || *item.lastFailureCode != 429 {
		t.Fatalf("budget-2 item last_failure_status_code = %v, want 429", item.lastFailureCode)
	}
	if item.lastFailureTerminal == nil || !*item.lastFailureTerminal {
		t.Fatalf("budget-2 item last_failure_terminal = %v, want true", item.lastFailureTerminal)
	}
}

// TestFailRetryableCustomBudgetBoundary requires ClaimMaxAttempts=3 to
// requeue attempt 2 and dead-letter attempt 3.
func TestFailRetryableCustomBudgetBoundary(t *testing.T) {
	st, _ := openFreshStore(t)
	if err := st.Configure(claimstore.Config{ClaimMaxAttempts: 3}); err != nil {
		t.Fatalf("configure: %v", err)
	}
	pool := openTestPool(t)
	driveAttempts(t, st, pool, "custom-1", 2, nil)
	item := readItemRow(t, pool, "custom-1")
	if item.status != "pending" {
		t.Fatalf("attempt 2 item status = %q, want pending (budget 3)", item.status)
	}
	if got := readClaimRow(t, pool, "custom-1-claim-2").status; got != "failed_retryable" {
		t.Fatalf("attempt 2 claim status = %q, want failed_retryable", got)
	}
	// Continue the same item to attempt 3 (a second pending item would
	// race the fair-claim head selection).
	grant := claimAttempt(t, t.Context(), st, pool, "custom-1", "custom-1-claim-3")
	m := failRetryableMutation(grant, time.Now().UTC())
	if err := st.FailRetryable(t.Context(), m); err != nil {
		t.Fatalf("attempt 3 fail retryable: %v", err)
	}
	item = readItemRow(t, pool, "custom-1")
	if item.status != "failed_terminal" {
		t.Fatalf("attempt 3 item status = %q, want failed_terminal (budget 3)", item.status)
	}
	if got := strVal(t, item.lastFailureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("attempt 3 last_failure_class = %q, want attempt_budget_exhausted", got)
	}
	if got := strVal(t, item.lastFailureMessage); !strings.Contains(got, "retry budget 3 at attempt 3") {
		t.Fatalf("attempt 3 last_failure_message = %q, want the budget-3 exhaustion message", got)
	}
}

// TestFailRetryableNonPositiveBudgetDefaults requires Configure to accept
// non-positive ClaimMaxAttempts without error and fall back to 10.
func TestFailRetryableNonPositiveBudgetDefaults(t *testing.T) {
	for _, n := range []int{0, -5} {
		st, _ := openFreshStore(t)
		if err := st.Configure(claimstore.Config{ClaimMaxAttempts: n}); err != nil {
			t.Fatalf("configure ClaimMaxAttempts=%d must not error: %v", n, err)
		}
		pool := openTestPool(t)
		itemID := fmt.Sprintf("default-%d", -n)
		driveAttempts(t, st, pool, itemID, 9, nil)
		if item := readItemRow(t, pool, itemID); item.status != "pending" {
			t.Fatalf("ClaimMaxAttempts=%d attempt 9 status = %q, want pending (default 10)", n, item.status)
		}
		grant := claimAttempt(t, t.Context(), st, pool, itemID, itemID+"-claim-10")
		m := failRetryableMutation(grant, time.Now().UTC())
		if err := st.FailRetryable(t.Context(), m); err != nil {
			t.Fatalf("ClaimMaxAttempts=%d attempt 10 fail retryable: %v", n, err)
		}
		if item := readItemRow(t, pool, itemID); item.status != "failed_terminal" {
			t.Fatalf("ClaimMaxAttempts=%d attempt 10 status = %q, want failed_terminal (default 10)", n, item.status)
		}
	}
}

// TestFailRetryableReplayAfterEscalationAcknowledges requires an identical
// FailRetryable replay after store escalation at the budget to return nil.
func TestFailRetryableReplayAfterEscalationAcknowledges(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	last := driveAttempts(t, st, pool, "replay-esc-1", 10, nil)
	if item := readItemRow(t, pool, "replay-esc-1"); item.status != "failed_terminal" {
		t.Fatalf("item status = %q, want failed_terminal before replay", item.status)
	}
	if err := st.FailRetryable(ctx, last); err != nil {
		t.Fatalf("replay after escalation must acknowledge, got: %v", err)
	}
}

// TestFailRetryableAfterTerminalBudgetClassAcknowledges pins the accepted
// fail-closed collision: FailTerminal with class attempt_budget_exhausted
// followed by FailRetryable on the same epoch acknowledges.
func TestFailRetryableAfterTerminalBudgetClassAcknowledges(t *testing.T) {
	st, ctx := openFreshStore(t)
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, "collision-1", "collision-claim")
	m := failRetryableMutation(grant, time.Now().UTC())
	m.FailureClass = "attempt_budget_exhausted"
	m.FailureMessage = "caller said so"
	m.FailureTerminal = true
	if err := st.FailTerminal(ctx, m); err != nil {
		t.Fatalf("fail terminal: %v", err)
	}
	if err := st.FailRetryable(ctx, m); err != nil {
		t.Fatalf("fail retryable after terminal budget class must acknowledge (pinned collision), got: %v", err)
	}
}

// TestFailRetryableReplayAfterReclaimIsStale requires a replayed
// FailRetryable whose item moved to a newer epoch to be fenced.
func TestFailRetryableReplayAfterReclaimIsStale(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, "reclaim-replay-1", "rr-claim-1")
	m := failRetryableMutation(grant, time.Now().UTC())
	if err := st.FailRetryable(ctx, m); err != nil {
		t.Fatalf("first fail retryable: %v", err)
	}
	claimAttempt(t, ctx, st, pool, "reclaim-replay-1", "rr-claim-2")
	if err := st.FailRetryable(ctx, m); !isCode(err, workflowv1.CodeStaleFence) {
		t.Fatalf("replay after reclaim error = %v, want stale_fence", err)
	}
}

// TestFailRetryableAfterBlankTerminalIsStale pins NULL failure_class
// scanning in readEpoch: FailTerminal with a blank (NULL) failure_class
// followed by FailRetryable on the same epoch must still return stale_fence.
func TestFailRetryableAfterBlankTerminalIsStale(t *testing.T) {
	st, ctx := openFreshStore(t)
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, "blank-term-1", "blank-term-claim")
	m := failRetryableMutation(grant, time.Now().UTC())
	m.FailureTerminal = true
	if err := st.FailTerminal(ctx, m); err != nil {
		t.Fatalf("fail terminal: %v", err)
	}
	if err := st.FailRetryable(ctx, m); !isCode(err, workflowv1.CodeStaleFence) {
		t.Fatalf("fail retryable after blank-class terminal error = %v, want stale_fence", err)
	}
}

// TestFailRetryableConcurrentBoundaryConverges fires identical
// FailRetryable calls concurrently on the boundary attempt: every caller
// converges to nil (one win, the rest replay acknowledgements), no DB
// error escapes, and the rows land terminal.
func TestFailRetryableConcurrentBoundaryConverges(t *testing.T) {
	st, ctx := openFreshStore(t)
	if err := st.Configure(claimstore.Config{ClaimMaxAttempts: 2}); err != nil {
		t.Fatalf("configure: %v", err)
	}
	pool := openTestPool(t)
	driveAttempts(t, st, pool, "conc-1", 1, nil)
	grant := claimAttempt(t, ctx, st, pool, "conc-1", "conc-1-claim-2")
	m := failRetryableMutation(grant, time.Now().UTC())

	const callers = 8
	errs := make([]error, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = st.FailRetryable(ctx, m)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent caller %d: %v (want nil: win or replay ack)", i, err)
		}
	}
	claim := readClaimRow(t, pool, "conc-1-claim-2")
	if claim.status != "failed_terminal" {
		t.Fatalf("claim status = %q, want failed_terminal", claim.status)
	}
	if got := strVal(t, claim.failureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("claim failure_class = %q, want attempt_budget_exhausted", got)
	}
	item := readItemRow(t, pool, "conc-1")
	if item.status != "failed_terminal" {
		t.Fatalf("item status = %q, want failed_terminal", item.status)
	}
	if got := strVal(t, item.lastFailureClass); got != "attempt_budget_exhausted" {
		t.Fatalf("item last_failure_class = %q, want attempt_budget_exhausted", got)
	}
	if item.currentFencingToken != grant.Claim.FencingToken {
		t.Fatalf("item current_fencing_token = %d, want %d preserved", item.currentFencingToken, grant.Claim.FencingToken)
	}
}
