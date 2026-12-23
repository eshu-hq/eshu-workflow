// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"fmt"
	"testing"

	"github.com/eshu-hq/eshu-workflow/store"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// TestReapCustomBudgetBoundary requires ExpiredLeaseMaxRequeues=2 to
// requeue an expired attempt 1 and dead-letter an expired attempt 2,
// with an inflated ClaimMaxAttempts proving the reap knob alone
// decides.
func TestReapCustomBudgetBoundary(t *testing.T) {
	st, ctx := openFreshStore(t)
	if err := st.Configure(claimstore.Config{ExpiredLeaseMaxRequeues: 2, ClaimMaxAttempts: 20}); err != nil {
		t.Fatalf("configure: %v", err)
	}
	pool := openTestPool(t)

	grant := reapCycleToAttempt(t, ctx, st, pool, "reap-custom-1", 2)
	reaped, _ := reapOne(t, ctx, st, grant, 0)
	if reaped.Status != workflowv1.ClaimStatusFailedTerminal {
		t.Fatalf("attempt 2 reaped status = %q, want failed_terminal (budget 2)", reaped.Status)
	}
	claim := readClaimRow(t, pool, "reap-custom-1-claim-2")
	if claim.status != "failed_terminal" {
		t.Fatalf("attempt 2 claim status = %q, want failed_terminal", claim.status)
	}
	if got := strVal(t, claim.failureClass); got != "expired_lease_budget_exhausted" {
		t.Fatalf("attempt 2 claim failure_class = %q, want expired_lease_budget_exhausted", got)
	}
	wantMsg := "expired lease requeues exhausted budget 2: attempt 2 without a returned failure"
	if got := strVal(t, claim.failureMessage); got != wantMsg {
		t.Fatalf("attempt 2 claim failure_message = %q, want %q", got, wantMsg)
	}
	item := readItemRow(t, pool, "reap-custom-1")
	if item.status != "failed_terminal" {
		t.Fatalf("attempt 2 item status = %q, want failed_terminal (budget 2)", item.status)
	}
	if got := strVal(t, item.lastFailureMessage); got != wantMsg {
		t.Fatalf("attempt 2 item last_failure_message = %q, want %q", got, wantMsg)
	}
	if item.currentFencingToken != grant.Claim.FencingToken {
		t.Fatalf("attempt 2 fencing token = %d, want preserved %d", item.currentFencingToken, grant.Claim.FencingToken)
	}
}

// TestReapNonPositiveBudgetDefaults requires Configure to accept
// non-positive ExpiredLeaseMaxRequeues without error and fall back
// to 10, independent of a small ClaimMaxAttempts. Attempts are
// driven by reap requeues throughout, so the retryable budget
// cannot mask the reap budget under test.
func TestReapNonPositiveBudgetDefaults(t *testing.T) {
	for _, n := range []int{0, -5} {
		t.Run(fmt.Sprintf("ExpiredLeaseMaxRequeues=%d", n), func(t *testing.T) {
			st, ctx := openFreshStore(t)
			if err := st.Configure(claimstore.Config{ExpiredLeaseMaxRequeues: n, ClaimMaxAttempts: 3}); err != nil {
				t.Fatalf("configure ExpiredLeaseMaxRequeues=%d must not error: %v", n, err)
			}
			pool := openTestPool(t)
			itemID := fmt.Sprintf("reap-default-%d", -n)

			grant9 := reapCycleToAttempt(t, ctx, st, pool, itemID, 9)
			reaped9, _ := reapOne(t, ctx, st, grant9, 0)
			if reaped9.Status != workflowv1.ClaimStatusExpired {
				t.Fatalf("ExpiredLeaseMaxRequeues=%d attempt 9 reaped = %q, want expired (default 10)", n, reaped9.Status)
			}
			grant10 := claimAttempt(t, ctx, st, pool, itemID, itemID+"-claim-10")
			reaped10, _ := reapOne(t, ctx, st, grant10, 0)
			if reaped10.Status != workflowv1.ClaimStatusFailedTerminal {
				t.Fatalf("ExpiredLeaseMaxRequeues=%d attempt 10 reaped = %q, want failed_terminal (default 10)", n, reaped10.Status)
			}
		})
	}
}
