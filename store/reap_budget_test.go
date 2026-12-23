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

// reapOne expires grant's epoch by reaping just past its lease with the
// given requeue delay and returns the single reaped claim plus the
// reap clock it used.
func reapOne(
	t *testing.T, ctx context.Context, st *claimstore.Store,
	grant workflowv1.ClaimedWorkItem, delay time.Duration,
) (workflowv1.Claim, time.Time) {
	t.Helper()
	asOf := grant.Claim.LeaseExpiresAt.Add(time.Second)
	reaped, err := st.Reap(ctx, asOf, 10, delay)
	if err != nil {
		t.Fatalf("reap claim %q: %v", grant.Claim.ClaimID, err)
	}
	if len(reaped) != 1 || reaped[0].ClaimID != grant.Claim.ClaimID {
		t.Fatalf("reaped = %+v, want exactly claim %q", reaped, grant.Claim.ClaimID)
	}
	return reaped[0], asOf
}

// reapCycleToAttempt seeds itemID and returns its live grant at the
// target attempt, having reap-requeued every earlier attempt. Each
// intermediate reap must come back expired with the item pending.
func reapCycleToAttempt(
	t *testing.T, ctx context.Context, st *claimstore.Store, pool *pgxpool.Pool, itemID string, attempts int,
) workflowv1.ClaimedWorkItem {
	t.Helper()
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, itemID, itemID+"-claim-1")
	for attempt := 1; attempt < attempts; attempt++ {
		reaped, _ := reapOne(t, ctx, st, grant, 0)
		if reaped.Status != workflowv1.ClaimStatusExpired {
			t.Fatalf("attempt %d reaped status = %q, want expired (below the reap budget)", attempt, reaped.Status)
		}
		if item := readItemRow(t, pool, itemID); item.status != "pending" {
			t.Fatalf("attempt %d item status = %q, want pending after reap requeue", attempt, item.status)
		}
		grant = claimAttempt(t, ctx, st, pool, itemID, fmt.Sprintf("%s-claim-%d", itemID, attempt+1))
	}
	return grant
}

// claimToAttempt seeds itemID and returns its live grant at the target
// attempt, releasing every earlier attempt. Release consults no
// attempt budget, so this reaches attempts past any reap budget
// without touching other items' epochs.
func claimToAttempt(
	t *testing.T, ctx context.Context, st *claimstore.Store, pool *pgxpool.Pool, itemID string, attempts int,
) workflowv1.ClaimedWorkItem {
	t.Helper()
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, itemID, itemID+"-claim-1")
	for attempt := 1; attempt < attempts; attempt++ {
		if err := st.Release(ctx, mutationFor(grant, time.Minute)); err != nil {
			t.Fatalf("attempt %d release: %v", attempt, err)
		}
		grant = claimAttempt(t, ctx, st, pool, itemID, fmt.Sprintf("%s-claim-%d", itemID, attempt+1))
	}
	return grant
}

// TestReapDeadLettersAtDefaultBudget requires an expired claim at
// attempt 9 to requeue and an expired claim at attempt 10 to
// dead-letter both rows atomically, never reclaiming. This store
// never calls Configure, so it also proves Open()-only stores
// default the reap budget to 10.
func TestReapDeadLettersAtDefaultBudget(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)

	// Attempt 9 requeues: the returned claim is expired, the item is
	// pending behind the requeue delay, and the work is reclaimable.
	grant9 := reapCycleToAttempt(t, ctx, st, pool, "reap-budget-1", 9)
	reaped9, asOf9 := reapOne(t, ctx, st, grant9, 5*time.Second)
	if reaped9.Status != workflowv1.ClaimStatusExpired {
		t.Fatalf("attempt 9 reaped status = %q, want expired", reaped9.Status)
	}
	claim9 := readClaimRow(t, pool, "reap-budget-1-claim-9")
	if claim9.status != "expired" {
		t.Fatalf("attempt 9 claim status = %q, want expired", claim9.status)
	}
	if claim9.failureClass != nil || claim9.failureMessage != nil || claim9.failureTerminal != nil {
		t.Fatalf("attempt 9 claim carries failure telemetry %+v, want none on a reap requeue", claim9)
	}
	item9 := readItemRow(t, pool, "reap-budget-1")
	if item9.status != "pending" || item9.attemptCount != 9 {
		t.Fatalf("attempt 9 item = status %q attempts %d, want pending/9", item9.status, item9.attemptCount)
	}
	if want := asOf9.Add(5 * time.Second); item9.visibleAt == nil || !item9.visibleAt.Equal(want) {
		t.Fatalf("attempt 9 visible_at = %v, want %v (reap clock plus delay)", item9.visibleAt, want)
	}
	if item9.currentClaimID != nil {
		t.Fatalf("attempt 9 current_claim_id = %q, want NULL after reap", *item9.currentClaimID)
	}

	// Attempt 10 dead-letters: both rows go terminal atomically with
	// the exhausted-budget telemetry mirrored, and the fencing token
	// stays for the fence gate.
	grant10 := claimAttempt(t, ctx, st, pool, "reap-budget-1", "reap-budget-1-claim-10")
	if grant10.WorkItem.AttemptCount != 10 {
		t.Fatalf("reclaimed attempt count = %d, want 10", grant10.WorkItem.AttemptCount)
	}
	reaped10, _ := reapOne(t, ctx, st, grant10, 5*time.Second)
	if reaped10.Status != workflowv1.ClaimStatusFailedTerminal {
		t.Fatalf("attempt 10 reaped status = %q, want failed_terminal", reaped10.Status)
	}
	claim10 := readClaimRow(t, pool, "reap-budget-1-claim-10")
	if claim10.status != "failed_terminal" {
		t.Fatalf("attempt 10 claim status = %q, want failed_terminal", claim10.status)
	}
	if got := strVal(t, claim10.failureClass); got != "expired_lease_budget_exhausted" {
		t.Fatalf("attempt 10 claim failure_class = %q, want expired_lease_budget_exhausted", got)
	}
	wantMsg := "expired lease requeues exhausted budget 10: attempt 10 without a returned failure"
	if got := strVal(t, claim10.failureMessage); got != wantMsg {
		t.Fatalf("attempt 10 claim failure_message = %q, want %q", got, wantMsg)
	}
	if got := strVal(t, claim10.failureOperation); got != "lease_expired" {
		t.Fatalf("attempt 10 claim failure_operation = %q, want lease_expired", got)
	}
	if claim10.failureTerminal == nil || !*claim10.failureTerminal {
		t.Fatalf("attempt 10 claim failure_terminal = %v, want true", claim10.failureTerminal)
	}
	item10 := readItemRow(t, pool, "reap-budget-1")
	if item10.status != "failed_terminal" {
		t.Fatalf("attempt 10 item status = %q, want failed_terminal", item10.status)
	}
	if got := strVal(t, item10.lastFailureClass); got != "expired_lease_budget_exhausted" {
		t.Fatalf("attempt 10 item last_failure_class = %q, want expired_lease_budget_exhausted", got)
	}
	if got := strVal(t, item10.lastFailureMessage); got != wantMsg {
		t.Fatalf("attempt 10 item last_failure_message = %q, want %q", got, wantMsg)
	}
	if got := strVal(t, item10.lastFailureOp); got != "lease_expired" {
		t.Fatalf("attempt 10 item last_failure_operation = %q, want lease_expired", got)
	}
	if item10.lastFailureTerminal == nil || !*item10.lastFailureTerminal {
		t.Fatalf("attempt 10 item last_failure_terminal = %v, want true", item10.lastFailureTerminal)
	}
	if item10.currentFencingToken != grant10.Claim.FencingToken {
		t.Fatalf("attempt 10 fencing token = %d, want preserved %d (fence gate)", item10.currentFencingToken, grant10.Claim.FencingToken)
	}
	if item10.currentClaimID != nil {
		t.Fatalf("attempt 10 current_claim_id = %q, want NULL after reap dead-letter", *item10.currentClaimID)
	}

	// Never reclaimable: a fresh claim attempt issues nothing.
	resp, err := st.ClaimNext(ctx, workflowv1.ClaimSelector{
		CollectorKind: "jira", CollectorInstanceID: "jira-primary", OwnerID: "owner-2", ClaimID: "reap-budget-1-claim-11",
	}, time.Now().UTC(), time.Minute)
	if err != nil {
		t.Fatalf("reclaim after reap dead-letter: %v", err)
	}
	if resp.Issued {
		t.Fatalf("reap-dead-lettered item was reclaimed: %+v", resp.Grant)
	}
}

// TestReapMixedBatchSplitsAndSkipsPinned requires one Reap call to
// requeue a below-budget expired claim, dead-letter an at-budget
// expired claim, and skip an over-budget expired claim whose commit
// pin still covers the reap clock entirely.
func TestReapMixedBatchSplitsAndSkipsPinned(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)

	low := claimToAttempt(t, ctx, st, pool, "mixed-low", 9)
	at := claimToAttempt(t, ctx, st, pool, "mixed-at", 10)
	over := claimToAttempt(t, ctx, st, pool, "mixed-over", 11)
	pinDeadline := time.Now().UTC().Add(2 * time.Hour)
	if _, err := st.PinForCommit(ctx, workflowv1.CommitPinRequest{
		ClaimID:        over.Claim.ClaimID,
		FencingToken:   over.Claim.FencingToken,
		ScopeID:        over.WorkItem.ScopeID,
		SourceRunID:    over.WorkItem.SourceRunID,
		GenerationID:   over.WorkItem.GenerationID,
		CommitDeadline: pinDeadline,
	}); err != nil {
		t.Fatalf("pin over-budget claim: %v", err)
	}

	asOf := over.Claim.LeaseExpiresAt.Add(time.Second)
	for _, g := range []workflowv1.ClaimedWorkItem{low, at} {
		if want := g.Claim.LeaseExpiresAt.Add(time.Second); want.After(asOf) {
			asOf = want
		}
	}
	if !pinDeadline.After(asOf) {
		t.Fatalf("test setup broken: pin deadline %v must cover reap clock %v", pinDeadline, asOf)
	}
	reaped, err := st.Reap(ctx, asOf, 10, time.Second)
	if err != nil {
		t.Fatalf("mixed reap: %v", err)
	}
	if len(reaped) != 2 {
		t.Fatalf("mixed reap returned %d claims, want 2 (pinned claim skipped): %+v", len(reaped), reaped)
	}
	byClaim := map[string]workflowv1.ClaimStatus{}
	for _, claim := range reaped {
		byClaim[claim.ClaimID] = claim.Status
	}
	if got := byClaim[low.Claim.ClaimID]; got != workflowv1.ClaimStatusExpired {
		t.Fatalf("below-budget reaped status = %q, want expired", got)
	}
	if got := byClaim[at.Claim.ClaimID]; got != workflowv1.ClaimStatusFailedTerminal {
		t.Fatalf("at-budget reaped status = %q, want failed_terminal", got)
	}
	if _, ok := byClaim[over.Claim.ClaimID]; ok {
		t.Fatalf("pinned over-budget claim was reaped, want it skipped entirely")
	}
	if item := readItemRow(t, pool, "mixed-low"); item.status != "pending" {
		t.Fatalf("below-budget item status = %q, want pending", item.status)
	}
	atItem := readItemRow(t, pool, "mixed-at")
	if atItem.status != "failed_terminal" {
		t.Fatalf("at-budget item status = %q, want failed_terminal", atItem.status)
	}
	if got := strVal(t, atItem.lastFailureClass); got != "expired_lease_budget_exhausted" {
		t.Fatalf("at-budget last_failure_class = %q, want expired_lease_budget_exhausted", got)
	}
	if claim := readClaimRow(t, pool, over.Claim.ClaimID); claim.status != "active" {
		t.Fatalf("pinned claim status = %q, want active (pin must block dead-letter too)", claim.status)
	}
	overItem := readItemRow(t, pool, "mixed-over")
	if overItem.status != "claimed" {
		t.Fatalf("pinned item status = %q, want claimed", overItem.status)
	}
	if overItem.currentFencingToken != over.Claim.FencingToken {
		t.Fatalf("pinned fencing token = %d, want preserved %d", overItem.currentFencingToken, over.Claim.FencingToken)
	}
}
