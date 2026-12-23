// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/eshu-hq/eshu-workflow/store"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// TestStaleMutationsAfterReapDeadLetterFence requires every fenced
// mutation from a holder whose expired epoch the reaper dead-lettered
// to come back stale_fence: none of them may read as applied.
func TestStaleMutationsAfterReapDeadLetterFence(t *testing.T) {
	st, ctx := openFreshStore(t)
	pool := openTestPool(t)
	grant := reapCycleToAttempt(t, ctx, st, pool, "stale-reap-1", 10)
	stale := mutationFor(grant, time.Minute)
	stale.FailureClass = "provider_error"
	stale.FailureMessage = "late failure from a dead holder"

	reaped, _ := reapOne(t, ctx, st, grant, 0)
	if reaped.Status != workflowv1.ClaimStatusFailedTerminal {
		t.Fatalf("reaped status = %q, want failed_terminal before stale calls", reaped.Status)
	}
	if item := readItemRow(t, pool, "stale-reap-1"); item.status != "failed_terminal" {
		t.Fatalf("item status = %q, want failed_terminal before stale calls", item.status)
	}

	calls := []struct {
		name string
		call func(context.Context, *claimstore.Store, workflowv1.ClaimMutation) error
	}{
		{"Heartbeat", func(ctx context.Context, s *claimstore.Store, m workflowv1.ClaimMutation) error {
			return s.Heartbeat(ctx, m)
		}},
		{"Complete", func(ctx context.Context, s *claimstore.Store, m workflowv1.ClaimMutation) error {
			return s.Complete(ctx, m)
		}},
		{"Release", func(ctx context.Context, s *claimstore.Store, m workflowv1.ClaimMutation) error {
			return s.Release(ctx, m)
		}},
		{"FailRetryable", func(ctx context.Context, s *claimstore.Store, m workflowv1.ClaimMutation) error {
			return s.FailRetryable(ctx, m)
		}},
		{"FailTerminal", func(ctx context.Context, s *claimstore.Store, m workflowv1.ClaimMutation) error {
			return s.FailTerminal(ctx, m)
		}},
	}
	for _, tc := range calls {
		if err := tc.call(ctx, st, stale); !isCode(err, workflowv1.CodeStaleFence) {
			t.Fatalf("stale %s after reap dead-letter error = %v, want stale_fence", tc.name, err)
		}
	}
}

// TestFailTerminalReplayAcknowledgesCallerTerminal requires a
// caller-driven FailTerminal to keep acknowledging its own replay
// with a blank (NULL) or ordinary failure class.
func TestFailTerminalReplayAcknowledgesCallerTerminal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		class string
	}{
		{"blank", ""},
		{"normal", "provider_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, ctx := openFreshStore(t)
			runID := seedRun(t, ctx, st)
			grant := seedAndClaim(t, ctx, st, runID, "term-replay-"+tc.name, "term-replay-claim-"+tc.name)
			m := mutationFor(grant, time.Minute)
			m.FailureClass = tc.class
			m.FailureMessage = "caller said terminal"
			m.FailureTerminal = true
			if err := st.FailTerminal(ctx, m); err != nil {
				t.Fatalf("fail terminal: %v", err)
			}
			if err := st.FailTerminal(ctx, m); err != nil {
				t.Fatalf("fail terminal replay with class %q must acknowledge, got: %v", tc.class, err)
			}
		})
	}
}

// TestFailTerminalReplayOfReapBudgetClassFences pins the accepted
// fail-closed collision: a caller-driven FailTerminal that itself
// used the reaper's exhausted-budget class gets stale_fence on
// replay, so a reap-dead-lettered epoch can never be acknowledged
// as a caller failure. The item is terminal either way.
func TestFailTerminalReplayOfReapBudgetClassFences(t *testing.T) {
	st, ctx := openFreshStore(t)
	runID := seedRun(t, ctx, st)
	grant := seedAndClaim(t, ctx, st, runID, "term-collision-1", "term-collision-claim")
	m := mutationFor(grant, time.Minute)
	m.FailureClass = "expired_lease_budget_exhausted"
	m.FailureMessage = "caller borrowed the reaper class"
	m.FailureTerminal = true
	if err := st.FailTerminal(ctx, m); err != nil {
		t.Fatalf("fail terminal: %v", err)
	}
	if err := st.FailTerminal(ctx, m); !isCode(err, workflowv1.CodeStaleFence) {
		t.Fatalf("fail terminal replay of the reap budget class error = %v, want stale_fence (pinned collision)", err)
	}
}
