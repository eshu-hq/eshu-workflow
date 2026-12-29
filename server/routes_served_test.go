// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package server_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

// TestAllRoutesAreServed walks the merged route table and requires every
// operation to answer (never 404) with a well-formed body or envelope.
func TestAllRoutesAreServed(t *testing.T) {
	// The commit route is a proxy, not a store call: a canned core
	// answers {"ok":true} so the served check covers all 22 routes.
	core := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"ok":true}`))
	}))
	defer core.Close()

	st := &fakeStore{}
	srv := newTestServerWithCommitTarget(t, st, core.URL)
	defer srv.Close()

	now := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339Nano)
	bodies := map[workflowv1.Operation]string{
		workflowv1.OpClaimNext: fmt.Sprintf(
			`{"selector":{"collector_kind":"jira","collector_instance_id":"i-1","owner_id":"o-1","claim_id":"c-1"},"observed_at":%q,"lease_ttl_ns":60000000000}`,
			now),
		workflowv1.OpCheckClaimPacing: fmt.Sprintf(
			`{"collector_kind":"jira","collector_instance_id":"i-1","observed_at":%q}`, now),
		workflowv1.OpHeartbeatClaim: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000}`,
			now),
		workflowv1.OpCompleteClaim: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000}`,
			now),
		workflowv1.OpReleaseClaim: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000}`,
			now),
		workflowv1.OpFailClaimRetryable: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000}`,
			now),
		workflowv1.OpFailClaimTerminal: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000}`,
			now),
		workflowv1.OpValidateAndPinClaimForCommit: fmt.Sprintf(
			`{"claim_id":"c-1","fencing_token":1,"scope_id":"scope-1","source_run_id":"sr-1","generation_id":"gen-1","commit_deadline":%q}`,
			time.Now().UTC().Add(time.Hour).Truncate(time.Second).Format(time.RFC3339Nano)),
		workflowv1.OpCommitClaimFacts: fmt.Sprintf(
			`{"work_item_id":"item-1","claim_id":"c-1","fencing_token":1,"owner_id":"o-1","observed_at":%q,"lease_duration_ns":60000000000,`+
				`"idempotency_key":"idem-1","result_json":{"fact_rows":[]},"scope_id":"scope-1","source_run_id":"sr-1","generation_id":"gen-1"}`,
			now),
		workflowv1.OpCreateRun: fmt.Sprintf(
			`{"run":{"run_id":"run-1","trigger_kind":"schedule","status":"collection_active","created_at":%q,"updated_at":%q}}`,
			now, now),
		workflowv1.OpEnqueueWorkItems: fmt.Sprintf(
			`{"items":[{"work_item_id":"item-1","run_id":"run-1","collector_kind":"jira","collector_instance_id":"i-1","source_system":"jira","scope_id":"scope-1","acceptance_unit_id":"au-1","source_run_id":"sr-1","generation_id":"gen-1","status":"pending","created_at":%q,"updated_at":%q}]}`,
			now, now),
		workflowv1.OpReconcileCollectorInstances: fmt.Sprintf(
			`{"observed_at":%q,"instances":[{"instance_id":"i-1","collector_kind":"jira","mode":"manual"}]}`, now),
		workflowv1.OpUpsertCompletenessStates: fmt.Sprintf(
			`{"states":[{"run_id":"run-1","collector_kind":"jira","keyspace":"facts","phase_name":"publish","status":"complete","observed_at":%q,"updated_at":%q}]}`,
			now, now),
		workflowv1.OpReconcileWorkflowRuns: fmt.Sprintf(`{"observed_at":%q}`, now),
		workflowv1.OpReapExpiredClaims: fmt.Sprintf(
			`{"observed_at":%q,"limit":10,"requeue_delay_ns":60000000000}`, now),
		workflowv1.OpReportRunProgress: fmt.Sprintf(
			`{"run_id":"run-1","observed_at":%q,"progress":[{"collector_kind":"jira"}]}`, now),
		workflowv1.OpGetRunStatus:              `{"run_id":"run-1"}`,
		workflowv1.OpListRuns:                  `{}`,
		workflowv1.OpGetRunCompleteness:        `{"run_id":"run-1"}`,
		workflowv1.OpListCollectorInstances:    ``,
		workflowv1.OpQueueDepthSnapshot:        ``,
		workflowv1.OpCoordinatorStatusSnapshot: `{}`,
	}
	// routeStoreOp maps each protocol operation to the store method its
	// handler must invoke. Handler names differ from store method names
	// (HeartbeatClaim served by Heartbeat, ValidateAndPinClaimForCommit
	// by PinForCommit), so the map pins identity, not spelling.
	routeStoreOp := map[workflowv1.Operation]string{
		workflowv1.OpClaimNext:                    "ClaimNext",
		workflowv1.OpCheckClaimPacing:             "CheckPacing",
		workflowv1.OpHeartbeatClaim:               "Heartbeat",
		workflowv1.OpCompleteClaim:                "Complete",
		workflowv1.OpReleaseClaim:                 "Release",
		workflowv1.OpFailClaimRetryable:           "FailRetryable",
		workflowv1.OpFailClaimTerminal:            "FailTerminal",
		workflowv1.OpValidateAndPinClaimForCommit: "PinForCommit",
		workflowv1.OpCreateRun:                    "CreateRun",
		workflowv1.OpEnqueueWorkItems:             "Enqueue",
		workflowv1.OpReconcileCollectorInstances:  "ReconcileInstances",
		workflowv1.OpUpsertCompletenessStates:     "UpsertCompleteness",
		workflowv1.OpReconcileWorkflowRuns:        "ReconcileRuns",
		workflowv1.OpReapExpiredClaims:            "Reap",
		workflowv1.OpReportRunProgress:            "ReportProgress",
		// OpCommitClaimFacts has no store entry on purpose: the proxy
		// forwards to core and must never call the ClaimStore, so it
		// contributes a served 200 with zero recorded store calls.
		workflowv1.OpGetRunStatus:              "GetRunStatus",
		workflowv1.OpListRuns:                  "ListRuns",
		workflowv1.OpGetRunCompleteness:        "GetCompleteness",
		workflowv1.OpListCollectorInstances:    "ListInstances",
		workflowv1.OpQueueDepthSnapshot:        "QueueDepth",
		workflowv1.OpCoordinatorStatusSnapshot: "CoordinatorStatusSnapshot",
	}
	for _, route := range workflowv1.RouteTable {
		body, ok := bodies[route.Operation]
		if !ok {
			t.Fatalf("no test body for %s", route.Operation)
		}
		resp := post(t, srv, route.Path, body)
		closeBody(t, resp)
		// Every valid body here must answer exactly 200: idle and paced
		// shapes have their own tests, so no other status is valid on
		// this path.
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: status %d, want 200", route.Method, route.Path, resp.StatusCode)
		}
	}
	wantOps := make([]string, 0, len(workflowv1.RouteTable))
	for _, route := range workflowv1.RouteTable {
		if route.Operation == workflowv1.OpCommitClaimFacts {
			continue
		}
		op, ok := routeStoreOp[route.Operation]
		if !ok {
			t.Fatalf("no expected store op for %s", route.Operation)
		}
		wantOps = append(wantOps, op)
	}
	// Requests post in RouteTable order against a synchronous fake, so
	// the recorded calls must match positionally: a Heartbeat<->Complete
	// handler swap keeps the multiset (and the count) intact while
	// serving the wrong operation, and only an ordered comparison
	// catches it.
	if len(st.calls) != len(wantOps) {
		t.Fatalf("store calls = %v, want %v (one per route)", st.calls, wantOps)
	}
	for i := range wantOps {
		if st.calls[i] != wantOps[i] {
			t.Fatalf("route %d (%s): store call = %q, want %q (handler serves the wrong operation)",
				i, workflowv1.RouteTable[i].Operation, st.calls[i], wantOps[i])
		}
	}
}
