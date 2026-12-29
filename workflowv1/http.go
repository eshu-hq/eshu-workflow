// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

// Operation names one protocol method.
type Operation = sdkworkflowv1.Operation

const (
	// Claim plane.
	OpClaimNext                    = sdkworkflowv1.OpClaimNext
	OpCheckClaimPacing             = sdkworkflowv1.OpCheckClaimPacing
	OpHeartbeatClaim               = sdkworkflowv1.OpHeartbeatClaim
	OpCompleteClaim                = sdkworkflowv1.OpCompleteClaim
	OpReleaseClaim                 = sdkworkflowv1.OpReleaseClaim
	OpFailClaimRetryable           = sdkworkflowv1.OpFailClaimRetryable
	OpFailClaimTerminal            = sdkworkflowv1.OpFailClaimTerminal
	OpValidateAndPinClaimForCommit = sdkworkflowv1.OpValidateAndPinClaimForCommit
	OpCommitClaimFacts             = sdkworkflowv1.OpCommitClaimFacts
	// Control plane.
	OpCreateRun                   = sdkworkflowv1.OpCreateRun
	OpEnqueueWorkItems            = sdkworkflowv1.OpEnqueueWorkItems
	OpReconcileCollectorInstances = sdkworkflowv1.OpReconcileCollectorInstances
	OpUpsertCompletenessStates    = sdkworkflowv1.OpUpsertCompletenessStates
	OpReconcileWorkflowRuns       = sdkworkflowv1.OpReconcileWorkflowRuns
	OpReapExpiredClaims           = sdkworkflowv1.OpReapExpiredClaims
	// Report plane.
	OpReportRunProgress = sdkworkflowv1.OpReportRunProgress
	// Read plane.
	OpGetRunStatus              = sdkworkflowv1.OpGetRunStatus
	OpListRuns                  = sdkworkflowv1.OpListRuns
	OpGetRunCompleteness        = sdkworkflowv1.OpGetRunCompleteness
	OpListCollectorInstances    = sdkworkflowv1.OpListCollectorInstances
	OpQueueDepthSnapshot        = sdkworkflowv1.OpQueueDepthSnapshot
	OpCoordinatorStatusSnapshot = sdkworkflowv1.OpCoordinatorStatusSnapshot
)

// Route binds one operation to its HTTP method and path.
type Route = sdkworkflowv1.Route

// RouteTable lists every operation of protocol major 1 in route order.
var RouteTable = sdkworkflowv1.RouteTable

// RouteFor returns the route for one operation.
func RouteFor(op Operation) (Route, bool) {
	return sdkworkflowv1.RouteFor(op)
}

// ErrorEnvelope is the JSON body for every protocol error.
type ErrorEnvelope = sdkworkflowv1.ErrorEnvelope
