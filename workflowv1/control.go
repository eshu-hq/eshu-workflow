// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// CreateRunRequest admits one durable workflow run by upsert on run id.
	CreateRunRequest = sdkworkflowv1.CreateRunRequest
	// CreateRunResponse acknowledges the admission.
	CreateRunResponse = sdkworkflowv1.CreateRunResponse
	// EnqueueWorkItemsRequest admits work items idempotently.
	EnqueueWorkItemsRequest = sdkworkflowv1.EnqueueWorkItemsRequest
	// EnqueueWorkItemsResponse reports what one idempotent batch did.
	EnqueueWorkItemsResponse = sdkworkflowv1.EnqueueWorkItemsResponse
	// ReconcileCollectorInstancesRequest declares the operator-desired collector instances.
	ReconcileCollectorInstancesRequest = sdkworkflowv1.ReconcileCollectorInstancesRequest
	// UpsertCompletenessStatesRequest records reducer-facing completion checkpoints.
	UpsertCompletenessStatesRequest = sdkworkflowv1.UpsertCompletenessStatesRequest
	// ReconcileWorkflowRunsRequest asks the service to advance drained runs.
	ReconcileWorkflowRunsRequest = sdkworkflowv1.ReconcileWorkflowRunsRequest
	// ReconcileWorkflowRunsResponse reports how many runs transitioned.
	ReconcileWorkflowRunsResponse = sdkworkflowv1.ReconcileWorkflowRunsResponse
	// ReapExpiredClaimsRequest asks the service to expire stale claims.
	ReapExpiredClaimsRequest = sdkworkflowv1.ReapExpiredClaimsRequest
	// ReapExpiredClaimsResponse carries the expired claims.
	ReapExpiredClaimsResponse = sdkworkflowv1.ReapExpiredClaimsResponse
)
