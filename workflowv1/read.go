// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// RunSummary is the list-view of one workflow run.
	RunSummary = sdkworkflowv1.RunSummary
	// GetRunStatusRequest asks for the full status of one run.
	GetRunStatusRequest = sdkworkflowv1.GetRunStatusRequest
	// GetRunStatusResponse is the read-plane run status.
	GetRunStatusResponse = sdkworkflowv1.GetRunStatusResponse
	// ListRunsRequest pages workflow runs, newest first.
	ListRunsRequest = sdkworkflowv1.ListRunsRequest
	// ListRunsResponse is one page of run summaries.
	ListRunsResponse = sdkworkflowv1.ListRunsResponse
	// GetRunCompletenessRequest asks for the completeness checkpoints of one run.
	GetRunCompletenessRequest = sdkworkflowv1.GetRunCompletenessRequest
	// GetRunCompletenessResponse carries the checkpoints.
	GetRunCompletenessResponse = sdkworkflowv1.GetRunCompletenessResponse
	// ListCollectorInstancesResponse carries the durable collector instances.
	ListCollectorInstancesResponse = sdkworkflowv1.ListCollectorInstancesResponse
	// FamilyQueueDepth is the pending/claimed depth of one collector family.
	FamilyQueueDepth = sdkworkflowv1.FamilyQueueDepth
	// QueueDepthSnapshot is the read-plane queue-depth observation.
	QueueDepthSnapshot = sdkworkflowv1.QueueDepthSnapshot
	// TerminalFailureCutoff bounds unresolved terminal failures per instance.
	TerminalFailureCutoff = sdkworkflowv1.TerminalFailureCutoff
	// CoordinatorStatusSnapshotRequest asks for all workflow-DB status aggregates.
	CoordinatorStatusSnapshotRequest = sdkworkflowv1.CoordinatorStatusSnapshotRequest
	// NamedCount is one labelled aggregate count.
	NamedCount = sdkworkflowv1.NamedCount
	// CoordinatorRecentFailures aggregates failures inside the recent window.
	CoordinatorRecentFailures = sdkworkflowv1.CoordinatorRecentFailures
	// CollectorBackpressureRow is per-collector queue and claim pressure.
	CollectorBackpressureRow = sdkworkflowv1.CollectorBackpressureRow
	// UnresolvedTerminalFailure is an unresolved failed_terminal work item.
	UnresolvedTerminalFailure = sdkworkflowv1.UnresolvedTerminalFailure
	// RegistryCollectorWorkCounts aggregates registry collector work.
	RegistryCollectorWorkCounts = sdkworkflowv1.RegistryCollectorWorkCounts
	// RegistryMetadataEcosystemCounts aggregates registry metadata targets.
	RegistryMetadataEcosystemCounts = sdkworkflowv1.RegistryMetadataEcosystemCounts
	// CoordinatorStatusSnapshot carries all workflow-DB coordinator status aggregates.
	CoordinatorStatusSnapshot = sdkworkflowv1.CoordinatorStatusSnapshot
)

// DefaultRecentFailureWindowSeconds is the default recent-failure window (30 minutes).
const DefaultRecentFailureWindowSeconds = sdkworkflowv1.DefaultRecentFailureWindowSeconds
