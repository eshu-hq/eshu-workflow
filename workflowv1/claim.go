// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// ClaimSelector identifies which collector actor is attempting to claim work.
	ClaimSelector = sdkworkflowv1.ClaimSelector
	// ClaimMutation carries the fenced mutation arguments for one claim epoch.
	ClaimMutation = sdkworkflowv1.ClaimMutation
	// ClaimedWorkItem returns the currently owned work item and claim epoch.
	ClaimedWorkItem = sdkworkflowv1.ClaimedWorkItem
	// ClaimNextRequest asks the server for the next eligible work item.
	ClaimNextRequest = sdkworkflowv1.ClaimNextRequest
	// ClaimNextResponse is exactly one of a grant or a pacing deferral.
	ClaimNextResponse = sdkworkflowv1.ClaimNextResponse
	// CheckClaimPacingRequest probes the pacing latch without claiming.
	CheckClaimPacingRequest = sdkworkflowv1.CheckClaimPacingRequest
	// CommitPinRequest asks the server to pin a claim for a fact commit.
	CommitPinRequest = sdkworkflowv1.CommitPinRequest
	// CommitPinResponse carries the server-side pin.
	CommitPinResponse = sdkworkflowv1.CommitPinResponse
)
