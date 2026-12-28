// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

const (
	// MaxCommitResultBytes caps one commit's result payload.
	MaxCommitResultBytes = sdkworkflowv1.MaxCommitResultBytes
	// MaxCommitBodyBytes caps the whole CommitClaimFacts body.
	MaxCommitBodyBytes = sdkworkflowv1.MaxCommitBodyBytes
)

// CommitClaimFactsRequest asks core to persist one claim's fact result through the claimed-commit fence.
type CommitClaimFactsRequest = sdkworkflowv1.CommitClaimFactsRequest
