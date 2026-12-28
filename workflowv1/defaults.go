// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import (
	"time"

	sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

// DefaultClaimLeaseTTL returns the default ownership lease on a new claim.
func DefaultClaimLeaseTTL() time.Duration {
	return sdkworkflowv1.DefaultClaimLeaseTTL()
}

// DefaultHeartbeatInterval returns the default claim heartbeat cadence.
func DefaultHeartbeatInterval() time.Duration {
	return sdkworkflowv1.DefaultHeartbeatInterval()
}

// DefaultReapInterval returns the default expired-claim reaper cadence.
func DefaultReapInterval() time.Duration {
	return sdkworkflowv1.DefaultReapInterval()
}

// DefaultExpiredClaimLimit returns the default per-reap reclaim bound.
func DefaultExpiredClaimLimit() int {
	return sdkworkflowv1.DefaultExpiredClaimLimit()
}

// DefaultExpiredClaimRequeueDelay returns the default delay before a reaped claim becomes visible again.
func DefaultExpiredClaimRequeueDelay() time.Duration {
	return sdkworkflowv1.DefaultExpiredClaimRequeueDelay()
}

// DefaultClaimMaxAttempts returns the bounded retry budget runners apply unless overridden.
func DefaultClaimMaxAttempts() int {
	return sdkworkflowv1.DefaultClaimMaxAttempts()
}
