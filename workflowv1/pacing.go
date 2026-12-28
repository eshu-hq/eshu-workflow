// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import (
	"time"

	sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

// ClaimPacingSignal names which depth signal engaged the claim-pacing latch (closed).
type ClaimPacingSignal = sdkworkflowv1.ClaimPacingSignal

const (
	ClaimPacingSignalDomain = sdkworkflowv1.ClaimPacingSignalDomain
	ClaimPacingSignalGlobal = sdkworkflowv1.ClaimPacingSignalGlobal
)

type (
	// ClaimPacingConfig carries the config-named depth thresholds and delays for claim-issuance pacing.
	ClaimPacingConfig = sdkworkflowv1.ClaimPacingConfig
	// ClaimPacingDepths carries one depth observation for a pacing verdict.
	ClaimPacingDepths = sdkworkflowv1.ClaimPacingDepths
	// ClaimPacingLatch is the shared hysteresis bit.
	ClaimPacingLatch = sdkworkflowv1.ClaimPacingLatch
	// ClaimPacingDecision is one pacing verdict for one claim attempt.
	ClaimPacingDecision = sdkworkflowv1.ClaimPacingDecision
	// ClaimPacingDeferral is the grant-delay channel on an unissued ClaimNext response.
	ClaimPacingDeferral = sdkworkflowv1.ClaimPacingDeferral
)

// DecideClaimPacing is the pure pacing verdict over one depth observation and the shared latch.
func DecideClaimPacing(
	cfg ClaimPacingConfig,
	depths ClaimPacingDepths,
	latch ClaimPacingLatch,
	engagedFor time.Duration,
) ClaimPacingDecision {
	return sdkworkflowv1.DecideClaimPacing(cfg, depths, latch, engagedFor)
}
