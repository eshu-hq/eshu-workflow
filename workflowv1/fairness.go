// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// FairnessCandidate is one claim-capable collector instance eligible for family-level scheduling.
	FairnessCandidate = sdkworkflowv1.FairnessCandidate
	// ClaimTarget identifies the collector instance that should attempt the next durable claim.
	ClaimTarget = sdkworkflowv1.ClaimTarget
	// FamilyFairnessScheduler performs deterministic weighted round-robin across collector families.
	FamilyFairnessScheduler = sdkworkflowv1.FamilyFairnessScheduler
)

// NewFamilyFairnessScheduler builds a scheduler for the supplied eligible claim candidates.
func NewFamilyFairnessScheduler(candidates []FairnessCandidate) (*FamilyFairnessScheduler, error) {
	return sdkworkflowv1.NewFamilyFairnessScheduler(candidates)
}

// FairnessCandidatesFromCollectorInstances extracts claim-enabled instances from durable collector state.
func FairnessCandidatesFromCollectorInstances(instances []CollectorInstance) ([]FairnessCandidate, error) {
	return sdkworkflowv1.FairnessCandidatesFromCollectorInstances(instances)
}
