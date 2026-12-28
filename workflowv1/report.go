// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// PhasePublicationKey names one reducer checkpoint tracked for run reconciliation.
	PhasePublicationKey = sdkworkflowv1.PhasePublicationKey
	// CollectorRunProgress is core's published view of one family's share of a run.
	CollectorRunProgress = sdkworkflowv1.CollectorRunProgress
	// ReportRunProgressRequest is the report-plane push from core to the service.
	ReportRunProgressRequest = sdkworkflowv1.ReportRunProgressRequest
)
