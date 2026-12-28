// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// Run is the durable root record for one workflow execution.
	Run = sdkworkflowv1.Run
	// WorkItem is the durable unit claimed by one collector instance.
	WorkItem = sdkworkflowv1.WorkItem
	// Claim is one durable ownership epoch for a workflow work item.
	Claim = sdkworkflowv1.Claim
	// DesiredCollectorInstance is the operator-declared shape of one collector instance.
	DesiredCollectorInstance = sdkworkflowv1.DesiredCollectorInstance
	// CollectorInstance is the durable reconciled collector instance.
	CollectorInstance = sdkworkflowv1.CollectorInstance
	// CompletenessState captures one reducer-facing completion checkpoint for a workflow run.
	CompletenessState = sdkworkflowv1.CompletenessState
	// RunAdmission reports what one guarded scheduled-run admission did.
	RunAdmission = sdkworkflowv1.RunAdmission
)
