// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

// CollectorKind names a collector family (open, never blank).
type CollectorKind = sdkworkflowv1.CollectorKind

// TriggerKind identifies why a workflow run was created (closed).
type TriggerKind = sdkworkflowv1.TriggerKind

const (
	TriggerKindBootstrap        = sdkworkflowv1.TriggerKindBootstrap
	TriggerKindSchedule         = sdkworkflowv1.TriggerKindSchedule
	TriggerKindWebhook          = sdkworkflowv1.TriggerKindWebhook
	TriggerKindReplay           = sdkworkflowv1.TriggerKindReplay
	TriggerKindOperatorRecovery = sdkworkflowv1.TriggerKindOperatorRecovery
)

// RunStatus describes layered workflow completion (closed).
type RunStatus = sdkworkflowv1.RunStatus

const (
	RunStatusCollectionPending  = sdkworkflowv1.RunStatusCollectionPending
	RunStatusCollectionActive   = sdkworkflowv1.RunStatusCollectionActive
	RunStatusCollectionComplete = sdkworkflowv1.RunStatusCollectionComplete
	RunStatusReducerConverging  = sdkworkflowv1.RunStatusReducerConverging
	RunStatusComplete           = sdkworkflowv1.RunStatusComplete
	RunStatusFailed             = sdkworkflowv1.RunStatusFailed
)

// AllRunStatuses returns the pinned closed set of run statuses.
func AllRunStatuses() []RunStatus {
	return sdkworkflowv1.AllRunStatuses()
}

// WorkItemStatus describes the durable lifecycle of one bounded collector slice (closed).
type WorkItemStatus = sdkworkflowv1.WorkItemStatus

const (
	WorkItemStatusPending         = sdkworkflowv1.WorkItemStatusPending
	WorkItemStatusClaimed         = sdkworkflowv1.WorkItemStatusClaimed
	WorkItemStatusCompleted       = sdkworkflowv1.WorkItemStatusCompleted
	WorkItemStatusFailedRetryable = sdkworkflowv1.WorkItemStatusFailedRetryable
	WorkItemStatusFailedTerminal  = sdkworkflowv1.WorkItemStatusFailedTerminal
	WorkItemStatusExpired         = sdkworkflowv1.WorkItemStatusExpired
)

// ClaimStatus describes the lifecycle of one ownership epoch (closed).
type ClaimStatus = sdkworkflowv1.ClaimStatus

const (
	ClaimStatusActive          = sdkworkflowv1.ClaimStatusActive
	ClaimStatusCompleted       = sdkworkflowv1.ClaimStatusCompleted
	ClaimStatusFailedRetryable = sdkworkflowv1.ClaimStatusFailedRetryable
	ClaimStatusFailedTerminal  = sdkworkflowv1.ClaimStatusFailedTerminal
	ClaimStatusExpired         = sdkworkflowv1.ClaimStatusExpired
	ClaimStatusReleased        = sdkworkflowv1.ClaimStatusReleased
)

// CollectorMode describes how one collector instance is expected to run (closed).
type CollectorMode = sdkworkflowv1.CollectorMode

const (
	CollectorModeContinuous = sdkworkflowv1.CollectorModeContinuous
	CollectorModeScheduled  = sdkworkflowv1.CollectorModeScheduled
	CollectorModeManual     = sdkworkflowv1.CollectorModeManual
)
