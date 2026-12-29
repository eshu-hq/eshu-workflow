// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

// Package workflowv1 re-exports the versioned "workflow.v1" protocol contract
// from its canonical wire contract module,
// github.com/eshu-hq/eshu-sdk/workflowv1 (version pinned in go.mod), keeping
// github.com/eshu-hq/eshu-workflow/workflowv1 symbol-compatible for existing
// callers. Since eshu-sdk/workflowv1 v0.1.0, ClaimMutation.Validate requires
// non-empty FailureOperation values to match ^[a-z0-9_]{1,128}$ (rejecting
// uppercase, whitespace, or URL-shaped values).
//
// Protocol "workflow.v1" owns four route planes: the claim plane (collectors
// claim, check pacing, heartbeat, complete, release, or fail work; core pins a
// claim server-side before committing facts), the control plane (the
// coordinator creates runs, enqueues work items, reconciles collector
// instances and workflow runs, upserts completeness checkpoints, and reaps
// expired claims), the report plane (core pushes run progress the service may
// no longer read from core tables), and the read plane (run status, run lists,
// completeness, collector instances, queue-depth snapshots, and coordinator
// status snapshots that replace direct table reads).
//
// The service holds its own database. Shared physical tables are not part
// of this contract: every cross-service read or write travels through one
// of the operations in [RouteTable].
//
// Closed string enums reject unknown members: adding a member is a major
// protocol change while any reader fails the read. CollectorKind stays an
// open identifier because collector families grow independently.
package workflowv1
