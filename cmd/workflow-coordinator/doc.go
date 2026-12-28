// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

// Command workflow-coordinator runs the ported workflow coordinator: it
// reconciles desired collector instances and, in active mode with claims
// enabled, plans and admits scheduled work through the claim-plane HTTP
// API. It holds no database handle and reads no table directly; tenant
// and producer grants stay core-owned.
package main
