// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

// Package telemetry wires operator signals for the claim-plane server:
// OpenTelemetry spans per protocol operation, Prometheus counters per
// outcome, and structured slog fields. The server records through the
// package-level helpers and the Instruments handle; both are nil-safe so
// unit tests serve handlers without a provider.
package telemetry
