// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

const (
	// ProtocolName is the wire protocol name every endpoint serves under.
	ProtocolName = sdkworkflowv1.ProtocolName
	// ProtocolVersion is the current protocol major.
	ProtocolVersion = sdkworkflowv1.ProtocolVersion
	// VersionHeader carries the caller protocol major on every request.
	VersionHeader = sdkworkflowv1.VersionHeader
)

// Supported reports whether the server speaks the caller's major.
func Supported(major int) bool {
	return sdkworkflowv1.Supported(major)
}
