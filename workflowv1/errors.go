// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

// Protocol error codes.
const (
	CodeInvalid         = sdkworkflowv1.CodeInvalid
	CodeNotFound        = sdkworkflowv1.CodeNotFound
	CodeClaimConflict   = sdkworkflowv1.CodeClaimConflict
	CodeStaleFence      = sdkworkflowv1.CodeStaleFence
	CodeLeaseExpired    = sdkworkflowv1.CodeLeaseExpired
	CodePaced           = sdkworkflowv1.CodePaced
	CodeVersionMismatch = sdkworkflowv1.CodeVersionMismatch
)

// ProtocolError is a coded protocol failure.
type ProtocolError = sdkworkflowv1.ProtocolError

// CheckVersion validates the caller's VersionHeader value.
func CheckVersion(header string) error {
	return sdkworkflowv1.CheckVersion(header)
}
