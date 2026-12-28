// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package workflowv1

import sdkworkflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"

type (
	// ClaimQuota is the enforced claim budget for one collector family.
	ClaimQuota = sdkworkflowv1.ClaimQuota
	// QuotaAssignment binds one family to its enforced quota.
	QuotaAssignment = sdkworkflowv1.QuotaAssignment
)
