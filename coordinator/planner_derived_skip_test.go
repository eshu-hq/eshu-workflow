// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package coordinator_test

import (
	"context"
	"testing"
	"time"

	"github.com/eshu-hq/eshu-workflow/coordinator"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// TestServiceSkipsCoreDerivedSecurityAlertOrgInstances requires the static
// TargetPlanner to defer whole security_alert instances whenever any target
// has scope "org" (including mixed org+repository configs) so core's
// derived-planner owns org-shard expansion, sibling repository targets, and
// shard retirements without double-planning (eshu-hq/eshu#13294).
func TestServiceSkipsCoreDerivedSecurityAlertOrgInstances(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("mixed org and repository instance plans zero static items", func(t *testing.T) {
		plane := newFakePlane()
		inst := workflowv1.DesiredCollectorInstance{
			InstanceID:    "sec-alert-org-1",
			CollectorKind: "security_alert",
			Mode:          workflowv1.CollectorModeScheduled,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"targets":[` +
				`{"provider":"github","scope":"org","scope_id":"security-alert:github:org/acme","organization":"acme"},` +
				`{"provider":"github","scope":"repository","scope_id":"security-alert:github:acme/repo-a"}` +
				`]}`,
		}
		svc := coordinator.Service{
			Config:   activeConfig(inst),
			Plane:    plane,
			Planners: coordinator.DefaultRegistry(),
			Clock:    func() time.Time { return now },
		}
		if err := svc.Reconcile(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		plane.mu.Lock()
		defer plane.mu.Unlock()
		if len(plane.runs) != 0 || plane.inserted != 0 {
			t.Fatalf("org security_alert admitted runs=%d inserted=%d, want 0 and 0", len(plane.runs), plane.inserted)
		}
	})

	t.Run("repository-only security_alert instance still plans via TargetPlanner", func(t *testing.T) {
		plane := newFakePlane()
		inst := workflowv1.DesiredCollectorInstance{
			InstanceID:    "sec-alert-repo-1",
			CollectorKind: "security_alert",
			Mode:          workflowv1.CollectorModeScheduled,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"targets":[` +
				`{"provider":"github","scope":"repository","scope_id":"security-alert:github:acme/repo-a"}` +
				`]}`,
		}
		svc := coordinator.Service{
			Config:   activeConfig(inst),
			Plane:    plane,
			Planners: coordinator.DefaultRegistry(),
			Clock:    func() time.Time { return now },
		}
		if err := svc.Reconcile(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		plane.mu.Lock()
		defer plane.mu.Unlock()
		if len(plane.runs) != 1 || plane.inserted != 1 {
			t.Fatalf("repo-only security_alert admitted runs=%d inserted=%d, want 1 and 1", len(plane.runs), plane.inserted)
		}
	})

	t.Run("malformed org security_alert target still fails closed", func(t *testing.T) {
		plane := newFakePlane()
		inst := workflowv1.DesiredCollectorInstance{
			InstanceID:    "sec-alert-org-bad",
			CollectorKind: "security_alert",
			Mode:          workflowv1.CollectorModeScheduled,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"targets":[{"provider":"github","scope":"org","scope_id":"  "}]}`,
		}
		svc := coordinator.Service{
			Config:   activeConfig(inst),
			Plane:    plane,
			Planners: coordinator.DefaultRegistry(),
			Clock:    func() time.Time { return now },
		}
		if err := svc.Reconcile(context.Background()); err == nil {
			t.Fatal("expected error for blank scope_id on org security_alert target")
		}
	})

	t.Run("non-security_alert family with scope org is not skipped", func(t *testing.T) {
		plane := newFakePlane()
		inst := workflowv1.DesiredCollectorInstance{
			InstanceID:    "jira-1",
			CollectorKind: "jira",
			Mode:          workflowv1.CollectorModeScheduled,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"targets":[{"scope":"org","scope_id":"jira:acme"}]}`,
		}
		svc := coordinator.Service{
			Config:   activeConfig(inst),
			Plane:    plane,
			Planners: coordinator.DefaultRegistry(),
			Clock:    func() time.Time { return now },
		}
		if err := svc.Reconcile(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		plane.mu.Lock()
		defer plane.mu.Unlock()
		if len(plane.runs) != 1 || plane.inserted != 1 {
			t.Fatalf("jira admitted runs=%d inserted=%d, want 1 and 1", len(plane.runs), plane.inserted)
		}
	})
}

// TestServiceSkipsDiscoveryAndComponentActivationConfigs verifies that
// terraform_state discovery configs and generic component-extension
// activations (neither of which carries a top-level "targets" array) produce
// zero static TargetPlanner items so core's derived-planner owns them cleanly.
func TestServiceSkipsDiscoveryAndComponentActivationConfigs(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	cases := map[string]workflowv1.DesiredCollectorInstance{
		"terraform_state discovery config": {
			InstanceID:    "tfstate-disc-1",
			CollectorKind: "terraform_state",
			Mode:          workflowv1.CollectorModeContinuous,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"target_scopes":[{"target_scope_id":"aws-e2e","provider":"aws"}],"discovery":{"graph":true,"seeds":[{"kind":"s3","target_scope_id":"aws-e2e","bucket":"b","key":"k"}]}}`,
		},
		"component extension activation config": {
			InstanceID:    "ext-tfstate-1",
			CollectorKind: "terraform_state",
			Mode:          workflowv1.CollectorModeContinuous,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"schema_version":"eshu.component.instance.v1","component_id":"dev.eshu.collector.terraform-state","component_version":"0.1.0","manifest_digest":"sha256:abc","config_handle":"cfg-1","runtime":{"sdk_protocol":"v1alpha3","adapter":"process"}}`,
		},
		"go reachability activation config": {
			InstanceID:    "ext-go-reach-1",
			CollectorKind: "scanner_worker",
			Mode:          workflowv1.CollectorModeScheduled,
			Enabled:       true,
			ClaimsEnabled: true,
			Configuration: `{"schema_version":"eshu.component.instance.v1","component_id":"eshu.scanner.go-reachability","component_version":"0.1.0","manifest_digest":"sha256:abc","config_handle":"cfg-1","runtime":{"sdk_protocol":"v1alpha3","adapter":"process"},"component_config":{"derive_from_go_modules":{"enabled":true}}}`,
		},
	}

	for name, inst := range cases {
		t.Run(name, func(t *testing.T) {
			plane := newFakePlane()
			svc := coordinator.Service{
				Config:   activeConfig(inst),
				Plane:    plane,
				Planners: coordinator.DefaultRegistry(),
				Clock:    func() time.Time { return now },
			}
			if err := svc.Reconcile(context.Background()); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			plane.mu.Lock()
			defer plane.mu.Unlock()
			if len(plane.runs) != 0 || plane.inserted != 0 {
				t.Fatalf("%s admitted runs=%d inserted=%d, want 0 and 0", name, len(plane.runs), plane.inserted)
			}
		})
	}
}
