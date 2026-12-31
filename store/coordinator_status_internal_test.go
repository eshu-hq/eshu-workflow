// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

func TestWrapRowsErr(t *testing.T) {
	if err := wrapRowsErr("op", nil); err != nil {
		t.Fatalf("wrapRowsErr(nil) = %v", err)
	}
	sentinel := errors.New("boom")
	if err := wrapRowsErr("op", sentinel); !errors.Is(err, sentinel) {
		t.Fatalf("wrapRowsErr did not wrap sentinel: %v", err)
	}
}

func TestParseConfigScanIntervalEdgeCases(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
	}{
		{"", 0},
		{"   ", 0},
		{"{not json", 0},
		{`{"scan_interval":123}`, 0},
		{`{"scan_interval":"-5m"}`, 0},
		{`{"scan_interval":"bogus"}`, 0},
		{`{"scan_interval":"20m"}`, 20 * time.Minute},
	}
	for _, tc := range cases {
		if got := parseConfigScanInterval(tc.raw); got != tc.want {
			t.Fatalf("parseConfigScanInterval(%q) = %s, want %s", tc.raw, got, tc.want)
		}
	}

	now := time.Date(2026, 12, 29, 20, 0, 0, 0, time.UTC)
	if got := deriveTerminalFailureCutoff(now, `{"scan_interval":"5m"}`); !got.Equal(now.Add(-30 * time.Minute)) {
		t.Fatalf("floor cutoff = %s, want -30m", got)
	}
	if got := deriveTerminalFailureCutoff(now, `{"scan_interval":"20m"}`); !got.Equal(now.Add(-60 * time.Minute)) {
		t.Fatalf("scaled cutoff = %s, want -60m", got)
	}
}

func TestCoordinatorStatusSubReadersFailClosedOnClosedPool(t *testing.T) {
	dsn := os.Getenv("CLAIMPLANE_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://claimplane_test:claimplane_test@localhost:5432/claimplane_test_store?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	st, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	st.Close()

	now := time.Now().UTC()
	var snap workflowv1.CoordinatorStatusSnapshot
	if err := st.loadCoordinatorStatusCounts(ctx, now, &snap); err == nil {
		t.Fatal("loadCoordinatorStatusCounts succeeded on closed pool")
	}
	if err := st.loadCoordinatorSummaryScalars(ctx, now, now.Add(-time.Hour), 3600, &snap); err == nil {
		t.Fatal("loadCoordinatorSummaryScalars succeeded on closed pool")
	}
	if _, err := st.readCollectorBackpressure(ctx, now); err == nil {
		t.Fatal("readCollectorBackpressure succeeded on closed pool")
	}
	if err := st.attachCollectorBackpressureFailureClasses(ctx, now, nil, map[string]int{}); err == nil {
		t.Fatal("attachCollectorBackpressureFailureClasses succeeded on closed pool")
	}
	instances := []workflowv1.CollectorInstance{{CollectorKind: "jira", InstanceID: "jira-1", Enabled: true}}
	if _, err := st.readUnresolvedTerminalFailures(ctx, instances, nil, now); err == nil {
		t.Fatal("readUnresolvedTerminalFailures succeeded on closed pool")
	}
	if _, err := st.readRegistryCollectors(ctx, now); err == nil {
		t.Fatal("readRegistryCollectors succeeded on closed pool")
	}
	if _, err := st.readRegistryCollectorFailureClasses(ctx); err == nil {
		t.Fatal("readRegistryCollectorFailureClasses succeeded on closed pool")
	}
	if _, err := st.readRegistryMetadataTargets(ctx, now); err == nil {
		t.Fatal("readRegistryMetadataTargets succeeded on closed pool")
	}
}
