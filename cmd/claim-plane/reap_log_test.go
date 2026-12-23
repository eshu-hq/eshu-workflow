// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/eshu-hq/eshu-workflow/internal/telemetry"
	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// TestReaperTickLogsReapSplit requires a mixed reap batch to log the
// total next to its requeued and dead-lettered split, so work that
// went terminal in the reaper never lacks an operator signal.
func TestReaperTickLogsReapSplit(t *testing.T) {
	fake := &fakeReaperStore{
		reaped: []workflowv1.Claim{
			{ClaimID: "split-1", Status: workflowv1.ClaimStatusExpired},
			{ClaimID: "split-2", Status: workflowv1.ClaimStatusExpired},
			{ClaimID: "split-3", Status: workflowv1.ClaimStatusFailedTerminal},
		},
		snapshot: workflowv1.QueueDepthSnapshot{AsOf: time.Now().UTC()},
	}
	var records []capturedLog
	tick := newReaper(fake, telemetry.NewInstruments(prometheus.NewRegistry()),
		slog.New(&captureHandler{records: &records}),
		options{reapInterval: time.Minute, reapLimit: 10, requeueDelay: time.Minute})
	tick.tick(context.Background(), time.Now().UTC())

	wantCalls := []string{"Reap", "ReconcileRuns", "QueueDepth"}
	if strings.Join(fake.calls, ",") != strings.Join(wantCalls, ",") {
		t.Fatalf("tick calls = %v, want %v", fake.calls, wantCalls)
	}
	for _, rec := range records {
		if rec.msg != "reaped expired claims" {
			continue
		}
		for key, want := range map[string]int64{"count": 3, "expired": 2, "dead_lettered": 1} {
			value, ok := rec.attrs[key]
			if !ok {
				t.Fatalf("reaped log is missing the %q attribute, attrs = %v", key, rec.attrs)
			}
			if got := value.Int64(); got != want {
				t.Fatalf("reaped log %q = %d, want %d", key, got, want)
			}
		}
		return
	}
	t.Fatalf("no %q log in %v", "reaped expired claims", records)
}
