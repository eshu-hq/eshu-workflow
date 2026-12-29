// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
	"github.com/eshu-hq/eshu-workflow/internal/telemetry"
	"go.opentelemetry.io/otel"
)

func TestBootstrapTelemetryCanonicalLogsAndAllSevenMetrics(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "")

	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
	})

	var logBuf bytes.Buffer
	rt, err := bootstrapTelemetry(context.Background(), &logBuf)
	if err != nil {
		t.Fatalf("bootstrapTelemetry: %v", err)
	}
	defer func() {
		if err := rt.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	ctx, span := telemetry.Start(context.Background(), "coordinator.reconcile")
	rt.Logger.InfoContext(ctx, "coordinator ready")
	span.End()

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &entry); err != nil {
		t.Fatalf("unmarshal canonical log: %v\nraw: %s", err, logBuf.String())
	}
	wantFields := map[string]string{
		"severity_text":     "INFO",
		"service_name":      "workflow-coordinator",
		"service_namespace": "eshu",
		"component":         "workflow-coordinator",
		"runtime_role":      "coordinator",
		"trace_id":          span.SpanContext().TraceID().String(),
		"span_id":           span.SpanContext().SpanID().String(),
	}
	if ts, ok := entry["timestamp"].(string); !ok || ts == "" {
		t.Errorf("canonical log missing timestamp: %v", entry)
	}
	for k, want := range wantFields {
		if got, ok := entry[k].(string); !ok || got != want {
			t.Errorf("canonical log %q = %v, want %q", k, entry[k], want)
		}
	}

	ins := telemetry.NewInstruments(rt.Registry)
	ins.ObserveClaim("issued", "")
	ins.ObserveMutation("coordinator_reconcile", "ok")
	ins.ObservePin("pinned")
	ins.ObservePinLatency("ValidateAndPinClaimForCommit", "ok", 0.003)
	ins.ObserveReap(1)
	ins.ObserveDegraded("quota_floor")
	ins.ObserveDepth("jira", "pending", 2)

	rec := httptest.NewRecorder()
	rt.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, metricName := range []string{
		"workflow_claim_grants_total",
		"workflow_claim_mutations_total",
		"workflow_commit_pins_total",
		"workflow_commit_pin_duration_seconds",
		"workflow_claim_reaps_total",
		"workflow_claim_degraded_total",
		"workflow_queue_depth",
	} {
		if !strings.Contains(body, metricName) {
			t.Errorf("/metrics missing %q", metricName)
		}
	}
}

func TestRunMainVersionAndFlagsRunBeforeTelemetryBootstrap(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "127.0.0.1:4317")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "bogus")

	out, err := os.CreateTemp(t.TempDir(), "out-*.txt")
	if err != nil {
		t.Fatalf("temp output: %v", err)
	}
	defer func() { _ = out.Close() }()

	if code := runMain([]string{"--version"}, out); code != 0 {
		t.Fatalf("runMain --version with invalid OTLP protocol = %d, want 0", code)
	}
	raw, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatalf("read version output: %v", err)
	}
	want := fmt.Sprintf("%s %d\n", versionName, workflowv1.ProtocolVersion)
	if string(raw) != want {
		t.Fatalf("version output = %q, want %q", raw, want)
	}

	if code := runMain([]string{"--no-such-flag"}, out); code != 2 {
		t.Fatalf("runMain invalid flag with invalid OTLP protocol = %d, want 2", code)
	}

	var errBuf bytes.Buffer
	if code := runMainWithStderr([]string{"--claim-plane-url", "http://127.0.0.1:1"}, out, &errBuf); code != 1 {
		t.Fatalf("runMain normal startup with invalid OTLP protocol = %d, want 1", code)
	}
	if !strings.Contains(errBuf.String(), "telemetry bootstrap:") {
		t.Fatalf("stderr = %q, want telemetry bootstrap failure before run()", errBuf.String())
	}
}

func TestLogShutdownWarnsOnError(t *testing.T) {
	var logBuf bytes.Buffer
	rt := testRuntime(t, &logBuf)

	logShutdown(context.Background(), rt.Logger, func(context.Context) error {
		return errors.New("otlp flush timeout")
	})

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &entry); err != nil {
		t.Fatalf("unmarshal shutdown warning: %v\nraw: %s", err, logBuf.String())
	}
	if entry["severity_text"] != "WARN" {
		t.Errorf("severity_text = %v, want WARN", entry["severity_text"])
	}
	if entry["message"] != "telemetry shutdown failed" {
		t.Errorf("message = %v, want telemetry shutdown failed", entry["message"])
	}
	if entry["error"] != "otlp flush timeout" {
		t.Errorf("error = %v, want otlp flush timeout", entry["error"])
	}
}
