// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	sdkotel "github.com/eshu-hq/eshu-sdk/otel"
	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
	"github.com/eshu-hq/eshu-workflow/server"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func installTestTracer(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(sdkotel.NewPropagator())
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})
	return sr
}

// TestHandlerInboundTraceparentParentsOperationSpanAndCorrelatesLogs proves
// that Server.Handler() extracts inbound W3C traceparent/tracestate via
// otelhttp, parents the protocol operation span under it, and correlates
// trace_id/span_id into canonical JSON logs.
func TestHandlerInboundTraceparentParentsOperationSpanAndCorrelatesLogs(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	sr := installTestTracer(t)

	var logBuf bytes.Buffer
	rt, err := sdkotel.BootstrapService(context.Background(), sdkotel.ServiceConfig{
		ServiceName:            "workflow-claim-plane",
		ServiceNamespace:       "eshu",
		Component:              "claim-plane",
		RuntimeRole:            "serve",
		LogWriter:              &logBuf,
		DisableGlobalProviders: true,
	})
	if err != nil {
		t.Fatalf("BootstrapService: %v", err)
	}
	defer func() { _ = rt.Shutdown(context.Background()) }()

	srv, err := server.New(&fakeStore{}, rt.Logger)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	httpSrv := httptest.NewServer(srv.Handler())
	defer httpSrv.Close()

	const (
		inboundTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		inboundSpanID  = "00f067aa0ba902b7"
		inboundState   = "vendor=eshu-test"
	)
	traceparent := "00-" + inboundTraceID + "-" + inboundSpanID + "-01"

	now := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339Nano)
	body := `{"selector":{"collector_kind":"jira","collector_instance_id":"inst-1",` +
		`"owner_id":"owner-1","claim_id":"claim-1"},` +
		`"observed_at":"` + now + `","lease_ttl_ns":60000000000}`
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		httpSrv.URL+"/workflow.v1/ClaimNext", strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set(workflowv1.VersionHeader, "1")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", traceparent)
	req.Header.Set("tracestate", inboundState)

	resp, err := httpSrv.Client().Do(req)
	if err != nil {
		t.Fatalf("do ClaimNext: %v", err)
	}
	status, _ := readAllForTest(t, resp)
	if status != http.StatusOK {
		t.Fatalf("ClaimNext status = %d, want 200", status)
	}

	var httpSpan, opSpan sdktrace.ReadOnlySpan
	for _, sp := range sr.Ended() {
		switch sp.Name() {
		case "POST /workflow.v1/ClaimNext":
			httpSpan = sp
		case "ClaimNext":
			opSpan = sp
		}
	}
	if httpSpan == nil {
		t.Fatalf("missing otelhttp server span; ended = %d", len(sr.Ended()))
	}
	if opSpan == nil {
		t.Fatalf("missing ClaimNext operation span; ended = %d", len(sr.Ended()))
	}
	if got := httpSpan.SpanContext().TraceID().String(); got != inboundTraceID {
		t.Fatalf("http span trace_id = %q, want %q", got, inboundTraceID)
	}
	if got := httpSpan.Parent().SpanID().String(); got != inboundSpanID {
		t.Fatalf("http span parent = %q, want %q", got, inboundSpanID)
	}
	if got := httpSpan.SpanContext().TraceState().Get("vendor"); got != "eshu-test" {
		t.Fatalf("http span tracestate vendor = %q, want eshu-test", got)
	}
	if got := opSpan.SpanContext().TraceID().String(); got != inboundTraceID {
		t.Fatalf("ClaimNext span trace_id = %q, want %q", got, inboundTraceID)
	}
	if got := opSpan.Parent().SpanID(); got != httpSpan.SpanContext().SpanID() {
		t.Fatalf("ClaimNext span parent = %s, want http span %s", got, httpSpan.SpanContext().SpanID())
	}

	var foundLog bool
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		if entry["message"] != "claim next" {
			continue
		}
		foundLog = true
		for _, field := range []string{"timestamp", "severity_text", "service_name", "service_namespace", "component", "runtime_role", "trace_id", "span_id"} {
			val, ok := entry[field].(string)
			if !ok || val == "" {
				t.Errorf("log entry missing non-empty %q: %v", field, entry)
			}
		}
		if entry["service_name"] != "workflow-claim-plane" {
			t.Errorf("service_name = %v, want workflow-claim-plane", entry["service_name"])
		}
		if entry["service_namespace"] != "eshu" {
			t.Errorf("service_namespace = %v, want eshu", entry["service_namespace"])
		}
		if entry["trace_id"] != inboundTraceID {
			t.Errorf("log trace_id = %v, want %s", entry["trace_id"], inboundTraceID)
		}
		if entry["span_id"] != opSpan.SpanContext().SpanID().String() {
			t.Errorf("log span_id = %v, want %s", entry["span_id"], opSpan.SpanContext().SpanID().String())
		}
	}
	if !foundLog {
		t.Fatalf("no 'claim next' log found in:\n%s", logBuf.String())
	}
}

// TestHandlerExcludesHealthReadyMetricsFromOTELHTTP proves /healthz, /readyz,
// and /metrics are filtered out by otelhttp.WithFilter so probe scrapes do
// not emit spurious server spans.
func TestHandlerExcludesHealthReadyMetricsFromOTELHTTP(t *testing.T) {
	sr := installTestTracer(t)

	srv, err := server.New(&fakeStore{}, nil)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	handler := srv.Handler()
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		handler.ServeHTTP(rec, req)
	}
	if got := len(sr.Ended()); got != 0 {
		t.Fatalf("excluded probe paths emitted %d spans, want 0", got)
	}
}

// TestHandlerBoundsSpanNamesForUnmatchedPathsAndUnknownMethods proves that
// unmatched 404 paths, ServeMux canonical redirects, wrong HTTP methods, and
// arbitrary unknown HTTP methods all collapse to the bounded "workflow.v1"
// span name instead of leaking raw URL paths or methods into span names.
func TestHandlerBoundsSpanNamesForUnmatchedPathsAndUnknownMethods(t *testing.T) {
	sr := installTestTracer(t)

	srv, err := server.New(&fakeStore{}, nil)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	handler := srv.Handler()

	cases := []struct {
		name   string
		method string
		target string
	}{
		{
			name:   "unmatched_404_path",
			method: http.MethodPost,
			target: "/9f1c-random-unmatched-path",
		},
		{
			name:   "non_canonical_redirect_path",
			method: http.MethodPost,
			target: "//9f1c-random-redirect-path",
		},
		{
			name:   "wrong_method_known_path",
			method: http.MethodGet,
			target: "/workflow.v1/ClaimNext",
		},
		{
			name:   "unknown_method_known_path",
			method: "ARBITRARYMETHOD",
			target: "/workflow.v1/ClaimNext",
		},
		{
			name:   "unknown_method_unmatched_path",
			method: "ARBITRARYMETHOD",
			target: "/9f1c-random-method-path",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(sr.Ended())
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.target, nil)
			handler.ServeHTTP(rec, req)

			ended := sr.Ended()[before:]
			if len(ended) != 1 {
				t.Fatalf("emitted %d spans, want 1", len(ended))
			}
			gotName := ended[0].Name()
			if gotName != "workflow.v1" {
				t.Fatalf("span name = %q, want %q", gotName, "workflow.v1")
			}
			if strings.Contains(gotName, "9f1c") || strings.Contains(gotName, "ARBITRARYMETHOD") {
				t.Fatalf("span name %q leaked raw path or unknown method", gotName)
			}
		})
	}
}

// TestCommitClaimFactsForwardsChildTraceparentAndTracestate proves that
// CommitClaimFacts injects a child W3C traceparent (same trace_id, new child
// span_id) and preserves tracestate on the forwarded request to core.
func TestCommitClaimFactsForwardsChildTraceparentAndTracestate(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	sr := installTestTracer(t)

	var (
		mu             sync.Mutex
		gotTraceparent string
		gotTracestate  string
	)
	coreSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotTraceparent = r.Header.Get("Traceparent")
		gotTracestate = r.Header.Get("Tracestate")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer coreSrv.Close()

	var logBuf bytes.Buffer
	rt, err := sdkotel.BootstrapService(context.Background(), sdkotel.ServiceConfig{
		ServiceName:            "workflow-claim-plane",
		ServiceNamespace:       "eshu",
		Component:              "claim-plane",
		RuntimeRole:            "serve",
		LogWriter:              &logBuf,
		DisableGlobalProviders: true,
	})
	if err != nil {
		t.Fatalf("BootstrapService: %v", err)
	}
	defer func() { _ = rt.Shutdown(context.Background()) }()

	srv, err := server.New(&fakeStore{}, rt.Logger)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	srv.SetCommitForwarder(coreSrv.URL, sdkotel.NewHTTPClient(&http.Client{Timeout: 30 * time.Second}))
	proxySrv := httptest.NewServer(srv.Handler())
	defer proxySrv.Close()

	const (
		inboundTraceID = "0af7651916cd43dd8448eb211c80319c"
		inboundSpanID  = "b7ad6b7169203331"
		inboundState   = "eshu=proxy-test"
	)
	now := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339Nano)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		proxySrv.URL+"/workflow.v1/CommitClaimFacts",
		strings.NewReader(commitBodyForTest(now, `{"fact_rows":[]}`)))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set(workflowv1.VersionHeader, "1")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", "00-"+inboundTraceID+"-"+inboundSpanID+"-01")
	req.Header.Set("tracestate", inboundState)

	resp, err := proxySrv.Client().Do(req)
	if err != nil {
		t.Fatalf("do CommitClaimFacts: %v", err)
	}
	status, _ := readAllForTest(t, resp)
	if status != http.StatusOK {
		t.Fatalf("CommitClaimFacts status = %d, want 200", status)
	}

	mu.Lock()
	tpHeader := gotTraceparent
	tsHeader := gotTracestate
	mu.Unlock()

	parts := strings.Split(tpHeader, "-")
	if len(parts) != 4 {
		t.Fatalf("forwarded traceparent = %q, want 4 hyphen-separated parts", tpHeader)
	}
	if parts[1] != inboundTraceID {
		t.Fatalf("forwarded trace_id = %q, want %q", parts[1], inboundTraceID)
	}
	if parts[2] == inboundSpanID || parts[2] == "" {
		t.Fatalf("forwarded span_id = %q, want new child span_id != %q", parts[2], inboundSpanID)
	}
	if tsHeader != inboundState {
		t.Fatalf("forwarded tracestate = %q, want %q", tsHeader, inboundState)
	}

	var commitSpanID trace.SpanID
	for _, sp := range sr.Ended() {
		if sp.Name() == "CommitClaimFacts" {
			commitSpanID = sp.SpanContext().SpanID()
		}
	}
	if !commitSpanID.IsValid() {
		t.Fatal("missing CommitClaimFacts span")
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(logBuf.String())), &entry); err != nil {
		t.Fatalf("unmarshal forward log: %v\nraw: %s", err, logBuf.String())
	}
	if entry["trace_id"] != inboundTraceID || entry["span_id"] != commitSpanID.String() {
		t.Fatalf("forward log correlation = (%v, %v), want (%s, %s)",
			entry["trace_id"], entry["span_id"], inboundTraceID, commitSpanID.String())
	}
}
