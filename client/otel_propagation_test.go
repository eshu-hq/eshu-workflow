// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package client_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	sdkotel "github.com/eshu-hq/eshu-sdk/otel"
	"github.com/eshu-hq/eshu-workflow/client"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestClientInjectsTraceparentAndTracestate proves outbound workflow.v1
// requests carry W3C traceparent and tracestate headers derived from the
// caller's active span context.
func TestClientInjectsTraceparentAndTracestate(t *testing.T) {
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

	var (
		mu             sync.Mutex
		gotTraceparent string
		gotTracestate  string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotTraceparent = r.Header.Get("Traceparent")
		gotTracestate = r.Header.Get("Tracestate")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"families":[],"as_of":"2026-01-01T00:00:00Z"}`))
	}))
	defer srv.Close()

	plane, err := client.New(srv.URL)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ts, err := trace.ParseTraceState("eshu=client-prop")
	if err != nil {
		t.Fatalf("ParseTraceState: %v", err)
	}
	parentTraceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("TraceIDFromHex: %v", err)
	}
	parentSpanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("SpanIDFromHex: %v", err)
	}
	parentSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    parentTraceID,
		SpanID:     parentSpanID,
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), parentSC)
	ctx, span := tp.Tracer("client-test").Start(ctx, "coordinator.reconcile")
	defer span.End()

	if _, err := plane.QueueDepthSnapshot(ctx); err != nil {
		t.Fatalf("QueueDepthSnapshot: %v", err)
	}

	mu.Lock()
	tpHeader := gotTraceparent
	tsHeader := gotTracestate
	mu.Unlock()

	parts := strings.Split(tpHeader, "-")
	if len(parts) != 4 {
		t.Fatalf("outbound traceparent = %q, want 4 hyphen-separated parts", tpHeader)
	}
	if parts[1] != parentTraceID.String() {
		t.Fatalf("outbound trace_id = %q, want %q", parts[1], parentTraceID.String())
	}
	if parts[2] == parentSpanID.String() || parts[2] == "" {
		t.Fatalf("outbound span_id = %q, want child span_id != %q", parts[2], parentSpanID.String())
	}
	if tsHeader != "eshu=client-prop" {
		t.Fatalf("outbound tracestate = %q, want eshu=client-prop", tsHeader)
	}
}
