// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	sdkotel "github.com/eshu-hq/eshu-sdk/otel"
	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
	"github.com/eshu-hq/eshu-workflow/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// maxBodyBytes bounds one protocol request body.
const maxBodyBytes = 1 << 20

// ClaimStore is the storage surface the HTTP plane serves. The pgx store
// implements it; tests substitute a fake.
type ClaimStore interface {
	ClaimNext(ctx context.Context, selector workflowv1.ClaimSelector, now time.Time, leaseTTL time.Duration) (workflowv1.ClaimNextResponse, error)
	Heartbeat(ctx context.Context, mutation workflowv1.ClaimMutation) error
	Complete(ctx context.Context, mutation workflowv1.ClaimMutation) error
	Release(ctx context.Context, mutation workflowv1.ClaimMutation) error
	FailRetryable(ctx context.Context, mutation workflowv1.ClaimMutation) error
	FailTerminal(ctx context.Context, mutation workflowv1.ClaimMutation) error
	PinForCommit(ctx context.Context, req workflowv1.CommitPinRequest) (workflowv1.CommitPinResponse, error)
	// Control plane: the coordinator seams, served from the service's
	// own database. Handler names differ from store method names
	// (CreateRun served by CreateRun, ReconcileCollectorInstances by
	// ReconcileInstances), so the routes-served test pins identity.
	CreateRun(ctx context.Context, run workflowv1.Run) error
	Enqueue(ctx context.Context, items []workflowv1.WorkItem) (int, error)
	ReconcileInstances(ctx context.Context, now time.Time, desired []workflowv1.DesiredCollectorInstance) error
	UpsertCompleteness(ctx context.Context, states []workflowv1.CompletenessState) error
	ReconcileRuns(ctx context.Context, now time.Time) (int, error)
	Reap(ctx context.Context, asOf time.Time, limit int, requeueDelay time.Duration) ([]workflowv1.Claim, error)
	CheckPacing(ctx context.Context, kind, instance string, now time.Time) (workflowv1.ClaimPacingDecision, error)
	ReportProgress(ctx context.Context, req workflowv1.ReportRunProgressRequest) error
	GetRunStatus(ctx context.Context, runID string, now time.Time) (workflowv1.GetRunStatusResponse, error)
	ListRuns(ctx context.Context, req workflowv1.ListRunsRequest) (workflowv1.ListRunsResponse, error)
	GetCompleteness(ctx context.Context, runID string) ([]workflowv1.CompletenessState, error)
	ListInstances(ctx context.Context) ([]workflowv1.CollectorInstance, error)
	QueueDepth(ctx context.Context, now time.Time) (workflowv1.QueueDepthSnapshot, error)
	CoordinatorStatusSnapshot(ctx context.Context, req workflowv1.CoordinatorStatusSnapshotRequest, now time.Time) (workflowv1.CoordinatorStatusSnapshot, error)
}

// Server serves the 22 merged workflowv1 routes: the claim plane, the
// CommitClaimFacts proxy to core, the six control-plane coordinator
// seams, the report plane, and the read plane.
type Server struct {
	store       ClaimStore
	logger      *slog.Logger
	Instruments *telemetry.Instruments
	mux         *http.ServeMux
	patterns    map[string]struct{}
	// commitCoreURL and commitClient forward CommitClaimFacts bodies to
	// core byte-for-byte. Both unset is the dark default: the route
	// fails closed until the command configures a core target.
	commitCoreURL string
	commitClient  *http.Client
}

// CommitForwardTimeout bounds one proxied commit to core. It must stay
// longer than core's pin-deadline commit bound so a slow synchronous
// commit still answers through the proxy; the core lane owns the exact
// bound this timeout must exceed.
const CommitForwardTimeout = 120 * time.Second

// SetCommitForwarder configures the CommitClaimFacts proxy target. An
// empty or malformed URL leaves the forwarder unset: the route then
// fails closed instead of forwarding at an accidental target.
func (srv *Server) SetCommitForwarder(coreURL string, client *http.Client) {
	trimmed := strings.TrimRight(strings.TrimSpace(coreURL), "/")
	if trimmed == "" || client == nil {
		return
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return
	}
	srv.commitCoreURL = trimmed
	srv.commitClient = client
}

// New builds a server over store. A nil logger discards; instruments stay
// nil until the command assigns a registry-backed handle.
func New(store ClaimStore, logger *slog.Logger) (*Server, error) {
	if store == nil {
		return nil, fmt.Errorf("claim store is required")
	}
	srv := &Server{
		store:    store,
		logger:   telemetry.Logger(logger),
		mux:      http.NewServeMux(),
		patterns: make(map[string]struct{}, 22),
	}
	srv.handle("POST /workflow.v1/ClaimNext", srv.serveClaimNext)
	srv.handle("POST /workflow.v1/CheckClaimPacing", srv.serveCheckClaimPacing)
	srv.handle("POST /workflow.v1/HeartbeatClaim", srv.serveHeartbeat)
	srv.handle("POST /workflow.v1/CompleteClaim", srv.serveComplete)
	srv.handle("POST /workflow.v1/ReleaseClaim", srv.serveRelease)
	srv.handle("POST /workflow.v1/FailClaimRetryable", srv.serveFailRetryable)
	srv.handle("POST /workflow.v1/FailClaimTerminal", srv.serveFailTerminal)
	srv.handle("POST /workflow.v1/ValidateAndPinClaimForCommit", srv.servePin)
	srv.handle("POST /workflow.v1/CommitClaimFacts", srv.serveCommitClaimFacts)
	srv.handle("POST /workflow.v1/CreateRun", srv.serveCreateRun)
	srv.handle("POST /workflow.v1/EnqueueWorkItems", srv.serveEnqueueWorkItems)
	srv.handle("POST /workflow.v1/ReconcileCollectorInstances", srv.serveReconcileCollectorInstances)
	srv.handle("POST /workflow.v1/UpsertCompletenessStates", srv.serveUpsertCompletenessStates)
	srv.handle("POST /workflow.v1/ReconcileWorkflowRuns", srv.serveReconcileWorkflowRuns)
	srv.handle("POST /workflow.v1/ReapExpiredClaims", srv.serveReapExpiredClaims)
	srv.handle("POST /workflow.v1/ReportRunProgress", srv.serveReportProgress)
	srv.handle("POST /workflow.v1/GetRunStatus", srv.serveGetRunStatus)
	srv.handle("POST /workflow.v1/ListRuns", srv.serveListRuns)
	srv.handle("POST /workflow.v1/GetRunCompleteness", srv.serveGetRunCompleteness)
	srv.handle("POST /workflow.v1/ListCollectorInstances", srv.serveListInstances)
	srv.handle("POST /workflow.v1/QueueDepthSnapshot", srv.serveQueueDepth)
	srv.handle("POST /workflow.v1/CoordinatorStatusSnapshot", srv.serveCoordinatorStatusSnapshot)
	return srv, nil
}

func (srv *Server) handle(pattern string, fn http.HandlerFunc) {
	srv.patterns[pattern] = struct{}{}
	srv.mux.HandleFunc(pattern, fn)
}

// formatSpanName bounds server span cardinality to registered route patterns.
// Unmatched paths, unsupported HTTP methods, and ServeMux canonical redirects
// fall back to operation so raw request paths or arbitrary methods never mint
// span names.
func (srv *Server) formatSpanName(operation string, r *http.Request) string {
	if _, pattern := srv.mux.Handler(r); pattern != "" {
		if _, ok := srv.patterns[pattern]; ok {
			return pattern
		}
	}
	return operation
}

// Handler returns the protocol mux wrapped with OpenTelemetry HTTP
// instrumentation so inbound W3C trace context parents every operation
// span while health, readiness, and metrics paths remain excluded.
func (srv *Server) Handler() http.Handler {
	return sdkotel.WrapHTTPHandler(
		srv.mux,
		"workflow.v1",
		otelhttp.WithFilter(func(r *http.Request) bool {
			switch r.URL.Path {
			case "/healthz", "/readyz", "/metrics":
				return false
			default:
				return true
			}
		}),
		otelhttp.WithSpanNameFormatter(srv.formatSpanName),
	)
}

// request envelope for a handler invocation.
type invocation struct {
	ctx     context.Context
	writer  http.ResponseWriter
	request *http.Request
	start   time.Time
}

func (inv invocation) context() context.Context {
	if inv.ctx != nil {
		return inv.ctx
	}
	return inv.request.Context()
}

// begin enforces the version header before any store call. It reports
// whether the handler may proceed.
func (srv *Server) begin(writer http.ResponseWriter, request *http.Request, operation string) (invocation, bool) {
	inv := invocation{writer: writer, request: request, start: time.Now()}
	if err := workflowv1.CheckVersion(request.Header.Get(workflowv1.VersionHeader)); err != nil {
		srv.fail(inv, operation, err)
		return inv, false
	}
	return inv, true
}

// decode reads a required JSON body into value, bounded by the protocol
// body cap every pre-commit route shares.
func (srv *Server) decode(inv invocation, operation string, value any) bool {
	return srv.decodeWithLimit(inv, operation, value, maxBodyBytes)
}

// decodeWithLimit reads a required JSON body into value bounded by
// limit. Splitting the limit out keeps all 21 pre-commit routes on
// maxBodyBytes byte-for-byte while the commit proxy carries its own
// shared cap.
func (srv *Server) decodeWithLimit(inv invocation, operation string, value any, limit int64) bool {
	inv.request.Body = http.MaxBytesReader(inv.writer, inv.request.Body, limit)
	decoder := json.NewDecoder(inv.request.Body)
	if err := decoder.Decode(value); err != nil {
		srv.fail(inv, operation, &workflowv1.ProtocolError{
			Code:    workflowv1.CodeInvalid,
			Message: fmt.Sprintf("decode %s request: %v", operation, err),
		})
		return false
	}
	return true
}

// decodeOptional reads a body that may be absent (bodyless read routes).
func (srv *Server) decodeOptional(inv invocation, operation string, value any) bool {
	if inv.request.ContentLength == 0 {
		return true
	}
	return srv.decode(inv, operation, value)
}

// answer writes a 200 JSON body.
func (srv *Server) answer(inv invocation, operation string, value any) {
	inv.writer.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(inv.writer).Encode(value); err != nil {
		srv.logger.ErrorContext(inv.context(), "encode response",
			slog.String("operation", operation), slog.String("error", err.Error()))
	}
}

// fail maps an error to its contract status and envelope. Protocol errors
// keep their code; everything else is a 500 whose detail stays in the
// server log, never on the wire.
func (srv *Server) fail(inv invocation, operation string, err error) {
	var proto *workflowv1.ProtocolError
	if !errors.As(err, &proto) {
		srv.logger.ErrorContext(inv.context(), "protocol handler error",
			slog.String("operation", operation), slog.String("error", err.Error()))
		proto = &workflowv1.ProtocolError{Code: "internal", Message: "internal error"}
	}
	srv.Instruments.ObserveMutation(operation, proto.Code)
	inv.writer.Header().Set("Content-Type", "application/json")
	inv.writer.WriteHeader(proto.HTTPStatus())
	_ = json.NewEncoder(inv.writer).Encode(proto.Envelope())
}

// ack is the mutation acknowledgement body.
type ack struct {
	OK bool `json:"ok"`
}
