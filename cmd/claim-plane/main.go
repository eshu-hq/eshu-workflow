// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	sdkotel "github.com/eshu-hq/eshu-sdk/otel"
	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
	"github.com/eshu-hq/eshu-workflow/internal/telemetry"
	"github.com/eshu-hq/eshu-workflow/server"
	claimstore "github.com/eshu-hq/eshu-workflow/store"
)

const (
	serviceName      = "workflow-claim-plane"
	serviceNamespace = "eshu"
	serviceComponent = "claim-plane"
	serviceRole      = "serve"
)

func bootstrapTelemetry(ctx context.Context, logWriter io.Writer) (*sdkotel.ServiceRuntime, error) {
	return sdkotel.BootstrapService(ctx, sdkotel.ServiceConfig{
		ServiceName:      serviceName,
		ServiceNamespace: serviceNamespace,
		ServiceVersion:   fmt.Sprintf("v%d", workflowv1.ProtocolVersion),
		Component:        serviceComponent,
		RuntimeRole:      serviceRole,
		LogWriter:        logWriter,
	})
}

type options struct {
	listen        string
	adminListen   string
	databaseURL   string
	coreCommitURL string
	reapInterval  time.Duration
	reapLimit     int
	requeueDelay  time.Duration
	quotas        string
	pacing        workflowv1.ClaimPacingConfig
	showVersion   bool
}

func parseFlags(args []string) (options, error) {
	var opts options
	fs := flag.NewFlagSet("claim-plane", flag.ContinueOnError)
	fs.StringVar(&opts.listen, "listen", ":8080", "protocol listener address")
	fs.StringVar(&opts.adminListen, "admin-listen", ":8081", "health and metrics listener address")
	fs.StringVar(&opts.databaseURL, "database-url", os.Getenv("CLAIMPLANE_DATABASE_URL"), "postgres DSN")
	fs.StringVar(&opts.coreCommitURL, "core-commit-url", os.Getenv("CLAIMPLANE_CORE_COMMIT_URL"), "core CommitClaimFacts base URL (unset keeps the route dark)")
	fs.DurationVar(&opts.reapInterval, "reap-interval", workflowv1.DefaultReapInterval(), "reaper tick interval")
	fs.IntVar(&opts.reapLimit, "reap-limit", workflowv1.DefaultExpiredClaimLimit(), "claims reaped per tick")
	fs.DurationVar(&opts.requeueDelay, "requeue-delay", workflowv1.DefaultExpiredClaimRequeueDelay(), "visibility delay for reaped items")
	fs.StringVar(&opts.quotas, "quotas", "", "per-kind hourly quotas as kind=n,kind=n")
	fs.Int64Var(&opts.pacing.DomainHigh, "pacing-domain-high", 0, "per-family pending high watermark")
	fs.Int64Var(&opts.pacing.DomainLow, "pacing-domain-low", 0, "per-family pending low watermark")
	fs.Int64Var(&opts.pacing.GlobalHigh, "pacing-global-high", 0, "global pending high watermark")
	fs.Int64Var(&opts.pacing.GlobalLow, "pacing-global-low", 0, "global pending low watermark")
	fs.DurationVar(&opts.pacing.GrantDelay, "pacing-grant-delay", 0, "backoff carried on paced grants")
	fs.DurationVar(&opts.pacing.MaxEngagement, "pacing-max-engagement", 0, "engagement bound before stuck raises")
	fs.DurationVar(&opts.pacing.DepthCacheTTL, "pacing-depth-cache-ttl", 0, "depth observation reuse window")
	fs.BoolVar(&opts.showVersion, "version", false, "print the binary version and exit")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if opts.showVersion {
		return opts, nil
	}
	if opts.databaseURL == "" {
		return opts, fmt.Errorf("database URL is required (--database-url or CLAIMPLANE_DATABASE_URL)")
	}
	if opts.reapInterval <= 0 {
		return opts, fmt.Errorf("reap interval must be positive")
	}
	if opts.reapLimit <= 0 {
		return opts, fmt.Errorf("reap limit must be positive")
	}
	return opts, nil
}

// validateCoreCommitURL fails fast on a malformed proxy target so the
// service never boots half-dark on a typo: an invalid non-empty URL is a
// startup error, while an empty URL keeps the route dark.
func validateCoreCommitURL(raw string) error {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return fmt.Errorf("invalid core commit URL %q", raw)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("invalid core commit URL %q: scheme must be http or https", raw)
	}
	return nil
}

func parseQuotas(raw string) (map[string]int, error) {
	quotas := map[string]int{}
	if strings.TrimSpace(raw) == "" {
		return quotas, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		kind, value, found := strings.Cut(entry, "=")
		if !found {
			return nil, fmt.Errorf("quota %q must be kind=n", entry)
		}
		limit, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || limit < 0 {
			return nil, fmt.Errorf("quota %q must be kind=n with a non-negative n", entry)
		}
		kind = strings.TrimSpace(kind)
		if kind == "" {
			return nil, fmt.Errorf("quota %q names no kind", entry)
		}
		quotas[kind] = limit
	}
	return quotas, nil
}

func run(ctx context.Context, rt *sdkotel.ServiceRuntime, opts options) error {
	logger := rt.Logger
	quotas, err := parseQuotas(opts.quotas)
	if err != nil {
		return err
	}
	if opts.coreCommitURL != "" {
		if err := validateCoreCommitURL(opts.coreCommitURL); err != nil {
			return err
		}
	}
	store, err := claimstore.Open(ctx, opts.databaseURL)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if err := store.Configure(claimstore.Config{Quotas: quotas, Pacing: opts.pacing, Logger: logger}); err != nil {
		return fmt.Errorf("configure: %w", err)
	}

	instruments := telemetry.NewInstruments(rt.Registry)
	srv, err := server.New(store, logger)
	if err != nil {
		return err
	}
	if opts.coreCommitURL != "" {
		srv.SetCommitForwarder(opts.coreCommitURL,
			sdkotel.NewHTTPClient(&http.Client{Timeout: server.CommitForwardTimeout}))
	}
	srv.Instruments = instruments
	store.Instruments = instruments

	protocol := &http.Server{
		Addr:              opts.listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	adminMux := http.NewServeMux()
	adminMux.Handle("/metrics", rt.MetricsHandler())
	adminMux.HandleFunc("/healthz", func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte("ok"))
	})
	adminMux.HandleFunc("/readyz", func(writer http.ResponseWriter, request *http.Request) {
		if err := store.PingTable(request.Context(), "workflow_claims"); err != nil {
			http.Error(writer, "not ready", http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte("ok"))
	})
	admin := &http.Server{
		Addr:              opts.adminListen,
		Handler:           adminMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	reaper := newReaper(store, instruments, logger, opts)
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go reaper.loop(ctx)

	errCh := make(chan error, 2)
	go func() {
		logger.Info("protocol listener started", slog.String("addr", opts.listen))
		if err := protocol.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("protocol listener: %w", err)
			return
		}
		errCh <- nil
	}()
	go func() {
		logger.Info("admin listener started", slog.String("addr", opts.adminListen))
		if err := admin.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("admin listener: %w", err)
			return
		}
		errCh <- nil
	}()

	// A listener that fails to bind reports on errCh before any signal; stop
	// the other listener and the reaper instead of idling half-up.
	var firstErr error
	received := 0
	select {
	case <-ctx.Done():
	case err := <-errCh:
		received++
		firstErr = err
		logger.Error("listener exited before shutdown", slog.Any("error", err))
		stop()
	}
	logger.Info("shutdown started")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = protocol.Shutdown(shutdownCtx)
	_ = admin.Shutdown(shutdownCtx)
	for ; received < 2; received++ {
		if err := <-errCh; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// reaperStore is the narrow tick surface the reaper needs: expiring
// stale claims, reconciling drained runs, and reading queue depth. The
// pgx store implements it; tests substitute a fake.
type reaperStore interface {
	Reap(ctx context.Context, asOf time.Time, limit int, requeueDelay time.Duration) ([]workflowv1.Claim, error)
	ReconcileRuns(ctx context.Context, now time.Time) (int, error)
	QueueDepth(ctx context.Context, now time.Time) (workflowv1.QueueDepthSnapshot, error)
}

// reaper expires stale claims and reconciles drained runs on a tick.
type reaper struct {
	store       reaperStore
	instruments *telemetry.Instruments
	logger      *slog.Logger
	interval    time.Duration
	limit       int
	delay       time.Duration
}

func newReaper(
	store reaperStore,
	instruments *telemetry.Instruments,
	logger *slog.Logger,
	opts options,
) *reaper {
	return &reaper{
		store: store, instruments: instruments, logger: logger,
		interval: opts.reapInterval, limit: opts.reapLimit, delay: opts.requeueDelay,
	}
}

func (r *reaper) loop(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			r.tick(ctx, now.UTC())
		}
	}
}

func (r *reaper) tick(ctx context.Context, now time.Time) {
	reaped, err := r.store.Reap(ctx, now, r.limit, r.delay)
	if err != nil {
		r.logger.ErrorContext(ctx, "reap tick", slog.String("error", err.Error()))
		return
	}
	if len(reaped) > 0 {
		expired, deadLettered := 0, 0
		for _, claim := range reaped {
			if claim.Status == workflowv1.ClaimStatusFailedTerminal {
				deadLettered++
			} else {
				expired++
			}
		}
		r.logger.InfoContext(ctx, "reaped expired claims",
			slog.Int("count", len(reaped)),
			slog.Int("expired", expired),
			slog.Int("dead_lettered", deadLettered))
	}
	r.instruments.ObserveReap(len(reaped))
	transitioned, err := r.store.ReconcileRuns(ctx, now)
	if err != nil {
		r.logger.ErrorContext(ctx, "reconcile tick", slog.String("error", err.Error()))
		return
	}
	if transitioned > 0 {
		r.logger.InfoContext(ctx, "reconciled runs", slog.Int("count", transitioned))
	}
	snapshot, err := r.store.QueueDepth(ctx, now)
	if err != nil {
		r.logger.ErrorContext(ctx, "depth tick", slog.String("error", err.Error()))
		return
	}
	for _, family := range snapshot.Families {
		r.instruments.ObserveDepth(string(family.CollectorKind), "pending", family.Pending)
		r.instruments.ObserveDepth(string(family.CollectorKind), "claimed", family.Claimed)
	}
}

func main() {
	os.Exit(runMain(os.Args[1:], os.Stdout))
}

func logShutdown(ctx context.Context, logger *slog.Logger, shutdown func(context.Context) error) {
	if err := shutdown(ctx); err != nil {
		logger.Warn("telemetry shutdown failed", slog.String("error", err.Error()))
	}
}

// runMain is the testable seam behind main: it returns the process exit
// code instead of exiting so tests can drive every branch.
func runMain(args []string, stdout *os.File) int {
	return runMainWithStderr(args, stdout, os.Stderr)
}

func runMainWithStderr(args []string, stdout *os.File, stderr io.Writer) int {
	opts, err := parseFlags(args)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "flag parse: %v\n", err)
		return 2
	}
	if opts.showVersion {
		if _, err := fmt.Fprintf(stdout, "claim-plane %d\n", workflowv1.ProtocolVersion); err != nil {
			_, _ = fmt.Fprintf(stderr, "print version: %v\n", err)
			return 1
		}
		return 0
	}
	rt, err := bootstrapTelemetry(context.Background(), os.Stdout)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "telemetry bootstrap: %v\n", err)
		return 1
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		logShutdown(ctx, rt.Logger, rt.Shutdown)
	}()
	if err := run(context.Background(), rt, opts); err != nil {
		rt.Logger.Error("claim-plane failed", slog.String("error", err.Error()))
		return 1
	}
	return 0
}
