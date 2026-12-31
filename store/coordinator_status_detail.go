// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

const (
	defaultTerminalFailureWindow = time.Duration(workflowv1.DefaultRecentFailureWindowSeconds) * time.Second
	terminalFailureWindowCycles  = 3

	// unresolvedTerminalFailuresQuery selects the newest unresolved
	// failed_terminal work item per (collector_kind, collector_instance_id,
	// scope_id, failure_class) inside each eligible instance's cutoff window,
	// alongside the latest completed updated_at strictly before observed_at
	// for the same target. Grouping by failure class is bounded and lossless
	// for core's client-side newest-unacknowledged determination: if an
	// acknowledgement covers the newest failure of a class on a scope, it
	// covers every older failure of that same class on that scope.
	unresolvedTerminalFailuresQuery = `
SELECT
    ranked.collector_kind,
    ranked.collector_instance_id,
    ranked.scope_id,
    ranked.work_item_id,
    COALESCE(ranked.last_failure_class, ''),
    COALESCE(ranked.last_failure_operation, ''),
    ranked.updated_at,
    (
        SELECT MAX(c.updated_at)
        FROM workflow_work_items AS c
        WHERE c.collector_kind = ranked.collector_kind
          AND c.collector_instance_id = ranked.collector_instance_id
          AND c.scope_id = ranked.scope_id
          AND c.status = 'completed'
          AND c.updated_at < ranked.updated_at
    ) AS prior_completed_at
FROM (
    SELECT DISTINCT ON (
        t.collector_kind,
        t.collector_instance_id,
        t.scope_id,
        COALESCE(t.last_failure_class, '')
    )
        t.collector_kind,
        t.collector_instance_id,
        t.scope_id,
        t.work_item_id,
        t.last_failure_class,
        t.last_failure_operation,
        t.updated_at
    FROM unnest($1::text[], $2::text[], $3::timestamptz[]) AS i(collector_kind, instance_id, cutoff)
    JOIN workflow_work_items AS t
      ON t.collector_kind = i.collector_kind
     AND t.collector_instance_id = i.instance_id
    WHERE t.status = 'failed_terminal'
      AND t.updated_at >= i.cutoff
      AND NOT EXISTS (
          SELECT 1
          FROM workflow_work_items AS s
          WHERE s.collector_kind = t.collector_kind
            AND s.collector_instance_id = t.collector_instance_id
            AND s.scope_id = t.scope_id
            AND s.status = 'completed'
            AND s.updated_at > t.updated_at
      )
    ORDER BY
        t.collector_kind,
        t.collector_instance_id,
        t.scope_id,
        COALESCE(t.last_failure_class, ''),
        t.updated_at DESC,
        t.work_item_id ASC
) AS ranked
ORDER BY
    ranked.collector_kind ASC,
    ranked.collector_instance_id ASC,
    ranked.updated_at DESC,
    ranked.work_item_id ASC
`
	registryCollectorFailureClassQuery = `
SELECT
    collector_kind,
    BTRIM(last_failure_class) AS failure_class,
    COUNT(*)::BIGINT AS count
FROM workflow_work_items
WHERE collector_kind IN ('oci_registry', 'package_registry')
  AND status IN ('failed_retryable', 'failed_terminal')
  AND NULLIF(BTRIM(COALESCE(last_failure_class, '')), '') IS NOT NULL
GROUP BY collector_kind, failure_class
ORDER BY collector_kind, failure_class
`
)

var (
	registryCollectorStatusQuery = `
WITH registry_kinds(collector_kind) AS (
    VALUES ('oci_registry'), ('package_registry')
),
instance_counts AS (
    SELECT
        collector_kind,
        COUNT(DISTINCT instance_id)
            FILTER (
                WHERE enabled = TRUE
                  AND deactivated_at IS NULL
            )::BIGINT AS configured_instances
    FROM collector_instances
    WHERE collector_kind IN ('oci_registry', 'package_registry')
    GROUP BY collector_kind
),
work_counts AS (
    SELECT
        collector_kind,
        COUNT(DISTINCT scope_id)
            FILTER (
                WHERE status IN ('claimed', 'failed_retryable')
                   OR (status = 'pending' AND ` + activePendingWorkItemPredicate + `)
            )::BIGINT AS active_scopes,
        COUNT(work_item_id)
            FILTER (
                WHERE status = 'completed'
                  AND updated_at >= $1::timestamptz - INTERVAL '24 hours'
            )::BIGINT AS recent_completed_generations,
        COUNT(work_item_id)
            FILTER (WHERE status = 'failed_retryable')::BIGINT AS retryable_failures,
        COUNT(work_item_id)
            FILTER (WHERE status = 'failed_terminal')::BIGINT AS terminal_failures
    FROM workflow_work_items
    WHERE collector_kind IN ('oci_registry', 'package_registry')
      AND status IN ('pending', 'claimed', 'failed_retryable', 'failed_terminal', 'completed')
      AND (status <> 'completed' OR updated_at >= $1::timestamptz - INTERVAL '24 hours')
    GROUP BY collector_kind
),
latest_completed AS (
    SELECT DISTINCT ON (collector_kind)
        collector_kind,
        updated_at AS last_completed_at
    FROM workflow_work_items
    WHERE collector_kind IN ('oci_registry', 'package_registry')
      AND status = 'completed'
    ORDER BY collector_kind, updated_at DESC
)
SELECT
    kinds.collector_kind,
    COALESCE(instance_counts.configured_instances, 0)::BIGINT AS configured_instances,
    COALESCE(work_counts.active_scopes, 0)::BIGINT AS active_scopes,
    COALESCE(work_counts.recent_completed_generations, 0)::BIGINT AS recent_completed_generations,
    latest_completed.last_completed_at,
    COALESCE(work_counts.retryable_failures, 0)::BIGINT AS retryable_failures,
    COALESCE(work_counts.terminal_failures, 0)::BIGINT AS terminal_failures
FROM registry_kinds AS kinds
LEFT JOIN instance_counts
  ON instance_counts.collector_kind = kinds.collector_kind
LEFT JOIN work_counts
  ON work_counts.collector_kind = kinds.collector_kind
LEFT JOIN latest_completed
  ON latest_completed.collector_kind = kinds.collector_kind
ORDER BY kinds.collector_kind
`
	registryMetadataTargetsQuery = `
SELECT
    NULLIF(BTRIM(claim_ecosystem), '') AS ecosystem,
    COUNT(*)::BIGINT AS planned,
    COUNT(*) FILTER (WHERE status = 'completed')::BIGINT AS completed,
    COUNT(*) FILTER (
        WHERE (
            status IN ('claimed', 'failed_retryable')
            OR (status = 'pending' AND ` + activePendingWorkItemPredicate + `)
        )
          AND updated_at < $1::timestamptz - INTERVAL '24 hours'
    )::BIGINT AS stale,
    COUNT(*) FILTER (WHERE status IN ('failed_retryable', 'failed_terminal'))::BIGINT AS failed,
    COUNT(*) FILTER (
        WHERE status IN ('failed_retryable', 'failed_terminal')
          AND NULLIF(BTRIM(COALESCE(last_failure_class, '')), '') = 'registry_rate_limited'
    )::BIGINT AS rate_limited
FROM workflow_work_items
WHERE collector_kind = 'package_registry'
  AND NULLIF(BTRIM(claim_ecosystem), '') IS NOT NULL
GROUP BY ecosystem
ORDER BY ecosystem ASC
`
)

func (s *Store) readUnresolvedTerminalFailures(
	ctx context.Context,
	instances []workflowv1.CollectorInstance,
	overrides []workflowv1.TerminalFailureCutoff,
	asOf time.Time,
) ([]workflowv1.UnresolvedTerminalFailure, error) {
	overrideByKey := make(map[string]time.Time, len(overrides))
	for _, cutoff := range overrides {
		overrideByKey[instanceCutoffKey(string(cutoff.CollectorKind), cutoff.InstanceID)] = cutoff.Cutoff.UTC()
	}

	kinds := make([]string, 0, len(instances))
	ids := make([]string, 0, len(instances))
	cutoffs := make([]time.Time, 0, len(instances))
	for _, inst := range instances {
		if !inst.Enabled || !inst.DeactivatedAt.IsZero() {
			continue
		}
		kind := string(inst.CollectorKind)
		cutoff, ok := overrideByKey[instanceCutoffKey(kind, inst.InstanceID)]
		if !ok {
			cutoff = deriveTerminalFailureCutoff(asOf, inst.Configuration)
		}
		kinds = append(kinds, kind)
		ids = append(ids, inst.InstanceID)
		cutoffs = append(cutoffs, cutoff)
	}
	if len(ids) == 0 {
		return nil, nil
	}

	rows, err := s.pool.Query(ctx, unresolvedTerminalFailuresQuery, kinds, ids, cutoffs)
	if err != nil {
		return nil, fmt.Errorf("read unresolved terminal failures: %w", err)
	}
	defer rows.Close()

	var failures []workflowv1.UnresolvedTerminalFailure
	for rows.Next() {
		var f workflowv1.UnresolvedTerminalFailure
		var kind string
		var priorCompletedAt *time.Time
		if err := rows.Scan(
			&kind,
			&f.InstanceID,
			&f.ScopeID,
			&f.WorkItemID,
			&f.FailureClass,
			&f.FailureOperation,
			&f.ObservedAt,
			&priorCompletedAt,
		); err != nil {
			return nil, fmt.Errorf("read unresolved terminal failures scan: %w", err)
		}
		f.CollectorKind = workflowv1.CollectorKind(kind)
		f.ObservedAt = f.ObservedAt.UTC()
		if priorCompletedAt != nil {
			f.PriorCompletedAt = priorCompletedAt.UTC()
		}
		failures = append(failures, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read unresolved terminal failures: %w", err)
	}
	return failures, nil
}

func instanceCutoffKey(kind, instanceID string) string {
	return strings.TrimSpace(kind) + "\x00" + strings.TrimSpace(instanceID)
}

func deriveTerminalFailureCutoff(asOf time.Time, configRaw string) time.Time {
	window := defaultTerminalFailureWindow
	if scanInterval := parseConfigScanInterval(configRaw); scanInterval > 0 {
		scaled := time.Duration(math.MaxInt64)
		if scanInterval <= scaled/terminalFailureWindowCycles {
			scaled = terminalFailureWindowCycles * scanInterval
		}
		if scaled > window {
			window = scaled
		}
	}
	return asOf.UTC().Add(-window)
}

func parseConfigScanInterval(configRaw string) time.Duration {
	trimmed := strings.TrimSpace(configRaw)
	if trimmed == "" {
		return 0
	}
	var cfg struct {
		ScanInterval any `json:"scan_interval"`
	}
	if err := json.Unmarshal([]byte(trimmed), &cfg); err != nil {
		return 0
	}
	raw, ok := cfg.ScanInterval.(string)
	if !ok {
		return 0
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

func (s *Store) readRegistryCollectors(
	ctx context.Context,
	asOf time.Time,
) ([]workflowv1.RegistryCollectorWorkCounts, error) {
	rows, err := s.pool.Query(ctx, registryCollectorStatusQuery, asOf)
	if err != nil {
		return nil, fmt.Errorf("read registry collector status: %w", err)
	}
	defer rows.Close()

	collectors := make([]workflowv1.RegistryCollectorWorkCounts, 0, 2)
	for rows.Next() {
		var row workflowv1.RegistryCollectorWorkCounts
		var kind string
		var lastCompletedAt *time.Time
		if err := rows.Scan(
			&kind,
			&row.ConfiguredInstances,
			&row.ActiveScopes,
			&row.RecentCompletedGenerations,
			&lastCompletedAt,
			&row.RetryableFailures,
			&row.TerminalFailures,
		); err != nil {
			return nil, fmt.Errorf("read registry collector status scan: %w", err)
		}
		row.CollectorKind = workflowv1.CollectorKind(strings.TrimSpace(kind))
		if lastCompletedAt != nil {
			row.LastCompletedAt = lastCompletedAt.UTC()
		}
		collectors = append(collectors, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read registry collector status: %w", err)
	}

	failureCounts, err := s.readRegistryCollectorFailureClasses(ctx)
	if err != nil {
		return nil, err
	}
	for i := range collectors {
		collectors[i].FailureClassCounts = failureCounts[string(collectors[i].CollectorKind)]
	}
	return collectors, nil
}

func (s *Store) readRegistryCollectorFailureClasses(
	ctx context.Context,
) (map[string][]workflowv1.NamedCount, error) {
	rows, err := s.pool.Query(ctx, registryCollectorFailureClassQuery)
	if err != nil {
		return nil, fmt.Errorf("read registry collector failure classes: %w", err)
	}
	defer rows.Close()

	counts := map[string][]workflowv1.NamedCount{}
	for rows.Next() {
		var kind, failureClass string
		var count int64
		if err := rows.Scan(&kind, &failureClass, &count); err != nil {
			return nil, fmt.Errorf("read registry collector failure classes scan: %w", err)
		}
		counts[strings.TrimSpace(kind)] = append(counts[strings.TrimSpace(kind)], workflowv1.NamedCount{
			Name:  strings.TrimSpace(failureClass),
			Count: count,
		})
	}
	return counts, wrapRowsErr("read registry collector failure classes", rows.Err())
}

func (s *Store) readRegistryMetadataTargets(
	ctx context.Context,
	asOf time.Time,
) ([]workflowv1.RegistryMetadataEcosystemCounts, error) {
	rows, err := s.pool.Query(ctx, registryMetadataTargetsQuery, asOf)
	if err != nil {
		return nil, fmt.Errorf("read registry metadata targets: %w", err)
	}
	defer rows.Close()

	var targets []workflowv1.RegistryMetadataEcosystemCounts
	for rows.Next() {
		var row workflowv1.RegistryMetadataEcosystemCounts
		if err := rows.Scan(
			&row.Ecosystem,
			&row.Planned,
			&row.Completed,
			&row.Stale,
			&row.Failed,
			&row.RateLimited,
		); err != nil {
			return nil, fmt.Errorf("read registry metadata targets scan: %w", err)
		}
		row.Ecosystem = strings.TrimSpace(row.Ecosystem)
		targets = append(targets, row)
	}
	return targets, wrapRowsErr("read registry metadata targets", rows.Err())
}
