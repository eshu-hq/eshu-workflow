// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-sdk/workflowv1"
)

const (
	maxRecentFailureWindowSeconds = math.MaxInt64 / int64(time.Second)

	// pendingRetentionDays mirrors Eshu core's 7-day active-pending retention
	// window. Keeping this window package-scoped here is deliberate for this
	// release until workflowv1.CoordinatorStatusSnapshotRequest carries a
	// retention window field.
	pendingRetentionDays = 7

	// activeCollectorInstancePendingGuard excludes pending rows whose owning
	// collector instance is disabled, not claiming, or deactivated.
	//
	// Using NOT EXISTS preserves parity with Eshu core: pending rows whose
	// collector_instance_id has not been reconciled into collector_instances
	// yet are deliberately retained for the pendingRetentionDays (7-day) grace
	// window so startup pending work is not hidden before ReconcileInstances
	// runs, and age out once older than pendingRetentionDays.
	//
	// Checking inst.deactivated_at IS NOT NULL is defence in depth:
	// ReconcileInstances clears deactivated_at on activation, so the branch
	// guards against any direct or partial state where deactivated_at remains
	// set alongside enabled=true and claims_enabled=true.
	activeCollectorInstancePendingGuard = `NOT EXISTS (
      SELECT 1
      FROM collector_instances AS inst
      WHERE inst.instance_id = workflow_work_items.collector_instance_id
        AND inst.collector_kind = workflow_work_items.collector_kind
        AND (
          NOT inst.enabled
          OR NOT inst.claims_enabled
          OR inst.deactivated_at IS NOT NULL
        )
    )`
)

var (
	// activePendingWorkItemPredicate restricts pending status aggregates to
	// rows within the pendingRetentionDays (7-day) active window whose
	// collector instance is not disabled, non-claiming, or deactivated.
	activePendingWorkItemPredicate = fmt.Sprintf(
		"COALESCE(visible_at, created_at) >= $1::timestamptz - INTERVAL '%d days'\n    AND %s",
		pendingRetentionDays,
		activeCollectorInstancePendingGuard,
	)

	coordinatorStatusCountsQuery = `
SELECT 'run' AS kind, status, COUNT(*)::BIGINT AS count
FROM workflow_runs
GROUP BY status
UNION ALL
SELECT 'work_item' AS kind, status, COUNT(*)::BIGINT AS count
FROM workflow_work_items
WHERE status <> 'pending'
   OR (` + activePendingWorkItemPredicate + `)
GROUP BY status
UNION ALL
SELECT 'completeness' AS kind, status, COUNT(*)::BIGINT AS count
FROM workflow_run_completeness
GROUP BY status
ORDER BY kind ASC, status ASC
`
	coordinatorSummaryScalarsQuery = `
SELECT
    (SELECT COUNT(*)::BIGINT
     FROM workflow_claims
     WHERE status = 'active') AS active_claim_count,
    (SELECT COUNT(*)::BIGINT
     FROM workflow_claims
     WHERE status = 'active'
       AND lease_expires_at < $1) AS overdue_claim_count,
    GREATEST(
      COALESCE(
        EXTRACT(
          EPOCH FROM (
            $1 - (
              SELECT MIN(COALESCE(visible_at, created_at))
              FROM workflow_work_items
              WHERE status = 'pending'
                AND ` + activePendingWorkItemPredicate + `
            )
          )
        )::DOUBLE PRECISION,
        0::DOUBLE PRECISION
      ),
      0::DOUBLE PRECISION
    ) AS oldest_pending_age_seconds,
    (SELECT COUNT(*)::BIGINT
     FROM workflow_runs
     WHERE status = 'failed'
       AND updated_at >= $2) AS recent_failed_runs,
    (SELECT COUNT(*)::BIGINT
     FROM workflow_run_completeness
     WHERE status = 'blocked'
       AND updated_at >= $2) AS recent_blocked_completeness,
    (SELECT COUNT(*)::BIGINT
     FROM workflow_work_items
     WHERE status IN ('failed_terminal', 'expired')
       AND updated_at >= $2) AS recent_terminal_work_items
`
	collectorBackpressureQuery = `
WITH workflow_collector_backpressure AS (
  SELECT
      collector_kind,
      collector_instance_id,
      source_system,
      COUNT(*) FILTER (WHERE status = 'pending')::BIGINT AS pending_count,
      COUNT(*) FILTER (WHERE status = 'claimed')::BIGINT AS claimed_count,
      COUNT(*) FILTER (
        WHERE status = 'failed_retryable'
           OR (status = 'pending' AND visible_at > $1)
      )::BIGINT AS retrying_count,
      COUNT(*) FILTER (WHERE status = 'failed_terminal')::BIGINT AS terminal_failed_count,
      COUNT(*) FILTER (WHERE status = 'expired')::BIGINT AS expired_count,
      GREATEST(
        COALESCE(
          EXTRACT(
            EPOCH FROM (
              $1 - (
                MIN(COALESCE(visible_at, created_at))
                  FILTER (WHERE status = 'pending')
              )
            )
          )::DOUBLE PRECISION,
          0::DOUBLE PRECISION
        ),
        0::DOUBLE PRECISION
      ) AS oldest_pending_age_seconds,
      GREATEST(
        COALESCE(
          EXTRACT(
            EPOCH FROM (
              $1 - (
                MIN(updated_at)
                  FILTER (
                    WHERE status = 'failed_retryable'
                       OR (status = 'pending' AND visible_at > $1)
                  )
              )
            )
          )::DOUBLE PRECISION,
          0::DOUBLE PRECISION
        ),
        0::DOUBLE PRECISION
      ) AS oldest_retry_age_seconds,
      GREATEST(
        COALESCE(
          EXTRACT(
            EPOCH FROM (
              (
                MIN(visible_at)
                  FILTER (
                    WHERE (status = 'failed_retryable' AND visible_at > $1)
                       OR (status = 'pending' AND visible_at > $1)
                  )
              ) - $1
            )
          )::DOUBLE PRECISION,
          0::DOUBLE PRECISION
        ),
        0::DOUBLE PRECISION
      ) AS next_retry_delay_seconds
  FROM workflow_work_items
  WHERE status IN ('pending', 'claimed', 'failed_retryable', 'failed_terminal', 'expired')
    AND (
      status <> 'pending'
      OR (` + activePendingWorkItemPredicate + `)
    )
  GROUP BY collector_kind, collector_instance_id, source_system
),
active_claims AS (
  SELECT
      item.collector_kind,
      item.collector_instance_id,
      item.source_system,
      COUNT(*)::BIGINT AS active_claim_count,
      COUNT(*) FILTER (WHERE claim.lease_expires_at < $1)::BIGINT AS overdue_claim_count,
      GREATEST(
        COALESCE(
          EXTRACT(EPOCH FROM ($1 - MIN(claim.claimed_at)))::DOUBLE PRECISION,
          0::DOUBLE PRECISION
        ),
        0::DOUBLE PRECISION
      ) AS oldest_claim_age_seconds
  FROM workflow_claims AS claim
  JOIN workflow_work_items AS item
    ON item.work_item_id = claim.work_item_id
  WHERE claim.status = 'active'
  GROUP BY item.collector_kind, item.collector_instance_id, item.source_system
)
SELECT
    COALESCE(work.collector_kind, claims.collector_kind) AS collector_kind,
    COALESCE(work.collector_instance_id, claims.collector_instance_id) AS collector_instance_id,
    COALESCE(work.source_system, claims.source_system) AS source_system,
    COALESCE(work.pending_count, 0)::BIGINT AS pending_count,
    COALESCE(work.claimed_count, 0)::BIGINT AS claimed_count,
    COALESCE(work.retrying_count, 0)::BIGINT AS retrying_count,
    COALESCE(work.terminal_failed_count, 0)::BIGINT AS terminal_failed_count,
    COALESCE(work.expired_count, 0)::BIGINT AS expired_count,
    COALESCE(claims.active_claim_count, 0)::BIGINT AS active_claim_count,
    COALESCE(claims.overdue_claim_count, 0)::BIGINT AS overdue_claim_count,
    COALESCE(work.oldest_pending_age_seconds, 0::DOUBLE PRECISION) AS oldest_pending_age_seconds,
    COALESCE(work.oldest_retry_age_seconds, 0::DOUBLE PRECISION) AS oldest_retry_age_seconds,
    COALESCE(claims.oldest_claim_age_seconds, 0::DOUBLE PRECISION) AS oldest_claim_age_seconds,
    COALESCE(work.next_retry_delay_seconds, 0::DOUBLE PRECISION) AS next_retry_delay_seconds
FROM workflow_collector_backpressure AS work
FULL OUTER JOIN active_claims AS claims
  ON claims.collector_kind = work.collector_kind
 AND claims.collector_instance_id = work.collector_instance_id
 AND claims.source_system = work.source_system
ORDER BY collector_kind ASC, collector_instance_id ASC, source_system ASC
`
	collectorBackpressureFailureClassQuery = `
SELECT
    collector_kind,
    collector_instance_id,
    source_system,
    BTRIM(last_failure_class) AS failure_class,
    COUNT(*)::BIGINT AS count
FROM workflow_work_items
WHERE (
    status IN ('failed_retryable', 'failed_terminal', 'expired')
    OR (
      status = 'pending'
      AND visible_at IS NOT NULL
      AND visible_at > $1
      AND ` + activeCollectorInstancePendingGuard + `
    )
  )
  AND NULLIF(BTRIM(COALESCE(last_failure_class, '')), '') IS NOT NULL
GROUP BY collector_kind, collector_instance_id, source_system, failure_class
ORDER BY collector_kind ASC, collector_instance_id ASC, source_system ASC, failure_class ASC
`
)

// CoordinatorStatusSnapshot returns every workflow-DB-owned coordinator
// status aggregate in one read-only call, so Eshu core builds status
// without reaching into the workflow database.
func (s *Store) CoordinatorStatusSnapshot(
	ctx context.Context,
	req workflowv1.CoordinatorStatusSnapshotRequest,
	now time.Time,
) (workflowv1.CoordinatorStatusSnapshot, error) {
	if err := req.Validate(); err != nil {
		return workflowv1.CoordinatorStatusSnapshot{}, staleAsInvalid(err)
	}
	asOf := now.UTC()
	windowSeconds := req.EffectiveRecentFailureWindowSeconds()
	if windowSeconds > maxRecentFailureWindowSeconds {
		return workflowv1.CoordinatorStatusSnapshot{}, staleAsInvalid(fmt.Errorf("recent_failure_window_seconds overflows duration"))
	}
	recentCutoff := asOf.Add(-time.Duration(windowSeconds) * time.Second)
	snap := workflowv1.CoordinatorStatusSnapshot{AsOf: asOf}

	steps := []func() error{
		func() (err error) {
			snap.CollectorInstances, err = s.ListInstances(ctx)
			return err
		},
		func() error { return s.loadCoordinatorStatusCounts(ctx, asOf, &snap) },
		func() error { return s.loadCoordinatorSummaryScalars(ctx, asOf, recentCutoff, windowSeconds, &snap) },
		func() (err error) {
			snap.CollectorBackpressure, err = s.readCollectorBackpressure(ctx, asOf)
			return err
		},
		func() (err error) {
			snap.UnresolvedTerminalFailures, err = s.readUnresolvedTerminalFailures(
				ctx, snap.CollectorInstances, req.TerminalFailureCutoffs, asOf)
			return err
		},
		func() (err error) {
			snap.RegistryCollectors, err = s.readRegistryCollectors(ctx, asOf)
			return err
		},
		func() (err error) {
			snap.RegistryMetadataTargets, err = s.readRegistryMetadataTargets(ctx, asOf)
			return err
		},
		func() error { return snap.Validate() },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return workflowv1.CoordinatorStatusSnapshot{}, err
		}
	}
	return snap, nil
}

func (s *Store) loadCoordinatorStatusCounts(
	ctx context.Context,
	asOf time.Time,
	snap *workflowv1.CoordinatorStatusSnapshot,
) error {
	rows, err := s.pool.Query(ctx, coordinatorStatusCountsQuery, asOf.UTC())
	if err != nil {
		return fmt.Errorf("read coordinator status counts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, status string
		var count int64
		if err := rows.Scan(&kind, &status, &count); err != nil {
			return fmt.Errorf("read coordinator status counts scan: %w", err)
		}
		entry := workflowv1.NamedCount{Name: status, Count: count}
		switch kind {
		case "run":
			snap.RunStatusCounts = append(snap.RunStatusCounts, entry)
		case "work_item":
			snap.WorkItemStatusCounts = append(snap.WorkItemStatusCounts, entry)
		case "completeness":
			snap.CompletenessCounts = append(snap.CompletenessCounts, entry)
		}
	}
	return wrapRowsErr("read coordinator status counts", rows.Err())
}

func (s *Store) loadCoordinatorSummaryScalars(
	ctx context.Context,
	asOf, recentCutoff time.Time,
	windowSeconds int64,
	snap *workflowv1.CoordinatorStatusSnapshot,
) error {
	recent := &workflowv1.CoordinatorRecentFailures{WindowSeconds: windowSeconds}
	if err := s.pool.QueryRow(ctx, coordinatorSummaryScalarsQuery, asOf, recentCutoff).Scan(
		&snap.ActiveClaims,
		&snap.OverdueClaims,
		&snap.OldestPendingAgeSeconds,
		&recent.FailedRuns,
		&recent.BlockedCompleteness,
		&recent.TerminalWorkItems,
	); err != nil {
		return fmt.Errorf("read coordinator summary scalars: %w", err)
	}
	snap.RecentFailures = recent
	return nil
}

func (s *Store) readCollectorBackpressure(
	ctx context.Context,
	asOf time.Time,
) ([]workflowv1.CollectorBackpressureRow, error) {
	rows, err := s.pool.Query(ctx, collectorBackpressureQuery, asOf)
	if err != nil {
		return nil, fmt.Errorf("read collector backpressure: %w", err)
	}
	defer rows.Close()

	var result []workflowv1.CollectorBackpressureRow
	byKey := map[string]int{}
	for rows.Next() {
		var row workflowv1.CollectorBackpressureRow
		var kind string
		if err := rows.Scan(
			&kind,
			&row.CollectorInstanceID,
			&row.SourceSystem,
			&row.Pending,
			&row.Claimed,
			&row.Retrying,
			&row.TerminalFailed,
			&row.Expired,
			&row.ActiveClaims,
			&row.OverdueClaims,
			&row.OldestPendingAgeSeconds,
			&row.OldestRetryAgeSeconds,
			&row.OldestClaimAgeSeconds,
			&row.NextRetryDelaySeconds,
		); err != nil {
			return nil, fmt.Errorf("read collector backpressure scan: %w", err)
		}
		row.CollectorKind = workflowv1.CollectorKind(kind)
		byKey[backpressureKey(kind, row.CollectorInstanceID, row.SourceSystem)] = len(result)
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read collector backpressure: %w", err)
	}
	if len(result) == 0 {
		return nil, nil
	}
	if err := s.attachCollectorBackpressureFailureClasses(ctx, asOf, result, byKey); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) attachCollectorBackpressureFailureClasses(
	ctx context.Context,
	asOf time.Time,
	rows []workflowv1.CollectorBackpressureRow,
	byKey map[string]int,
) error {
	classRows, err := s.pool.Query(ctx, collectorBackpressureFailureClassQuery, asOf)
	if err != nil {
		return fmt.Errorf("read collector backpressure failure classes: %w", err)
	}
	defer classRows.Close()

	for classRows.Next() {
		var kind, instanceID, sourceSystem, failureClass string
		var count int64
		if err := classRows.Scan(&kind, &instanceID, &sourceSystem, &failureClass, &count); err != nil {
			return fmt.Errorf("read collector backpressure failure classes scan: %w", err)
		}
		if idx, ok := byKey[backpressureKey(kind, instanceID, sourceSystem)]; ok {
			rows[idx].FailureClassCounts = append(rows[idx].FailureClassCounts, workflowv1.NamedCount{
				Name:  failureClass,
				Count: count,
			})
		}
	}
	return wrapRowsErr("read collector backpressure failure classes", classRows.Err())
}

func wrapRowsErr(op string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	return nil
}

func backpressureKey(kind, instanceID, sourceSystem string) string {
	return strings.TrimSpace(kind) + "\x00" + strings.TrimSpace(instanceID) + "\x00" + strings.TrimSpace(sourceSystem)
}
