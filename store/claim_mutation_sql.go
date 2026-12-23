// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package claimstore

// releaseClaimQuery gives up the live epoch without recording failure.
// $1 now, $2 lease_expires_at (NULL release), $3 fencing, $4 owner,
// $5 claim_id, $6 work_item_id.
const releaseClaimQuery = `
WITH candidate AS (
    SELECT item.work_item_id
    FROM workflow_work_items AS item
    JOIN workflow_claims AS claim
      ON claim.claim_id = $5
     AND claim.work_item_id = item.work_item_id
    WHERE item.work_item_id = $6
      AND item.current_claim_id = $5
      AND item.current_fencing_token = $3
      AND item.current_owner_id = $4
      AND item.status = 'claimed'
      AND claim.fencing_token = $3
      AND claim.owner_id = $4
      AND claim.status = 'active'
    FOR UPDATE OF item, claim
),
updated_claim AS (
    UPDATE workflow_claims AS claim
    SET status = 'released',
        finished_at = $1,
        updated_at = $1
    FROM candidate
    WHERE claim.claim_id = $5
      AND claim.work_item_id = candidate.work_item_id
    RETURNING claim.claim_id
)
UPDATE workflow_work_items AS item
SET status = 'pending',
    current_claim_id = NULL,
    current_owner_id = NULL,
    lease_expires_at = $2,
    visible_at = $1,
    updated_at = $1,
    last_failure_class = NULL,
    last_failure_message = NULL,
    last_failure_operation = NULL,
    last_failure_status_code = NULL,
    last_failure_terminal = NULL
FROM candidate
WHERE item.work_item_id = candidate.work_item_id
  AND EXISTS (SELECT 1 FROM updated_claim)
`

// failureClassAttemptBudgetExhausted stamps a retryable failure the store
// escalated to terminal because the work item reached its attempt budget.
// It stays internal to this package: the protocol surface does not name
// store-side escalation classes.
const failureClassAttemptBudgetExhausted = "attempt_budget_exhausted"

// failureClassExpiredLeaseBudgetExhausted stamps an expired-lease reap
// the store escalated to terminal because the work item reached its
// reap requeue budget. It stays internal to this package: the
// protocol surface does not name store-side escalation classes.
const failureClassExpiredLeaseBudgetExhausted = "expired_lease_budget_exhausted"

// failRetryableFallbackClass stamps a retryable failure that arrived with
// a blank failure class.
const failRetryableFallbackClass = "retryable"

// failRetryableFallbackMessage stamps a retryable failure that arrived
// with a blank failure message. It is bounded and carries no scopes,
// claim IDs, URLs, or secrets.
const failRetryableFallbackMessage = "retryable claim failure recorded without caller telemetry"

// failClaimRetryableQuery ends the epoch retryable and requeues the item,
// with three store-side guards mirrored from the in-tree statement:
//
//   - Blank caller telemetry falls back to bounded non-empty values: the
//     requeue leg coalesces the blank-tolerant $7/$8 caller values onto
//     the $14/$15 fallbacks instead of NULL, so a caller that omits
//     FailureClass/FailureMessage no longer leaves empty failure
//     telemetry behind. Non-empty caller values pass through untouched
//     beyond BTRIM's space-only trim.
//   - A caller VisibleAt at or before ObservedAt yields to an atomic
//     SQL-side exponential backoff floor from the locked attempt count
//     (min(1s * 2^(attempt-1), 1h)), so a zero VisibleAt parks the item
//     1s out instead of requeueing it immediately visible. A strictly
//     future caller VisibleAt ($2 > $1) is honored unchanged, including
//     sub-second horizons.
//   - The candidate splits on the bound attempt budget ($12): below the
//     budget the item requeues to pending, at or past it the claim and
//     the item dead-letter atomically to failed_terminal with $13 and
//     failure_terminal, preserving item.visible_at and
//     current_fencing_token for the replay gate.
//
// The claim legs stay split CTEs, but the work item row is written
// exactly once, by the final UPDATE with CASE branches: a CTE-plus-main
// double write of the same row reports rows-affected 0, which would fake
// every success as a fenced-away epoch. The EXISTS gate on updated_claim
// keeps the pre-guard shape: the item moves only when the claim moved.
//
// $1 now, $2 visible_at, $3 fencing, $4 owner, $5 claim_id,
// $6 work_item_id, $7 failure_class, $8 failure_message,
// $9 failure_operation, $10 failure_status_code, $11 failure_terminal,
// $12 max attempts, $13 attempt-budget-exhausted class, $14 fallback
// class, $15 fallback message.
const failClaimRetryableQuery = `
WITH candidate AS (
    SELECT item.work_item_id, item.attempt_count AS work_attempt_count
    FROM workflow_work_items AS item
    JOIN workflow_claims AS claim
      ON claim.claim_id = $5
     AND claim.work_item_id = item.work_item_id
    WHERE item.work_item_id = $6
      AND item.current_claim_id = $5
      AND item.current_fencing_token = $3
      AND item.current_owner_id = $4
      AND item.status = 'claimed'
      AND claim.fencing_token = $3
      AND claim.owner_id = $4
      AND claim.status = 'active'
    FOR UPDATE OF item, claim
),
requeue_candidate AS (
    SELECT * FROM candidate WHERE work_attempt_count < $12
),
deadletter_candidate AS (
    SELECT * FROM candidate WHERE work_attempt_count >= $12
),
updated_claim_requeue AS (
    UPDATE workflow_claims AS claim
    SET status = 'failed_retryable',
        finished_at = $1,
        failure_class = COALESCE(NULLIF(BTRIM($7), ''), $14),
        failure_message = COALESCE(NULLIF(BTRIM($8), ''), $15),
        failure_operation = NULLIF($9, ''),
        failure_status_code = NULLIF($10, 0),
        failure_terminal = $11,
        updated_at = $1
    FROM requeue_candidate
    WHERE claim.claim_id = $5
      AND claim.work_item_id = requeue_candidate.work_item_id
    RETURNING claim.claim_id
),
updated_claim_deadletter AS (
    UPDATE workflow_claims AS claim
    SET status = 'failed_terminal',
        finished_at = $1,
        failure_class = $13,
        failure_message = COALESCE(NULLIF(BTRIM($8), ''), 'retryable claim failures exhausted retry budget ' || $12::text || ' at attempt ' || deadletter_candidate.work_attempt_count::text),
        failure_operation = NULLIF($9, ''),
        failure_status_code = NULLIF($10, 0),
        failure_terminal = TRUE,
        updated_at = $1
    FROM deadletter_candidate
    WHERE claim.claim_id = $5
      AND claim.work_item_id = deadletter_candidate.work_item_id
    RETURNING claim.claim_id
),
updated_claim AS (
    SELECT * FROM updated_claim_requeue
    UNION ALL
    SELECT * FROM updated_claim_deadletter
)
UPDATE workflow_work_items AS item
SET status = CASE WHEN candidate.work_attempt_count >= $12 THEN 'failed_terminal' ELSE 'pending' END,
    current_claim_id = NULL,
    current_owner_id = NULL,
    lease_expires_at = NULL,
    visible_at = CASE WHEN candidate.work_attempt_count >= $12 THEN item.visible_at WHEN $2 > $1 THEN $2 ELSE $1 + make_interval(secs => LEAST(3600, 1 << LEAST(GREATEST(candidate.work_attempt_count, 1) - 1, 30))) END,
    updated_at = $1,
    last_failure_class = CASE WHEN candidate.work_attempt_count >= $12 THEN $13 ELSE COALESCE(NULLIF(BTRIM($7), ''), $14) END,
    last_failure_message = CASE WHEN candidate.work_attempt_count >= $12 THEN COALESCE(NULLIF(BTRIM($8), ''), 'retryable claim failures exhausted retry budget ' || $12::text || ' at attempt ' || candidate.work_attempt_count::text) ELSE COALESCE(NULLIF(BTRIM($8), ''), $15) END,
    last_failure_operation = NULLIF($9, ''),
    last_failure_status_code = NULLIF($10, 0),
    last_failure_terminal = CASE WHEN candidate.work_attempt_count >= $12 THEN TRUE ELSE $11 END
FROM candidate
WHERE item.work_item_id = candidate.work_item_id
  AND EXISTS (SELECT 1 FROM updated_claim)
`

// failClaimTerminalQuery ends the epoch terminal without requeueing.
const failClaimTerminalQuery = `
WITH candidate AS (
    SELECT item.work_item_id
    FROM workflow_work_items AS item
    JOIN workflow_claims AS claim
      ON claim.claim_id = $4
     AND claim.work_item_id = item.work_item_id
    WHERE item.work_item_id = $5
      AND item.current_claim_id = $4
      AND item.current_fencing_token = $2
      AND item.current_owner_id = $3
      AND item.status = 'claimed'
      AND claim.fencing_token = $2
      AND claim.owner_id = $3
      AND claim.status = 'active'
    FOR UPDATE OF item, claim
),
updated_claim AS (
    UPDATE workflow_claims AS claim
    SET status = 'failed_terminal',
        finished_at = $1,
        failure_class = NULLIF($6, ''),
        failure_message = NULLIF($7, ''),
        failure_operation = NULLIF($8, ''),
        failure_status_code = NULLIF($9, 0),
        failure_terminal = $10,
        updated_at = $1
    FROM candidate
    WHERE claim.claim_id = $4
      AND claim.work_item_id = candidate.work_item_id
    RETURNING claim.claim_id
)
UPDATE workflow_work_items AS item
SET status = 'failed_terminal',
    current_claim_id = NULL,
    current_owner_id = NULL,
    lease_expires_at = NULL,
    updated_at = $1,
    last_failure_class = NULLIF($6, ''),
    last_failure_message = NULLIF($7, ''),
    last_failure_operation = NULLIF($8, ''),
    last_failure_status_code = NULLIF($9, 0),
    last_failure_terminal = $10
FROM candidate
WHERE item.work_item_id = candidate.work_item_id
  AND EXISTS (SELECT 1 FROM updated_claim)
`

// reapExpiredClaimsQuery expires stale active claims and requeues
// their work below the reap budget; at or past it, the claim and the
// item dead-letter atomically to failed_terminal with $5 and
// failure_terminal, preserving current_fencing_token for the fence
// gate. The pin guard is the CommitPin contract: a claim whose
// commit_pinned_until still covers the reap clock is never expired
// (and therefore never dead-lettered), replacing the in-transaction
// heartbeat the in-tree path relied on. Each returned claim carries
// expired or failed_terminal so callers can tell requeues from
// dead-letters without a second read.
//
// $1 reap clock, $2 limit, $3 requeue visible_at, $4 expired-lease
// max requeues, $5 exhausted-budget failure class.
const reapExpiredClaimsQuery = `
WITH candidate AS (
    SELECT
        claim.claim_id,
        claim.work_item_id,
        claim.fencing_token,
        claim.owner_id,
        claim.claimed_at,
        claim.heartbeat_at,
        claim.lease_expires_at,
        claim.created_at,
        item.attempt_count AS work_attempt_count
    FROM workflow_claims AS claim
    JOIN workflow_work_items AS item
      ON item.work_item_id = claim.work_item_id
    WHERE claim.status = 'active'
      AND claim.lease_expires_at < $1
      AND (claim.commit_pinned_until IS NULL OR claim.commit_pinned_until <= $1)
      AND item.current_claim_id = claim.claim_id
      AND item.current_fencing_token = claim.fencing_token
      AND item.current_owner_id = claim.owner_id
      AND item.status = 'claimed'
    ORDER BY claim.lease_expires_at ASC, claim.claim_id ASC
    LIMIT $2
    FOR UPDATE OF claim, item SKIP LOCKED
),
requeue_candidate AS (
    SELECT * FROM candidate WHERE work_attempt_count < $4
),
deadletter_candidate AS (
    SELECT * FROM candidate WHERE work_attempt_count >= $4
),
updated_claim_requeue AS (
    UPDATE workflow_claims AS claim
    SET status = 'expired',
        finished_at = $1,
        updated_at = $1
    FROM requeue_candidate
    WHERE claim.claim_id = requeue_candidate.claim_id
    RETURNING
        requeue_candidate.claim_id,
        requeue_candidate.work_item_id,
        requeue_candidate.fencing_token,
        requeue_candidate.owner_id,
        'expired' AS status,
        requeue_candidate.claimed_at,
        requeue_candidate.heartbeat_at,
        requeue_candidate.lease_expires_at,
        requeue_candidate.created_at,
        $1 AS updated_at
),
updated_claim_deadletter AS (
    UPDATE workflow_claims AS claim
    SET status = 'failed_terminal',
        finished_at = $1,
        failure_class = $5,
        failure_message = 'expired lease requeues exhausted budget ' || $4::text || ': attempt ' || deadletter_candidate.work_attempt_count::text || ' without a returned failure',
        failure_operation = 'lease_expired',
        failure_terminal = TRUE,
        updated_at = $1
    FROM deadletter_candidate
    WHERE claim.claim_id = deadletter_candidate.claim_id
    RETURNING
        deadletter_candidate.claim_id,
        deadletter_candidate.work_item_id,
        deadletter_candidate.fencing_token,
        deadletter_candidate.owner_id,
        'failed_terminal' AS status,
        deadletter_candidate.claimed_at,
        deadletter_candidate.heartbeat_at,
        deadletter_candidate.lease_expires_at,
        deadletter_candidate.created_at,
        $1 AS updated_at
),
updated_claim AS (
    SELECT * FROM updated_claim_requeue
    UNION ALL
    SELECT * FROM updated_claim_deadletter
)
,
updated_item_requeue AS (
UPDATE workflow_work_items AS item
SET status = 'pending',
    current_claim_id = NULL,
    current_owner_id = NULL,
    lease_expires_at = NULL,
    visible_at = $3,
    updated_at = $1
FROM requeue_candidate
WHERE item.work_item_id = requeue_candidate.work_item_id
  AND item.current_claim_id = requeue_candidate.claim_id
  AND item.current_fencing_token = requeue_candidate.fencing_token
  AND item.current_owner_id = requeue_candidate.owner_id
  AND item.status = 'claimed'
RETURNING item.work_item_id
),
updated_item_deadletter AS (
UPDATE workflow_work_items AS item
SET status = 'failed_terminal',
    current_claim_id = NULL,
    current_owner_id = NULL,
    lease_expires_at = NULL,
    updated_at = $1,
    last_failure_class = $5,
    last_failure_message = 'expired lease requeues exhausted budget ' || $4::text || ': attempt ' || deadletter_candidate.work_attempt_count::text || ' without a returned failure',
    last_failure_operation = 'lease_expired',
    last_failure_terminal = TRUE
FROM deadletter_candidate
WHERE item.work_item_id = deadletter_candidate.work_item_id
  AND item.current_claim_id = deadletter_candidate.claim_id
  AND item.current_fencing_token = deadletter_candidate.fencing_token
  AND item.current_owner_id = deadletter_candidate.owner_id
  AND item.status = 'claimed'
RETURNING item.work_item_id
),
updated_item AS (
    SELECT * FROM updated_item_requeue
    UNION ALL
    SELECT * FROM updated_item_deadletter
)
SELECT
    updated_claim.claim_id,
    updated_claim.work_item_id,
    updated_claim.fencing_token,
    updated_claim.owner_id,
    updated_claim.status,
    updated_claim.claimed_at,
    updated_claim.heartbeat_at,
    updated_claim.lease_expires_at,
    updated_claim.created_at,
    updated_claim.updated_at
FROM updated_claim
JOIN updated_item ON updated_item.work_item_id = updated_claim.work_item_id
`
