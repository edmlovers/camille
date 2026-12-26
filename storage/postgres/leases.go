package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

func lockCandidates(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	if err := storage.ValidateClaim(leaseOwner, queue, workflowNames); err != nil {
		return nil, describe("claim executions", err)
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}
	if limit <= 0 || len(workflowNames) == 0 {
		return nil, nil
	}
	var claimed []storage.ClaimedExecution
	err := s.inTx(ctx, "claim executions", func(tx pgx.Tx) error {
		ready, err := lockCandidates(ctx, tx, `
			SELECT id FROM camille_executions
			WHERE queue = $1 AND workflow_name = ANY($2)
				AND status IN ('pending', 'waiting')
				AND (wakeup_at <= $3 OR (status = 'pending' AND wakeup_at IS NULL))
			ORDER BY created_at, id
			LIMIT $4
			FOR UPDATE SKIP LOCKED`, queue, workflowNames, s.now(), limit)
		if err != nil || len(ready) == 0 {
			return err
		}
		now := s.now()
		rows, err := tx.Query(ctx, `
			WITH claimed AS (
				UPDATE camille_executions
				SET status = 'running', lease_owner = $2, lease_token = lease_token + 1, lease_expires_at = $3,
					wakeup_at = NULL, waiting_signal = '', version = version + 1, updated_at = $4
				WHERE id = ANY($1)
				RETURNING `+executionColumns+`
			)
			SELECT `+executionColumns+` FROM claimed ORDER BY created_at, id`,
			ready, leaseOwner, toStoredTime(now.Add(leaseTTL)), now)
		if err != nil {
			return err
		}
		claimed, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.ClaimedExecution, error) {
			exec, err := scanExecution(row)
			return storage.ClaimedExecution{Execution: exec}, err
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *Store) RecoverExpired(ctx context.Context, queue string, limit int) ([]storage.RecoveredExecution, error) {
	if err := storage.ValidateName(storage.NameQueue, queue); err != nil {
		return nil, describe("recover expired leases", err)
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}
	if limit <= 0 {
		return nil, nil
	}
	var recovered []storage.RecoveredExecution
	err := s.inTx(ctx, "recover expired leases", func(tx pgx.Tx) error {
		expired, err := lockCandidates(ctx, tx, `
			SELECT id FROM camille_executions
			WHERE queue = $1 AND status = 'running' AND lease_expires_at <= $2
			ORDER BY created_at, id
			LIMIT $3
			FOR UPDATE SKIP LOCKED`, queue, s.now(), limit)
		if err != nil || len(expired) == 0 {
			return err
		}
		rows, err := tx.Query(ctx, `
			WITH recovered AS (
				UPDATE camille_executions AS e
				SET status = outcome.status,
					attempt = CASE outcome.status WHEN 'canceled' THEN e.attempt ELSE e.attempt + 1 END,
					error = CASE outcome.status
						WHEN 'failed' THEN 'max execution attempts (' || e.max_attempts || ') exceeded after lease expiry'
						ELSE e.error END,
					lease_owner = '', lease_expires_at = NULL, wakeup_at = NULL, waiting_signal = '',
					version = e.version + 1, updated_at = $2
				FROM (
					SELECT id, CASE
						WHEN cancel_requested THEN 'canceled'
						WHEN max_attempts > 0 AND attempt + 1 >= max_attempts THEN 'failed'
						ELSE 'pending' END AS status
					FROM camille_executions WHERE id = ANY($1)
				) AS outcome
				WHERE e.id = outcome.id
				RETURNING e.id, e.workflow_name, e.status, e.attempt, e.created_at
			)
			SELECT id, workflow_name, status, attempt FROM recovered ORDER BY created_at, id`, expired, s.now())
		if err != nil {
			return err
		}
		recovered, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RecoveredExecution])
		return err
	})
	if err != nil {
		return nil, err
	}
	return recovered, nil
}

func (s *Store) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	if err := storage.ValidateName(storage.NameExecutionID, execID); err != nil {
		return describe("renew lease", err)
	}
	renewed, err := s.renewUncontendedLease(ctx, execID, leaseToken, leaseTTL)
	if err != nil {
		return describe("renew lease", err)
	}
	if renewed {
		return nil
	}
	return s.inTx(ctx, "renew lease", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, execID)
		if err != nil {
			return err
		}
		if !exec.IsLeasedUnder(leaseToken) {
			return storage.ErrStaleLease
		}
		if exec.CancelRequested {
			return storage.ErrExecutionCanceled
		}
		now := s.now()
		_, err = tx.Exec(ctx, "UPDATE camille_executions SET lease_expires_at = $2, updated_at = $3 WHERE id = $1",
			execID, toStoredTime(now.Add(leaseTTL)), now)
		return err
	})
}

func (s *Store) renewUncontendedLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) (bool, error) {
	now := s.now()
	tag, err := s.pool.Exec(ctx, `
		UPDATE camille_executions SET lease_expires_at = $3, updated_at = $4
		WHERE id = (
			SELECT id FROM camille_executions
			WHERE id = $1 AND status = 'running' AND lease_token = $2 AND NOT cancel_requested
			FOR UPDATE SKIP LOCKED
		)`, execID, leaseToken, toStoredTime(now.Add(leaseTTL)), now)
	return tag.RowsAffected() == 1, err
}
