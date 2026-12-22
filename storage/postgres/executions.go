package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

const executionColumns = `id, workflow_name, queue, idempotency_key, status, version,
	lease_owner, lease_token, lease_expires_at, wakeup_at, waiting_signal,
	attempt, max_attempts, cancel_requested, last_commit_id,
	input, output, error, created_at, updated_at`

func scanExecution(row pgx.CollectableRow) (storage.Execution, error) {
	var e storage.Execution
	err := row.Scan(&e.ID, &e.WorkflowName, &e.Queue, &e.IdempotencyKey, &e.Status, &e.Version,
		&e.LeaseOwner, &e.LeaseToken, &e.LeaseExpiresAt, &e.WakeupAt, &e.WaitingSignal,
		&e.Attempt, &e.MaxAttempts, &e.CancelRequested, &e.LastCommitID,
		&e.Input, &e.Output, &e.Error, &e.CreatedAt, &e.UpdatedAt)
	if err != nil {
		return storage.Execution{}, err
	}
	e.LeaseExpiresAt = toStoredTimePtr(e.LeaseExpiresAt)
	e.WakeupAt = toStoredTimePtr(e.WakeupAt)
	e.CreatedAt = toStoredTime(e.CreatedAt)
	e.UpdatedAt = toStoredTime(e.UpdatedAt)
	return e, nil
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryExecution(ctx context.Context, q querier, sql string, args ...any) (storage.Execution, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return storage.Execution{}, err
	}
	exec, err := pgx.CollectExactlyOneRow(rows, scanExecution)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.Execution{}, storage.ErrNotFound
	}
	return exec, err
}

func getExecution(ctx context.Context, q querier, execID string) (storage.Execution, error) {
	return queryExecution(ctx, q, "SELECT "+executionColumns+" FROM camille_executions WHERE id = $1", execID)
}

func insertExecutionIfAbsent(ctx context.Context, tx pgx.Tx, exec storage.Execution, now time.Time) (storage.Execution, error) {
	if exec.Status == "" {
		exec.Status = storage.StatusPending
	}
	if exec.Version == 0 {
		exec.Version = 1
	}
	if exec.CreatedAt.IsZero() {
		exec.CreatedAt = now
	}
	return queryExecution(ctx, tx, `
		INSERT INTO camille_executions (`+executionColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
		ON CONFLICT (id) DO NOTHING
		RETURNING `+executionColumns,
		exec.ID, exec.WorkflowName, exec.Queue, exec.IdempotencyKey, exec.Status, exec.Version,
		exec.LeaseOwner, exec.LeaseToken, toStoredTimePtr(exec.LeaseExpiresAt), toStoredTimePtr(exec.WakeupAt), exec.WaitingSignal,
		exec.Attempt, exec.MaxAttempts, exec.CancelRequested, exec.LastCommitID,
		exec.Input, exec.Output, exec.Error, toStoredTime(exec.CreatedAt), now)
}

func (s *Store) CreateExecution(ctx context.Context, exec storage.Execution) (storage.Execution, bool, error) {
	exec, err := exec.WithResolvedIdentity()
	if err != nil {
		return storage.Execution{}, false, err
	}
	if err := checkPayloadSize(exec.Input, exec.Output); err != nil {
		return storage.Execution{}, false, describe("create execution", err)
	}
	var stored storage.Execution
	var created bool
	err = s.inTx(ctx, "create execution", func(tx pgx.Tx) error {
		for {
			stored, err = insertExecutionIfAbsent(ctx, tx, exec, s.now())
			if !errors.Is(err, storage.ErrNotFound) {
				created = err == nil
				return err
			}
			stored, err = getExecution(ctx, tx, exec.ID)
			if !errors.Is(err, storage.ErrNotFound) {
				return err
			}
		}
	})
	if err != nil {
		return storage.Execution{}, false, err
	}
	return stored, created, nil
}

func (s *Store) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	exec, err := getExecution(ctx, s.pool, execID)
	return exec, describe("get execution", err)
}

func (s *Store) ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error) {
	var conditions []string
	var args []any
	placeholder := func(value any) string {
		args = append(args, value)
		return "$" + strconv.Itoa(len(args))
	}
	if filter.Queue != "" {
		conditions = append(conditions, "queue = "+placeholder(filter.Queue))
	}
	if filter.Status != "" {
		conditions = append(conditions, "status = "+placeholder(filter.Status))
	}
	if filter.WorkflowName != "" {
		conditions = append(conditions, "workflow_name = "+placeholder(filter.WorkflowName))
	}

	sql := "SELECT " + executionColumns + " FROM camille_executions"
	if len(conditions) > 0 {
		sql += " WHERE " + strings.Join(conditions, " AND ")
	}
	sql += " ORDER BY created_at DESC, id DESC"
	if filter.Limit > 0 {
		sql += " LIMIT " + placeholder(filter.Limit)
	}

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, describe("list executions", err)
	}
	executions, err := pgx.CollectRows(rows, scanExecution)
	return executions, describe("list executions", err)
}

type lockedExecution struct {
	status          storage.ExecutionStatus
	version         int64
	leaseToken      int64
	leaseExpiresAt  *time.Time
	waitingSignal   string
	attempt         int
	maxAttempts     int
	cancelRequested bool
	lastCommitID    string
}

func (e lockedExecution) isLeasedUnder(leaseToken int64) bool {
	return e.status == storage.StatusRunning && e.leaseToken == leaseToken
}

func lockExecution(ctx context.Context, tx pgx.Tx, execID string) (lockedExecution, error) {
	var e lockedExecution
	err := tx.QueryRow(ctx, `
		SELECT status, version, lease_token, lease_expires_at, waiting_signal,
			attempt, max_attempts, cancel_requested, last_commit_id
		FROM camille_executions WHERE id = $1 FOR UPDATE`, execID).
		Scan(&e.status, &e.version, &e.leaseToken, &e.leaseExpiresAt, &e.waitingSignal,
			&e.attempt, &e.maxAttempts, &e.cancelRequested, &e.lastCommitID)
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedExecution{}, storage.ErrNotFound
	}
	e.leaseExpiresAt = toStoredTimePtr(e.leaseExpiresAt)
	return e, err
}

func requireExecution(ctx context.Context, q querier, execID string) error {
	rows, err := q.Query(ctx, "SELECT EXISTS (SELECT 1 FROM camille_executions WHERE id = $1)", execID)
	if err != nil {
		return err
	}
	exists, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
	if err == nil && !exists {
		return storage.ErrNotFound
	}
	return err
}

func (s *Store) CancelExecution(ctx context.Context, execID string) error {
	return s.inTx(ctx, "cancel execution", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, execID)
		if err != nil || exec.status.IsTerminal() {
			return err
		}
		if exec.status == storage.StatusRunning {
			_, err = tx.Exec(ctx, `
				UPDATE camille_executions SET cancel_requested = true, updated_at = $2
				WHERE id = $1`, execID, s.now())
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE camille_executions
			SET status = $3, cancel_requested = true, wakeup_at = NULL, waiting_signal = '',
				version = version + 1, updated_at = $2
			WHERE id = $1`, execID, s.now(), storage.StatusCanceled)
		return err
	})
}

func (s *Store) RetryExecution(ctx context.Context, execID string) error {
	return s.inTx(ctx, "retry execution", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, execID)
		if err != nil {
			return err
		}
		if exec.status != storage.StatusFailed && exec.status != storage.StatusCanceled {
			return fmt.Errorf("%w: can only retry failed or canceled executions (current status: %s)", storage.ErrInvalidTransition, exec.status)
		}

		now := s.now()
		lastSeq, err := lastJournalSeq(ctx, tx, execID)
		if err != nil {
			return err
		}
		marker := storage.JournalEvent{ExecutionID: execID, Seq: lastSeq + 1, Type: storage.EventRetryMarker, CreatedAt: now}
		if err := insertJournalEvent(ctx, tx, marker); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE camille_executions
			SET status = $3, error = '', cancel_requested = false, attempt = 0,
				wakeup_at = NULL, waiting_signal = '', lease_owner = '', lease_expires_at = NULL,
				version = version + 1, updated_at = $2
			WHERE id = $1`, execID, now, storage.StatusPending)
		return err
	})
}
