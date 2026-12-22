package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

func checkCommitPayloads(req storage.CommitTurnRequest) error {
	if err := checkPayloadSize(req.Output); err != nil {
		return err
	}
	for _, ev := range req.Events {
		if err := checkPayloadSize(ev.Payload); err != nil {
			return err
		}
	}
	return nil
}

func resendResult(exec lockedExecution, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	result := storage.CommitTurnResult{NewVersion: req.ExpectedVersion + 1}
	if req.KeepLease {
		if !exec.isLeasedUnder(req.LeaseToken) {
			return storage.CommitTurnResult{}, storage.ErrStaleLease
		}
		result.LeaseExpiresAt = exec.leaseExpiresAt
		return result, nil
	}
	result.WokenBySignal = req.WaitingSignal != "" && exec.status == storage.StatusPending
	return result, nil
}

func (s *Store) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	if err := req.Validate(); err != nil {
		return storage.CommitTurnResult{}, describe("commit turn", err)
	}
	if err := checkCommitPayloads(req); err != nil {
		return storage.CommitTurnResult{}, describe("commit turn", err)
	}
	var result storage.CommitTurnResult
	err := s.inTx(ctx, "commit turn", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, req.ExecutionID)
		if err != nil {
			return err
		}
		if exec.lastCommitID == req.CommitID {
			result, err = resendResult(exec, req)
			return err
		}
		if !exec.isLeasedUnder(req.LeaseToken) || exec.version != req.ExpectedVersion {
			return storage.ErrStaleLease
		}
		result, err = s.applyCommit(ctx, tx, exec, req)
		return err
	})
	if err != nil {
		return storage.CommitTurnResult{}, err
	}
	return result, nil
}

func (s *Store) applyCommit(ctx context.Context, tx pgx.Tx, exec lockedExecution, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	now := s.now()
	if err := appendJournalEvents(ctx, tx, req.ExecutionID, req.Events, now); err != nil {
		return storage.CommitTurnResult{}, err
	}
	if req.ConsumeSignal != nil && req.ConsumeSignal.ID != "" {
		if err := consumeSignal(ctx, tx, req.ExecutionID, *req.ConsumeSignal); err != nil {
			return storage.CommitTurnResult{}, err
		}
	}

	result := storage.CommitTurnResult{NewVersion: exec.version + 1}
	status := req.NewStatus
	wakeupAt := toStoredTimePtr(req.WakeupAt)
	waitingSignal := req.WaitingSignal
	if status == storage.StatusWaiting && waitingSignal != "" {
		buffered, err := hasUnconsumedSignal(ctx, tx, req.ExecutionID, waitingSignal)
		if err != nil {
			return storage.CommitTurnResult{}, err
		}
		if buffered {
			status = storage.StatusPending
			wakeupAt = nil
			waitingSignal = ""
			result.WokenBySignal = true
		}
	}

	attempt := exec.attempt
	if len(req.Events) > 0 {
		attempt = 0
	}
	failure := req.Error
	if exec.cancelRequested && !req.KeepLease && !status.IsTerminal() {
		status = storage.StatusCanceled
	} else if req.CountAttempt {
		attempt++
		if exec.maxAttempts > 0 && attempt >= exec.maxAttempts {
			status = storage.StatusFailed
			failure = fmt.Sprintf("max execution attempts (%d) exceeded: %s", exec.maxAttempts, req.Error)
		}
	}

	var recordedFailure *string
	if status.IsTerminal() {
		wakeupAt = nil
		waitingSignal = ""
		if failure != "" {
			recordedFailure = &failure
		}
	}
	if req.KeepLease {
		expires := toStoredTime(now.Add(req.LeaseTTL))
		result.LeaseExpiresAt = &expires
	}

	_, err := tx.Exec(ctx, `
		UPDATE camille_executions
		SET status = $2, version = $3, attempt = $4, wakeup_at = $5, waiting_signal = $6,
			lease_owner = CASE WHEN $7 THEN lease_owner ELSE '' END, lease_expires_at = $8,
			output = COALESCE($9, output), error = COALESCE($10, error),
			last_commit_id = $11, updated_at = $12
		WHERE id = $1`,
		req.ExecutionID, status, result.NewVersion, attempt, wakeupAt, waitingSignal,
		req.KeepLease, result.LeaseExpiresAt, req.Output, recordedFailure, req.CommitID, now)
	return result, err
}
