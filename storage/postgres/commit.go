package postgres

import (
	"context"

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

func (s *Store) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	if err := req.Validate(); err != nil {
		return storage.CommitTurnResult{}, describe("commit turn", err)
	}
	if err := checkCommitPayloads(req); err != nil {
		return storage.CommitTurnResult{}, describe("commit turn", err)
	}
	req.WakeupAt = toStoredTimePtr(req.WakeupAt)
	req.LeaseTTL = req.LeaseTTL.Truncate(storedTimePrecision)
	var result storage.CommitTurnResult
	err := s.inTx(ctx, "commit turn", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, req.ExecutionID)
		if err != nil {
			return err
		}
		buffered, err := hasOtherUnconsumedSignal(ctx, tx, req)
		if err != nil {
			return err
		}
		resolved, err := req.Resolve(exec, buffered, s.now())
		if err != nil {
			return err
		}
		result = resolved.Result
		if resolved.AlreadyApplied {
			return nil
		}
		return applyCommit(ctx, tx, req, resolved.Execution)
	})
	if err != nil {
		return storage.CommitTurnResult{}, err
	}
	return result, nil
}

func applyCommit(ctx context.Context, tx pgx.Tx, req storage.CommitTurnRequest, next storage.Execution) error {
	if err := appendJournalEvents(ctx, tx, req.ExecutionID, req.Events, next.UpdatedAt); err != nil {
		return err
	}
	if req.ConsumeSignal != nil && req.ConsumeSignal.ID != "" {
		if err := consumeSignal(ctx, tx, req.ExecutionID, *req.ConsumeSignal); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `
		UPDATE camille_executions
		SET status = $2, version = $3, attempt = $4, wakeup_at = $5, waiting_signal = $6,
			lease_owner = $7, lease_expires_at = $8, output = COALESCE($9, output), error = $10,
			last_commit_id = $11, last_commit_status = $12, updated_at = $13
		WHERE id = $1`,
		req.ExecutionID, next.Status, next.Version, next.Attempt, next.WakeupAt, next.WaitingSignal,
		next.LeaseOwner, next.LeaseExpiresAt, next.Output, next.Error,
		next.LastCommitID, next.LastCommitStatus, next.UpdatedAt)
	return err
}
