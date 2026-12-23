package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

const signalColumns = "id, execution_id, name, payload, consumed_seq, created_at"

func scanSignal(row pgx.CollectableRow) (storage.Signal, error) {
	var sig storage.Signal
	if err := row.Scan(&sig.ID, &sig.ExecutionID, &sig.Name, &sig.Payload, &sig.ConsumedSeq, &sig.CreatedAt); err != nil {
		return storage.Signal{}, err
	}
	sig.CreatedAt = toStoredTime(sig.CreatedAt)
	return sig, nil
}

func requireSameAcceptedSignal(ctx context.Context, tx pgx.Tx, execID string, sig storage.Signal) error {
	rows, err := tx.Query(ctx, "SELECT "+signalColumns+" FROM camille_signals WHERE execution_id = $1 AND id = $2", execID, sig.ID)
	if err != nil {
		return err
	}
	accepted, err := pgx.CollectExactlyOneRow(rows, scanSignal)
	if err != nil {
		return err
	}
	return sig.RequireSame(accepted)
}

func hasOtherUnconsumedSignal(ctx context.Context, tx pgx.Tx, req storage.CommitTurnRequest) (bool, error) {
	if req.WaitingSignal == "" {
		return false, nil
	}
	consumedID := ""
	if req.ConsumeSignal != nil {
		consumedID = req.ConsumeSignal.ID
	}
	var buffered bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM camille_signals WHERE execution_id = $1 AND name = $2 AND consumed_seq = 0 AND id <> $3
		)`, req.ExecutionID, req.WaitingSignal, consumedID).Scan(&buffered)
	return buffered, err
}

func consumeSignal(ctx context.Context, tx pgx.Tx, execID string, consumption storage.SignalConsumption) error {
	tag, err := tx.Exec(ctx, `
		UPDATE camille_signals SET consumed_seq = $3
		WHERE execution_id = $1 AND id = $2 AND consumed_seq = 0`, execID, consumption.ID, consumption.Seq)
	if err == nil && tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: signal %q not found or already consumed", storage.ErrInvalidTransition, consumption.ID)
	}
	return err
}

func (s *Store) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	if err := sig.Validate(execID); err != nil {
		return describe("deliver signal", err)
	}
	if err := checkPayloadSize(sig.Payload); err != nil {
		return describe("deliver signal", err)
	}
	return s.inTx(ctx, "deliver signal", func(tx pgx.Tx) error {
		exec, err := lockExecution(ctx, tx, execID)
		if err != nil {
			return err
		}
		if exec.Status.IsTerminal() {
			err := requireSameAcceptedSignal(ctx, tx, execID, sig)
			if errors.Is(err, pgx.ErrNoRows) {
				return storage.ErrExecutionFinished
			}
			return err
		}

		now := s.now()
		if sig.CreatedAt.IsZero() {
			sig.CreatedAt = now
		}
		inserted, err := tx.Exec(ctx, `
			INSERT INTO camille_signals (execution_id, id, name, payload, created_at)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (execution_id, id) DO NOTHING`,
			execID, sig.ID, sig.Name, sig.Payload, toStoredTime(sig.CreatedAt))
		if err != nil {
			return err
		}
		if inserted.RowsAffected() == 0 {
			return requireSameAcceptedSignal(ctx, tx, execID, sig)
		}
		if exec.Status != storage.StatusWaiting || exec.WaitingSignal != sig.Name {
			return nil
		}
		_, err = tx.Exec(ctx, `
			UPDATE camille_executions
			SET status = 'pending', wakeup_at = NULL, waiting_signal = '', version = version + 1, updated_at = $2
			WHERE id = $1`, execID, now)
		return err
	})
}

func (s *Store) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	if err := storage.ValidateSignalQuery(execID, name); err != nil {
		return nil, describe("list unconsumed signals", err)
	}
	signals, err := s.listUnconsumedSignals(ctx, execID, name)
	return signals, describe("list unconsumed signals", err)
}

func (s *Store) listUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+signalColumns+`
		FROM camille_signals
		WHERE execution_id = $1 AND consumed_seq = 0 AND ($2 = '' OR name = $2)
		ORDER BY seq`, execID, name)
	if err != nil {
		return nil, err
	}
	signals, err := pgx.CollectRows(rows, scanSignal)
	if err != nil || len(signals) > 0 {
		return signals, err
	}
	return nil, requireExecution(ctx, s.pool, execID)
}
