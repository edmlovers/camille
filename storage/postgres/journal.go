package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

const journalColumns = "execution_id, seq, type, step_key, attempt, payload, error, wakeup_at, created_at"

func scanJournalEvent(row pgx.CollectableRow) (storage.JournalEvent, error) {
	var ev storage.JournalEvent
	err := row.Scan(&ev.ExecutionID, &ev.Seq, &ev.Type, &ev.StepKey, &ev.Attempt, &ev.Payload, &ev.Error, &ev.WakeupAt, &ev.CreatedAt)
	if err != nil {
		return storage.JournalEvent{}, err
	}
	ev.WakeupAt = toStoredTimePtr(ev.WakeupAt)
	ev.CreatedAt = toStoredTime(ev.CreatedAt)
	return ev, nil
}

func lastJournalSeq(ctx context.Context, tx pgx.Tx, execID string) (int64, error) {
	var seq int64
	err := tx.QueryRow(ctx, "SELECT COALESCE(MAX(seq), 0) FROM camille_journal_events WHERE execution_id = $1", execID).Scan(&seq)
	return seq, err
}

func journalOutline(ctx context.Context, tx pgx.Tx, execID string) ([]storage.JournalEvent, error) {
	rows, err := tx.Query(ctx, `
		SELECT seq, type, step_key, attempt, CASE WHEN type IN ($2, $3) THEN payload END
		FROM camille_journal_events WHERE execution_id = $1 ORDER BY seq`, execID, storage.EventRetryMarker, storage.EventStepResolved)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.JournalEvent, error) {
		var ev storage.JournalEvent
		err := row.Scan(&ev.Seq, &ev.Type, &ev.StepKey, &ev.Attempt, &ev.Payload)
		return ev, err
	})
}

func insertJournalEvent(ctx context.Context, tx pgx.Tx, ev storage.JournalEvent) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO camille_journal_events (`+journalColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		ev.ExecutionID, ev.Seq, ev.Type, ev.StepKey, ev.Attempt, ev.Payload, ev.Error, toStoredTimePtr(ev.WakeupAt), toStoredTime(ev.CreatedAt))
	return err
}

func appendJournalEvents(ctx context.Context, tx pgx.Tx, execID string, events []storage.JournalEvent, now time.Time) error {
	if len(events) == 0 {
		return nil
	}
	lastSeq, err := lastJournalSeq(ctx, tx, execID)
	if err != nil {
		return err
	}
	for i, ev := range events {
		if expected := lastSeq + int64(i) + 1; ev.Seq != expected {
			return fmt.Errorf("%w: expected journal seq %d, got %d", storage.ErrInvalidTransition, expected, ev.Seq)
		}
	}
	for _, ev := range events {
		ev.ExecutionID = execID
		if ev.CreatedAt.IsZero() {
			ev.CreatedAt = now
		}
		if err := insertJournalEvent(ctx, tx, ev); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	if err := storage.ValidateName(storage.NameExecutionID, execID); err != nil {
		return nil, describe("load journal", err)
	}
	events, err := s.loadJournal(ctx, execID)
	return events, describe("load journal", err)
}

func (s *Store) loadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+journalColumns+" FROM camille_journal_events WHERE execution_id = $1 ORDER BY seq", execID)
	if err != nil {
		return nil, err
	}
	events, err := pgx.CollectRows(rows, scanJournalEvent)
	if err != nil || len(events) > 0 {
		return events, err
	}
	if err := requireExecution(ctx, s.pool, execID); err != nil {
		return nil, err
	}
	return events, nil
}
