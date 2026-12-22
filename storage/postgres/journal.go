package postgres

import (
	"context"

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

func insertJournalEvent(ctx context.Context, tx pgx.Tx, ev storage.JournalEvent) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO camille_journal_events (`+journalColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		ev.ExecutionID, ev.Seq, ev.Type, ev.StepKey, ev.Attempt, ev.Payload, ev.Error, toStoredTimePtr(ev.WakeupAt), toStoredTime(ev.CreatedAt))
	return err
}

func (s *Store) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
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
	var exists bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM camille_executions WHERE id = $1)", execID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, storage.ErrNotFound
	}
	return events, nil
}
