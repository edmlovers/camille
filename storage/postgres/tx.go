package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

const storedTimePrecision = time.Microsecond

func (s *Store) now() time.Time {
	return toStoredTime(s.clock.Now())
}

func toStoredTime(t time.Time) time.Time {
	return t.UTC().Truncate(storedTimePrecision)
}

func toStoredTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	stored := toStoredTime(*t)
	return &stored
}

func (s *Store) inTx(ctx context.Context, operation string, fn func(tx pgx.Tx) error) error {
	options := pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}
	return describe(operation, pgx.BeginTxFunc(ctx, s.pool, options, fn))
}
