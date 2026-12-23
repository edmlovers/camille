package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func (s *Store) Probe(ctx context.Context) error {
	return s.inTx(ctx, "probe", func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "SELECT pg_logical_emit_message(true, 'camille', '')")
		return err
	})
}
