package postgres

import (
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/edmlovers/camille/storage"
)

const (
	dataExceptionClass   = "22"
	notNullViolation     = "23502"
	checkViolation       = "23514"
	programLimitExceeded = "54000"

	maxPayloadBytes = 1<<30 - 1<<20
)

func checkPayloadSize(payloads ...[]byte) error {
	total := 0
	for _, payload := range payloads {
		total += len(payload)
	}
	if total > maxPayloadBytes {
		return fmt.Errorf("%w: payloads of %d bytes exceed the PostgreSQL message limit", storage.ErrPermanent, total)
	}
	return nil
}

func describe(operation string, err error) error {
	if err == nil {
		return nil
	}
	if isPermanent(err) {
		return fmt.Errorf("storage/postgres: %s: %w: %w", operation, storage.ErrPermanent, err)
	}
	return fmt.Errorf("storage/postgres: %s: %w", operation, err)
}

func isPermanent(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case notNullViolation, checkViolation, programLimitExceeded:
		return true
	default:
		return strings.HasPrefix(pgErr.Code, dataExceptionClass)
	}
}
