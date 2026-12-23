package postgres_test

import (
	"testing"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func TestPostgresStoreConformance(t *testing.T) {
	t.Parallel()
	storagetest.Run(t, func(t *testing.T, clock storage.Clock) storage.Store {
		return postgrestest.NewStore(t, clock)
	})
}
