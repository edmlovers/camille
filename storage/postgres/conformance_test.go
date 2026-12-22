package postgres_test

import (
	"path"
	"testing"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

var conformanceCasesWithoutLeases = map[string]bool{
	"CreateAndIdempotency":              true,
	"DerivedIdentityIsStable":           true,
	"DerivedIdentityIsUnambiguous":      true,
	"RejectAmbiguousOrMissingIdentity":  true,
	"ConcurrentCreateSameKeyCreatesOne": true,
}

func TestPostgresStoreConformance(t *testing.T) {
	t.Parallel()
	storagetest.Run(t, func(t *testing.T, clock storage.Clock) storage.Store {
		if !conformanceCasesWithoutLeases[path.Base(t.Name())] {
			t.Skip("needs lease, commit, or signal operations")
		}
		return postgrestest.NewStore(t, clock)
	})
}
