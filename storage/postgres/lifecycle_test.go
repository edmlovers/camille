package postgres_test

import (
	"context"
	"testing"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

var _ storage.Store = (*postgres.Store)(nil)

func TestCloseLeavesCallerPoolOpen(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	postgres.New(pool).Close()
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("expected the caller's pool to stay open, got %v", err)
	}
}

func TestOpenOwnsItsPool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := postgres.Open(ctx, postgrestest.NewDSN(t))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	store.Close()
	store.Close()
	if err := store.Migrate(ctx); err == nil {
		t.Fatal("expected a closed store to reject work")
	}
}

func TestOpenReportsUnusableDSN(t *testing.T) {
	t.Parallel()
	for name, dsn := range map[string]string{
		"malformed":   "postgres://localhost:not-a-port/camille",
		"unreachable": "postgres://camille@127.0.0.1:1/camille?sslmode=disable&connect_timeout=2",
	} {
		t.Run(name, func(t *testing.T) {
			if store, err := postgres.Open(context.Background(), dsn); err == nil {
				store.Close()
				t.Fatal("expected Open to fail")
			}
		})
	}
}
