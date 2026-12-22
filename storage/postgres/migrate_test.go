package postgres_test

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage/postgres"
)

func queryStrings(t *testing.T, pool *pgxpool.Pool, sql string) []string {
	t.Helper()
	var values []string
	err := pool.QueryRow(context.Background(), "SELECT COALESCE(array_agg(v ORDER BY v), '{}') FROM ("+sql+") AS q(v)").Scan(&values)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return values
}

func expectStrings(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, got)
		}
	}
}

const tablesQuery = `SELECT table_name::text FROM information_schema.tables WHERE table_schema = current_schema()`

func TestMigrateCreatesSchema(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	postgrestest.NewStoreOn(t, pool, nil)

	expectStrings(t, queryStrings(t, pool, tablesQuery),
		"camille_executions", "camille_journal_events", "camille_schema_migrations", "camille_signals")
	expectStrings(t, queryStrings(t, pool, `
		SELECT table_name || '.' || column_name FROM information_schema.columns
		WHERE table_schema = current_schema() AND data_type = 'bytea'`),
		"camille_executions.input", "camille_executions.output", "camille_journal_events.payload", "camille_signals.payload")
	expectStrings(t, queryStrings(t, pool, `
		SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || identity_generation FROM information_schema.columns
		WHERE table_schema = current_schema() AND is_identity = 'YES'`),
		"camille_signals.seq bigint ALWAYS")
}

func TestMigrateIsIdempotent(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, nil)
	const applied = `SELECT version || ' ' || applied_at FROM camille_schema_migrations`
	first := queryStrings(t, pool, applied)
	if len(first) == 0 {
		t.Fatal("expected applied migrations to be recorded")
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	expectStrings(t, queryStrings(t, pool, applied), first...)
}

func TestConcurrentMigrate(t *testing.T) {
	t.Parallel()
	dsn := postgrestest.NewDSN(t)
	const instances = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range instances {
		pool := postgrestest.OpenPool(t, dsn)
		if err := pool.Ping(context.Background()); err != nil {
			t.Fatal(err)
		}
		store := postgres.New(pool)
		wg.Go(func() {
			<-start
			if err := store.Migrate(context.Background()); err != nil {
				t.Errorf("concurrent Migrate: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
}

func TestFailedMigrateLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := postgrestest.NewPool(t)
	if _, err := pool.Exec(ctx, "CREATE TABLE camille_signals (conflict INT)"); err != nil {
		t.Fatal(err)
	}
	store := postgres.New(pool)
	if err := store.Migrate(ctx); err == nil {
		t.Fatal("expected Migrate to fail on a conflicting table")
	}
	expectStrings(t, queryStrings(t, pool, tablesQuery), "camille_signals")

	if _, err := pool.Exec(ctx, "DROP TABLE camille_signals"); err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate after removing the conflict: %v", err)
	}
}
