package postgrestest

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

const (
	dsnVariable       = "CAMILLE_TEST_POSTGRES_DSN"
	maxConnsPerSchema = "4"
)

func NewDSN(t testing.TB) string {
	t.Helper()
	baseDSN := os.Getenv(dsnVariable)
	if baseDSN == "" {
		t.Skipf("%s is not set", dsnVariable)
	}
	schema := "camille_test_" + strings.ToLower(rand.Text())
	execOnce(t, baseDSN, "CREATE SCHEMA "+schema)
	t.Cleanup(func() { execOnce(t, baseDSN, "DROP SCHEMA "+schema+" CASCADE") })
	return withParameters(t, baseDSN, map[string]string{
		"search_path":    schema,
		"pool_max_conns": maxConnsPerSchema,
	})
}

func NewPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return OpenPool(t, NewDSN(t))
}

func OpenPool(t testing.TB, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open test pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func NewStore(t testing.TB, clock storage.Clock) *postgres.Store {
	t.Helper()
	return NewStoreOn(t, NewPool(t), clock)
}

func NewStoreOn(t testing.TB, pool *pgxpool.Pool, clock storage.Clock) *postgres.Store {
	t.Helper()
	store := postgres.New(pool, postgres.WithClock(clock))
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("migrate test schema: %v", err)
	}
	return store
}

func execOnce(t testing.TB, dsn string, statement string) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to %s: %v", dsnVariable, err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func withParameters(t testing.TB, dsn string, parameters map[string]string) string {
	t.Helper()
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		for name, value := range parameters {
			dsn += " " + name + "=" + value
		}
		return dsn
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("%s is not a valid URL", dsnVariable)
	}
	query := parsed.Query()
	for name, value := range parameters {
		query.Set(name, value)
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}
