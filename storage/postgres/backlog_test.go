package postgres_test

import (
	"context"
	"testing"

	"github.com/edmlovers/camille/internal/postgrestest"
)

func TestNoIndexCoversColumnsThatEveryRenewalChanges(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	postgrestest.NewStoreOn(t, pool, nil)
	expectStrings(t, queryStrings(t, pool, `
		SELECT indexname::text FROM pg_indexes
		WHERE schemaname = current_schema() AND indexdef ~ '(updated_at|lease_expires_at)'`))
}

func TestBacklogMeasurementReadsNoMoreThanItCounts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
	mustExec(t, pool, `
		INSERT INTO camille_executions (id, workflow_name, queue, idempotency_key, status, version, lease_owner, lease_token,
			wakeup_at, waiting_signal, attempt, max_attempts, cancel_requested, last_commit_id, error, created_at, updated_at)
		SELECT 'exec-' || n, 'wf-' || n % 3, 'default', '', CASE WHEN n % 10 = 0 THEN 'pending' ELSE 'waiting' END, 1, '', 0,
			NULL, CASE WHEN n % 10 = 0 THEN '' ELSE 'go' END, 0, 5, false, '', '', $1, $1
		FROM generate_series(1, 20000) AS n`, baseTime)
	mustExec(t, pool, "ANALYZE camille_executions")
	backlogs, err := store.MeasureBacklog(ctx, "", 100)
	if err != nil || len(backlogs) != 3 || backlogs[0].Ready != 100 || !backlogs[0].OldestReadySince.Equal(baseTime) {
		t.Fatalf("expected 3 workflows with at least 100 ready executions each, got %+v err=%v", backlogs, err)
	}
	mustExec(t, pool, "SELECT pg_stat_force_next_flush()")
	var fromIndexes, fromTable int64
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE schemaname = current_schema() AND relname = 'camille_executions')::bigint, seq_tup_read
		FROM pg_stat_user_tables WHERE schemaname = current_schema() AND relname = 'camille_executions'`).Scan(&fromIndexes, &fromTable); err != nil {
		t.Fatal(err)
	}
	if fromIndexes < 300 || fromIndexes > 400 || fromTable != 0 {
		t.Fatalf("expected about 300 rows to be read from an index, got %d and %d from the table", fromIndexes, fromTable)
	}
	var settings string
	if err := pool.QueryRow(ctx, "SELECT current_setting('enable_sort') || current_setting('jit')").Scan(&settings); err != nil || settings != "onon" {
		t.Fatalf("expected the planner settings to be restored, got %s err=%v", settings, err)
	}
}
