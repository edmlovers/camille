package failovertest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

const unansweredAfter = 1500 * time.Millisecond

func openStore(t *testing.T, dsn string) *postgres.Store {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return postgres.New(pool)
}

func within(limit time.Duration, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return call(ctx)
}

func mustAccept(t *testing.T, what string, call func(context.Context) error) {
	t.Helper()
	if err := within(nodeDeadline, call); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

type write struct {
	name string
	send func(ctx context.Context) error
}

func prepareWrites(t *testing.T, store *postgres.Store, prefix string) []write {
	t.Helper()
	create := func(id string) func(context.Context) error {
		return func(ctx context.Context) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: id, WorkflowName: prefix, Queue: prefix, MaxAttempts: 5, Input: []byte("1")})
			return err
		}
	}
	claim := func(ctx context.Context) error {
		claimed, err := store.ClaimExecutions(ctx, "owner", prefix, []string{prefix}, time.Hour, 10)
		if err == nil && len(claimed) != 2 {
			return errors.New("expected two claims")
		}
		return err
	}
	commit := func(id string, status storage.ExecutionStatus) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
				ExecutionID: id, CommitID: "commit-" + id, LeaseToken: 1, ExpectedVersion: 2,
				NewStatus: status, KeepLease: status == storage.StatusRunning, LeaseTTL: time.Hour,
				Events: []storage.JournalEvent{{Seq: 1, Type: storage.EventStepCompleted, StepKey: "step", Attempt: 1, Payload: []byte("1")}},
			})
			return err
		}
	}
	running, failed, signaled, canceled := prefix+"-running", prefix+"-failed", prefix+"-signaled", prefix+"-canceled"
	mustAccept(t, "create", create(running))
	mustAccept(t, "create", create(failed))
	mustAccept(t, "claim", claim)
	mustAccept(t, "fail", commit(failed, storage.StatusFailed))
	mustAccept(t, "create", create(signaled))
	mustAccept(t, "create", create(canceled))
	return []write{
		{"Probe", store.Probe},
		{"CreateExecution", create(prefix + "-new")},
		{"CommitTurn", commit(running, storage.StatusRunning)},
		{"DeliverSignal", func(ctx context.Context) error {
			return store.DeliverSignal(ctx, signaled, storage.Signal{ID: "signal", Name: "approval", Payload: []byte("1")})
		}},
		{"CancelExecution", func(ctx context.Context) error { return store.CancelExecution(ctx, canceled) }},
		{"RetryExecution", func(ctx context.Context) error {
			return store.RetryExecution(ctx, failed, storage.RetryRequest{ID: "retry"})
		}},
	}
}

func TestNothingIsAcknowledgedWithoutTheStandby(t *testing.T) {
	requestedSize(t)
	c := startCluster(t, synchronousStandbys)
	c.sql(c.primary, `
		CREATE ROLE camille_app LOGIN PASSWORD 'camille' NOSUPERUSER NOREPLICATION;
		GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO camille_app`)
	settings := []struct {
		name       string
		role       string
		parameters map[string]string
	}{
		{"supported settings", "camille", map[string]string{"pool_max_conns": "10"}},
		{"statement_timeout below the call timeout", "camille", map[string]string{"pool_max_conns": "10", "statement_timeout": "500"}},
		{"role with table privileges only", "camille_app", map[string]string{"pool_max_conns": "10"}},
	}
	writes := make([][]write, len(settings))
	for i, setting := range settings {
		dsn := strings.Replace(c.dsn(c.primary.published, setting.parameters), "//camille:", "//"+setting.role+":", 1)
		store := openStore(t, dsn)
		writes[i] = prepareWrites(t, store, "setting-"+string(rune('a'+i)))
	}
	c.killStandby()
	for i, setting := range settings {
		t.Run(setting.name, func(t *testing.T) {
			for _, w := range writes[i] {
				t.Run(w.name, func(t *testing.T) {
					t.Parallel()
					for try := 1; try <= 3; try++ {
						if err := within(unansweredAfter, w.send); err == nil {
							t.Fatalf("try %d was acknowledged although no standby had received it", try)
						} else if !storage.IsTransient(err) {
							t.Fatalf("try %d must be worth repeating, got %v", try, err)
						}
					}
				})
			}
		})
	}
	c.restartStandby()
	for i, setting := range settings {
		for _, w := range writes[i] {
			mustAccept(t, setting.name+": "+w.name+" sent again after the standby returned", w.send)
		}
	}
}
