package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

func TestInvalidDataIsPermanent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := postgrestest.NewStore(t, fixedClock(baseTime))
	oversized := make([]byte, 10_000)
	if _, err := rand.Read(oversized); err != nil {
		t.Fatal(err)
	}
	for name, exec := range map[string]storage.Execution{
		"NUL in ID":              {ID: "a\x00b"},
		"NUL in text":            {ID: "nul", Error: "a\x00b"},
		"invalid UTF-8":          {ID: "utf8", WorkflowName: "\xff"},
		"ID too large for index": {ID: hex.EncodeToString(oversized)},
	} {
		if _, created, err := store.CreateExecution(ctx, exec); created || !errors.Is(err, storage.ErrPermanent) {
			t.Errorf("%s: expected ErrPermanent, got created=%v err=%v", name, created, err)
		}
	}
	mustCreate(t, store, storage.Execution{ID: "binary payload", Input: []byte("a\x00\xff")})
}

func TestDatabaseErrorClassification(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		sqlState  string
		permanent bool
	}{
		"check violation":       {"23514", true},
		"not null violation":    {"23502", true},
		"value out of range":    {"22003", true},
		"program limit":         {"54000", true},
		"serialization failure": {"40001", false},
		"deadlock":              {"40P01", false},
		"lock timeout":          {"55P03", false},
		"too many connections":  {"53300", false},
		"disk full":             {"53100", false},
		"failover shutdown":     {"57P01", false},
		"starting up":           {"57P03", false},
		"read-only standby":     {"25006", false},
		"connection failure":    {"08006", false},
		"internal error":        {"XX000", false},
		"unknown":               {"ZZ999", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pool := postgrestest.NewPool(t)
			store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
			rejectWrites(t, pool, "camille_executions", tc.sqlState)
			_, _, err := store.CreateExecution(context.Background(), storage.Execution{ID: "exec"})
			if err == nil || errors.Is(err, storage.ErrPermanent) != tc.permanent {
				t.Fatalf("SQLSTATE %s: expected permanent=%t, got %v", tc.sqlState, tc.permanent, err)
			}
		})
	}
}

func TestUnavailableDatabaseIsNotPermanent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("connection killed", func(t *testing.T) {
		t.Parallel()
		pool := postgrestest.NewPool(t)
		store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
		mustExec(t, pool, `CREATE FUNCTION kill_backend() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(5); RETURN NEW; END $$`)
		mustExec(t, pool, `CREATE TRIGGER kill_backend BEFORE INSERT ON camille_executions FOR EACH ROW EXECUTE FUNCTION kill_backend()`)
		expectTransient(t, createError(ctx, store))
		mustExec(t, pool, `DROP TRIGGER kill_backend ON camille_executions`)
		mustCreate(t, store, storage.Execution{ID: "exec"})
	})
	t.Run("not migrated", func(t *testing.T) {
		t.Parallel()
		expectTransient(t, createError(ctx, postgres.New(postgrestest.NewPool(t))))
	})
	t.Run("closed", func(t *testing.T) {
		t.Parallel()
		pool := postgrestest.NewPool(t)
		pool.Close()
		expectTransient(t, createError(ctx, postgres.New(pool)))
	})
}

func createError(ctx context.Context, store *postgres.Store) error {
	_, _, err := store.CreateExecution(ctx, storage.Execution{ID: "exec"})
	return err
}

func expectTransient(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, storage.ErrPermanent) || errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected a transient error, got %v", err)
	}
}

func TestCanceledContextIsReported(t *testing.T) {
	t.Parallel()
	store := postgrestest.NewStore(t, fixedClock(baseTime))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, createErr := store.CreateExecution(ctx, storage.Execution{ID: "exec"})
	_, getErr := store.GetExecution(ctx, "exec")
	_, listErr := store.ListExecutions(ctx, storage.ListExecutionsFilter{})
	_, loadErr := store.LoadJournal(ctx, "exec")
	_, claimErr := store.ClaimExecutions(ctx, "w1", "", []string{"wf"}, time.Second, 1)
	_, recoverErr := store.RecoverExpired(ctx, "", 1)
	_, backlogErr := store.MeasureBacklog(ctx, "", 1)
	_, commitErr := store.CommitTurn(ctx, storage.CommitTurnRequest{ExecutionID: "exec", CommitID: "commit", NewStatus: storage.StatusPending})
	_, signalsErr := store.ListUnconsumedSignals(ctx, "exec", "")
	for operation, err := range map[string]error{
		"CreateExecution": createErr, "GetExecution": getErr, "ListExecutions": listErr, "LoadJournal": loadErr,
		"CancelExecution": store.CancelExecution(ctx, "exec"), "RetryExecution": store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: "retry"}),
		"ClaimExecutions": claimErr, "RecoverExpired": recoverErr, "MeasureBacklog": backlogErr, "CommitTurn": commitErr, "ListUnconsumedSignals": signalsErr,
		"Probe":         store.Probe(ctx),
		"RenewLease":    store.RenewLease(ctx, "exec", 1, time.Second),
		"DeliverSignal": store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go"}),
	} {
		if !errors.Is(err, context.Canceled) || errors.Is(err, storage.ErrPermanent) {
			t.Errorf("%s: expected context.Canceled, got %v", operation, err)
		}
	}
}

func TestPayloadBeyondProtocolLimitIsPermanent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := postgres.New(nil)
	oversized := make([]byte, 1<<30)
	commit := storage.CommitTurnRequest{ExecutionID: "exec", CommitID: "commit", NewStatus: storage.StatusCompleted}
	withOutput, withEvent := commit, commit
	withOutput.Output = oversized
	withEvent.Events = []storage.JournalEvent{{Seq: 1, Type: storage.EventStepCompleted, Payload: oversized}}

	_, _, createErr := store.CreateExecution(ctx, storage.Execution{ID: "exec", Input: oversized})
	_, outputErr := store.CommitTurn(ctx, withOutput)
	_, eventErr := store.CommitTurn(ctx, withEvent)
	for operation, err := range map[string]error{
		"create": createErr, "commit output": outputErr, "commit event": eventErr,
		"signal": store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go", Payload: oversized}),
	} {
		if !errors.Is(err, storage.ErrPermanent) {
			t.Errorf("%s: expected ErrPermanent, got %v", operation, err)
		}
	}
}
