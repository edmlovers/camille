package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func expectJournal(t *testing.T, store storage.Store, execID string, want ...storage.JournalEvent) {
	t.Helper()
	journal, err := store.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatalf("LoadJournal(%q): %v", execID, err)
	}
	if len(want) == 0 {
		want = []storage.JournalEvent{}
	}
	if !reflect.DeepEqual(journal, want) {
		t.Fatalf("unexpected journal\n got: %+v\nwant: %+v", journal, want)
	}
}

func expectMarkers(t *testing.T, store storage.Store, execID string, want int) {
	t.Helper()
	journal, err := store.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatalf("LoadJournal(%q): %v", execID, err)
	}
	for _, ev := range journal {
		if ev.Type == storage.EventRetryMarker {
			want--
		}
	}
	if want != 0 {
		t.Fatalf("unexpected number of retry markers in %+v", journal)
	}
}

func TestCancelParkedExecution(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, clock *storagetest.ManualClock) {
		for _, status := range []storage.ExecutionStatus{storage.StatusPending, storage.StatusWaiting} {
			id := string(status)
			want := mustCreate(t, store, storage.Execution{ID: id, Status: status, Version: 4, WakeupAt: at(time.Hour), WaitingSignal: "paid", Input: []byte("in")})
			clock.Advance(time.Second)
			if err := store.CancelExecution(context.Background(), id); err != nil {
				t.Fatalf("CancelExecution(%s): %v", id, err)
			}
			want.Status = storage.StatusCanceled
			want.CancelRequested = true
			want.WakeupAt = nil
			want.WaitingSignal = ""
			want.Version = 5
			want.UpdatedAt = clock.Now()
			expectExecution(t, mustGet(t, store, id), want)
		}
	})
}

func TestCancelRunningExecutionOnlyRequestsIt(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, clock *storagetest.ManualClock) {
		running := leasedExecution()
		running.CancelRequested = false
		want := mustCreate(t, store, running)
		clock.Advance(time.Second)
		if err := store.CancelExecution(context.Background(), want.ID); err != nil {
			t.Fatalf("CancelExecution: %v", err)
		}
		want.CancelRequested = true
		want.UpdatedAt = clock.Now()
		expectExecution(t, mustGet(t, store, want.ID), want)
	})
}

func TestCancelFinishedExecutionChangesNothing(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, clock *storagetest.ManualClock) {
		for _, status := range []storage.ExecutionStatus{storage.StatusCompleted, storage.StatusFailed, storage.StatusCanceled} {
			want := mustCreate(t, store, storage.Execution{ID: string(status), Status: status})
			clock.Advance(time.Second)
			if err := store.CancelExecution(context.Background(), want.ID); err != nil {
				t.Fatalf("CancelExecution(%s): %v", status, err)
			}
			expectExecution(t, mustGet(t, store, want.ID), want)
		}
	})
}

func TestRetryFinishedExecution(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, clock *storagetest.ManualClock) {
		for _, status := range []storage.ExecutionStatus{storage.StatusFailed, storage.StatusCanceled} {
			finished := leasedExecution()
			finished.ID = string(status)
			finished.Status = status
			want := mustCreate(t, store, finished)
			clock.Advance(time.Second)
			if err := store.RetryExecution(context.Background(), want.ID, storage.RetryRequest{ID: "retry"}); err != nil {
				t.Fatalf("RetryExecution(%s): %v", status, err)
			}
			want.Status = storage.StatusPending
			want.Error = ""
			want.CancelRequested = false
			want.Attempt = 0
			want.WakeupAt = nil
			want.WaitingSignal = ""
			want.LeaseOwner = ""
			want.LeaseExpiresAt = nil
			want.Version++
			want.UpdatedAt = clock.Now()
			expectExecution(t, mustGet(t, store, want.ID), want)
			expectJournal(t, store, want.ID, storage.JournalEvent{ExecutionID: want.ID, Seq: 1, Type: storage.EventRetryMarker, StepKey: "retry", CreatedAt: clock.Now()})
		}
	})
}

func TestRetryNumbersMarkersPerExecution(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, clock *storagetest.ManualClock) {
		ctx := context.Background()
		mustCreate(t, store, storage.Execution{ID: "other", Status: storage.StatusFailed})
		mustCreate(t, store, storage.Execution{ID: "exec", Status: storage.StatusFailed})
		if err := store.RetryExecution(ctx, "other", storage.RetryRequest{ID: "retry"}); err != nil {
			t.Fatal(err)
		}
		var want []storage.JournalEvent
		for seq := range int64(3) {
			clock.Advance(time.Second)
			id := fmt.Sprint("retry-", seq)
			if err := store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: id}); err != nil {
				t.Fatalf("RetryExecution: %v", err)
			}
			want = append(want, storage.JournalEvent{ExecutionID: "exec", Seq: seq + 1, Type: storage.EventRetryMarker, StepKey: id, CreatedAt: clock.Now()})
			if err := store.CancelExecution(ctx, "exec"); err != nil {
				t.Fatalf("CancelExecution: %v", err)
			}
		}
		expectJournal(t, store, "exec", want...)
	})
}

func TestRetryRejectsUnfinishedAndCompletedExecutions(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		for _, status := range []storage.ExecutionStatus{storage.StatusPending, storage.StatusRunning, storage.StatusWaiting, storage.StatusCompleted} {
			want := mustCreate(t, store, storage.Execution{ID: string(status), Status: status})
			if err := store.RetryExecution(context.Background(), want.ID, storage.RetryRequest{ID: "retry"}); !errors.Is(err, storage.ErrInvalidTransition) {
				t.Fatalf("RetryExecution(%s): expected ErrInvalidTransition, got %v", status, err)
			}
			expectExecution(t, mustGet(t, store, want.ID), want)
			expectJournal(t, store, want.ID)
		}
	})
}

func TestConcurrentRetryAppendsOneMarker(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		mustCreate(t, store, storage.Execution{ID: "exec", Status: storage.StatusFailed})
		var succeeded atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range 8 {
			wg.Go(func() {
				<-start
				err := store.RetryExecution(context.Background(), "exec", storage.RetryRequest{ID: fmt.Sprint("retry-", i)})
				if err == nil {
					succeeded.Add(1)
				} else if !errors.Is(err, storage.ErrInvalidTransition) {
					t.Errorf("RetryExecution: %v", err)
				}
			})
		}
		close(start)
		wg.Wait()
		if succeeded.Load() != 1 {
			t.Fatalf("expected 1 successful retry, got %d", succeeded.Load())
		}
		expectMarkers(t, store, "exec", 1)
	})
}

func TestMissingExecutionIsNotFound(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		ctx := context.Background()
		_, loadErr := store.LoadJournal(ctx, "missing")
		for operation, err := range map[string]error{
			"CancelExecution": store.CancelExecution(ctx, "missing"),
			"RetryExecution":  store.RetryExecution(ctx, "missing", storage.RetryRequest{ID: "retry"}),
			"LoadJournal":     loadErr,
		} {
			if !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("%s: expected ErrNotFound, got %v", operation, err)
			}
		}
	})
}

func TestRetryIsAtomic(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"camille_executions", "camille_journal_events"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			pool := postgrestest.NewPool(t)
			store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
			want := mustCreate(t, store, storage.Execution{ID: "exec", Status: storage.StatusFailed, Error: "boom"})
			rejectWrites(t, pool, table, "XX000")
			if err := store.RetryExecution(context.Background(), "exec", storage.RetryRequest{ID: "retry"}); err == nil {
				t.Fatal("expected the rejected write to fail the retry")
			}
			expectExecution(t, mustGet(t, store, "exec"), want)
			expectJournal(t, store, "exec")
		})
	}
}

func TestResolutionIsAtomic(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
	want := mustCreate(t, store, storage.Execution{ID: "exec", Status: storage.StatusFailed, Error: "boom"})
	mustExec(t, pool, `
		INSERT INTO camille_journal_events (execution_id, seq, type, step_key, attempt, error, created_at)
		VALUES ('exec', 1, 'step_started', 'charge', 1, '', $1)`, baseTime)
	mustExec(t, pool, `ALTER TABLE camille_journal_events ADD CONSTRAINT no_result CHECK (type <> 'step_resolved')`)
	request := storage.RetryRequest{ID: "resolve", Resolution: &storage.StepResolution{Start: 1, Result: []byte(`"paid"`)}}
	if err := store.RetryExecution(context.Background(), "exec", request); err == nil {
		t.Fatal("expected the rejected result to fail the resolution")
	}
	expectExecution(t, mustGet(t, store, "exec"), want)
	expectJournal(t, store, "exec", storage.JournalEvent{ExecutionID: "exec", Seq: 1, Type: storage.EventStepStarted, StepKey: "charge", Attempt: 1, CreatedAt: baseTime})
}

func rejectWrites(t *testing.T, pool *pgxpool.Pool, table string, sqlState string) {
	t.Helper()
	mustExec(t, pool, `CREATE FUNCTION reject_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = '`+sqlState+`'; END $$`)
	mustExec(t, pool, `CREATE TRIGGER reject_write BEFORE INSERT OR UPDATE ON `+table+` FOR EACH ROW EXECUTE FUNCTION reject_write()`)
}

func TestLoadJournalReturnsEventsInSequence(t *testing.T) {
	t.Parallel()
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
	mustCreate(t, store, storage.Execution{ID: "exec", Status: storage.StatusFailed})
	mustExec(t, pool, `
		INSERT INTO camille_journal_events (execution_id, seq, type, step_key, attempt, payload, error, wakeup_at, created_at)
		VALUES ('exec', 2, 'step_retry_scheduled', 'charge', 3, NULL, 'declined', $2, $1),
		       ('exec', 1, 'step_completed', 'reserve', 1, '\x00ff', '', NULL, $1)`, baseTime, baseTime.Add(time.Minute))
	if err := store.RetryExecution(context.Background(), "exec", storage.RetryRequest{ID: "retry"}); err != nil {
		t.Fatalf("RetryExecution: %v", err)
	}
	expectJournal(t, store, "exec",
		storage.JournalEvent{ExecutionID: "exec", Seq: 1, Type: storage.EventStepCompleted, StepKey: "reserve", Attempt: 1, Payload: []byte{0x00, 0xff}, CreatedAt: baseTime},
		storage.JournalEvent{ExecutionID: "exec", Seq: 2, Type: storage.EventStepRetryScheduled, StepKey: "charge", Attempt: 3, Error: "declined", WakeupAt: at(time.Minute), CreatedAt: baseTime},
		storage.JournalEvent{ExecutionID: "exec", Seq: 3, Type: storage.EventRetryMarker, StepKey: "retry", CreatedAt: baseTime},
	)
}
