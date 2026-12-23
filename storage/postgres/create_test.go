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
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/postgres"
	"github.com/edmlovers/camille/storage/storagetest"
)

var baseTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func onEachBackend(t *testing.T, run func(t *testing.T, store storage.Store, clock *storagetest.ManualClock)) {
	t.Helper()
	t.Parallel()
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		clock := storagetest.NewManualClock(baseTime)
		run(t, memory.New(clock), clock)
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		clock := storagetest.NewManualClock(baseTime)
		run(t, postgrestest.NewStore(t, clock), clock)
	})
}

func mustCreate(t *testing.T, store storage.Store, exec storage.Execution) storage.Execution {
	t.Helper()
	stored, created, err := store.CreateExecution(context.Background(), exec)
	if err != nil || !created {
		t.Fatalf("CreateExecution(%q): created=%v err=%v", exec.ID, created, err)
	}
	return stored
}

func mustGet(t *testing.T, store storage.Store, execID string) storage.Execution {
	t.Helper()
	exec, err := store.GetExecution(context.Background(), execID)
	if err != nil {
		t.Fatalf("GetExecution(%q): %v", execID, err)
	}
	return exec
}

func expectExecution(t *testing.T, got, want storage.Execution) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected execution\n got: %+v\nwant: %+v", got, want)
	}
}

func at(d time.Duration) *time.Time {
	instant := baseTime.Add(d)
	return &instant
}

func leasedExecution() storage.Execution {
	return storage.Execution{
		ID: "leased", WorkflowName: "order", Queue: "orders", Status: storage.StatusRunning, Version: 7,
		LeaseOwner: "worker-1", LeaseToken: 3, LeaseExpiresAt: at(time.Minute), WakeupAt: at(time.Hour),
		WaitingSignal: "paid", Attempt: 2, MaxAttempts: 1 << 40, CancelRequested: true, LastCommitID: "commit-6",
		Input: []byte{0x00, 0xff, 0x01}, Output: []byte("not json"), Error: "boom",
		CreatedAt: *at(-time.Hour),
	}
}

func TestCreateAppliesDefaults(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		want := storage.Execution{
			ID: "exec", WorkflowName: "order", Queue: storage.DefaultQueue, Status: storage.StatusPending, Version: 1,
			CreatedAt: baseTime, UpdatedAt: baseTime,
		}
		expectExecution(t, mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "order"}), want)
		expectExecution(t, mustGet(t, store, "exec"), want)
	})
}

func TestCreateKeepsEveryField(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		want := leasedExecution()
		want.UpdatedAt = baseTime
		expectExecution(t, mustCreate(t, store, leasedExecution()), want)
		expectExecution(t, mustGet(t, store, "leased"), want)
	})
}

func TestCreateDistinguishesEmptyFromMissingPayload(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		mustCreate(t, store, storage.Execution{ID: "exec", Input: []byte{}})
		got := mustGet(t, store, "exec")
		if got.Input == nil || len(got.Input) != 0 || got.Output != nil {
			t.Fatalf("expected empty input and no output, got input=%#v output=%#v", got.Input, got.Output)
		}
	})
}

func TestGetMissingExecution(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		if _, err := store.GetExecution(context.Background(), "missing"); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})
}

func TestReturnedTimesMatchStoredMicrosecondsInUTC(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("UTC+7", 7*60*60)
	nanos := time.Date(2026, 1, 1, 19, 0, 0, 123456789, zone)
	micros := time.Date(2026, 1, 1, 12, 0, 0, 123456000, time.UTC)
	clock := fixedClock(nanos)
	store := postgrestest.NewStore(t, clock)

	want := storage.Execution{
		ID: "exec", Queue: storage.DefaultQueue, Status: storage.StatusPending, Version: 1,
		WakeupAt: &micros, LeaseExpiresAt: &micros, CreatedAt: micros, UpdatedAt: micros,
	}
	expectExecution(t, mustCreate(t, store, storage.Execution{ID: "exec", WakeupAt: &nanos, LeaseExpiresAt: &nanos, CreatedAt: nanos}), want)
	expectExecution(t, mustGet(t, store, "exec"), want)
}

type fixedClock time.Time

func (c fixedClock) Now() time.Time { return time.Time(c) }

func TestConcurrentCreateReturnsTheWinnersExecution(t *testing.T) {
	onEachBackend(t, func(t *testing.T, store storage.Store, _ *storagetest.ManualClock) {
		const callers = 16
		var createdCount atomic.Int32
		var wg sync.WaitGroup
		results := make([]storage.Execution, callers)
		start := make(chan struct{})
		for i := range callers {
			wg.Go(func() {
				<-start
				stored, created, err := store.CreateExecution(context.Background(), storage.Execution{IdempotencyKey: "key", Input: fmt.Append(nil, i)})
				if err != nil {
					t.Errorf("CreateExecution: %v", err)
				}
				if created {
					createdCount.Add(1)
				}
				results[i] = stored
			})
		}
		close(start)
		wg.Wait()
		if createdCount.Load() != 1 {
			t.Fatalf("expected 1 creation, got %d", createdCount.Load())
		}
		stored := mustGet(t, store, results[0].ID)
		for _, result := range results {
			expectExecution(t, result, stored)
		}
	})
}

func TestCreateWaitsForInFlightDuplicateUnderSerializableDefault(t *testing.T) {
	t.Parallel()
	for _, workflow := range []string{"winner", "loser"} {
		t.Run(workflow, func(t *testing.T) {
			t.Parallel()
			testCreateWaitsForInFlightDuplicate(t, workflow)
		})
	}
}

func testCreateWaitsForInFlightDuplicate(t *testing.T, workflow string) {
	ctx := context.Background()
	pool := postgrestest.NewPool(t)
	config := pool.Config()
	config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "serializable"
	serializable, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(serializable.Close)
	store := postgrestest.NewStoreOn(t, serializable, fixedClock(baseTime))

	competing, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer competing.Rollback(ctx)
	if _, err := competing.Exec(ctx, `
		INSERT INTO camille_executions (id, workflow_name, queue, idempotency_key, status, version, lease_owner, lease_token,
			waiting_signal, attempt, max_attempts, cancel_requested, last_commit_id, error, created_at, updated_at)
		VALUES ('exec', 'winner', 'default', '', 'pending', 1, '', 0, '', 0, 0, false, '', '', $1, $1)`, baseTime); err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		stored  storage.Execution
		created bool
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		stored, created, err := store.CreateExecution(ctx, storage.Execution{ID: "exec", WorkflowName: workflow})
		done <- outcome{stored, created, err}
	}()
	select {
	case got := <-done:
		t.Fatalf("expected the create to wait for the competing insert, got %+v", got)
	case <-time.After(200 * time.Millisecond):
	}
	if err := competing.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if workflow == "winner" {
		if got.err != nil || got.created || got.stored.ID != "exec" {
			t.Fatalf("expected the winner's execution, got %+v", got)
		}
		return
	}
	var conflict *storage.WorkflowConflictError
	if !errors.As(got.err, &conflict) || got.created || conflict.ExistingWorkflow != "winner" {
		t.Fatalf("expected a conflict with the winner, got %+v", got)
	}
}

func TestDefaultClockIsRealTime(t *testing.T) {
	t.Parallel()
	store := postgres.New(postgrestest.NewPool(t), postgres.WithClock(nil))
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-time.Millisecond)
	if stored := mustCreate(t, store, storage.Execution{ID: "exec"}); stored.CreatedAt.Before(before) || stored.CreatedAt.After(time.Now()) {
		t.Fatalf("expected the current time, got %s", stored.CreatedAt)
	}
}

func TestRepeatedCreateIsAcknowledgedByACommitThatWaitsForReplication(t *testing.T) {
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, storage.RealClock{})
	exec := storage.Execution{ID: "exec", WorkflowName: "order"}
	mustCreate(t, store, exec)
	if _, created, err := store.CreateExecution(context.Background(), exec); created || err != nil {
		t.Fatalf("expected the existing execution, got created %t, %v", created, err)
	}
	expectStrings(t, queryStrings(t, pool, "SELECT 'locked ' || (xmax <> 0) FROM camille_executions"), "locked true")
}
