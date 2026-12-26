package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
	"github.com/edmlovers/camille/storage/storagetest"
)

const leaseTTL = 10 * time.Second

func newWorkerStores(t *testing.T, clock storage.Clock, workers int) []*postgres.Store {
	t.Helper()
	dsn := postgrestest.NewDSN(t)
	stores := make([]*postgres.Store, workers)
	for i := range stores {
		stores[i] = postgrestest.NewStoreOn(t, postgrestest.OpenPool(t, dsn), clock)
	}
	return stores
}

func claim(ctx context.Context, store storage.Store, limit int) ([]storage.ClaimedExecution, error) {
	return store.ClaimExecutions(ctx, "worker", "", []string{"wf"}, leaseTTL, limit)
}

func mustClaimOne(t *testing.T, store storage.Store) storage.Execution {
	t.Helper()
	claimed, err := claim(context.Background(), store, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected 1 claim, got %d err=%v", len(claimed), err)
	}
	return claimed[0].Execution
}

func checkpoint(held storage.Execution, commitID string, events ...storage.JournalEvent) storage.CommitTurnRequest {
	return storage.CommitTurnRequest{
		ExecutionID: held.ID, CommitID: commitID, LeaseToken: held.LeaseToken, ExpectedVersion: held.Version,
		NewStatus: storage.StatusRunning, KeepLease: true, LeaseTTL: leaseTTL, Events: events,
	}
}

func waitForSignal(held storage.Execution, commitID string, name string) storage.CommitTurnRequest {
	return storage.CommitTurnRequest{
		ExecutionID: held.ID, CommitID: commitID, LeaseToken: held.LeaseToken, ExpectedVersion: held.Version,
		NewStatus: storage.StatusWaiting, WaitingSignal: name,
	}
}

func TestManyWorkersClaimEachExecutionOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := newWorkerStores(t, fixedClock(baseTime), 4)
	const executions = 400
	for i := range executions {
		mustCreate(t, stores[0], storage.Execution{ID: fmt.Sprintf("exec-%03d", i), WorkflowName: "wf"})
	}

	var mu sync.Mutex
	claims := make(map[string]int)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range 16 {
		wg.Go(func() {
			<-start
			for {
				claimed, err := claim(ctx, stores[worker%len(stores)], 7)
				if err != nil {
					t.Errorf("ClaimExecutions: %v", err)
					return
				}
				if len(claimed) == 0 {
					return
				}
				mu.Lock()
				for _, c := range claimed {
					claims[c.Execution.ID]++
					if c.Execution.LeaseToken != 1 || c.Execution.Version != 2 {
						t.Errorf("expected a first claim, got %+v", c.Execution)
					}
				}
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()
	if len(claims) != executions {
		t.Fatalf("expected %d claimed executions, got %d", executions, len(claims))
	}
	for id, count := range claims {
		if count != 1 {
			t.Errorf("%s was claimed %d times", id, count)
		}
	}
}

func TestLeaseIsEitherRenewedOrRecovered(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clock := storagetest.NewManualClock(baseTime)
	stores := newWorkerStores(t, clock, 3)
	const executions = 60
	for i := range executions {
		mustCreate(t, stores[0], storage.Execution{ID: fmt.Sprintf("exec-%02d", i), WorkflowName: "wf"})
	}
	renewedTotal, recoveredTotal := 0, 0
	for round := range 25 {
		held, err := claim(ctx, stores[0], executions)
		if err != nil || len(held) == 0 {
			t.Fatalf("round %d: claimed %d err=%v", round, len(held), err)
		}
		clock.Advance(leaseTTL)

		renewals := make([]error, len(held))
		recovered := make([]int, 4)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for worker := range 4 {
			wg.Go(func() {
				<-start
				for i := worker; i < len(held); i += 4 {
					renewals[i] = stores[0].RenewLease(ctx, held[i].Execution.ID, held[i].Execution.LeaseToken, leaseTTL)
				}
			})
			wg.Go(func() {
				<-start
				for range 5 {
					batch, err := stores[1+worker%2].RecoverExpired(ctx, "", 3)
					if err != nil {
						t.Errorf("RecoverExpired: %v", err)
					}
					recovered[worker] += len(batch)
				}
			})
		}
		close(start)
		wg.Wait()

		lost := 0
		for i, err := range renewals {
			got := mustGet(t, stores[0], held[i].Execution.ID)
			switch {
			case err == nil:
				renewedTotal++
				if got.Status != storage.StatusRunning || got.Attempt != held[i].Execution.Attempt || !got.LeaseExpiresAt.Equal(clock.Now().Add(leaseTTL)) {
					t.Fatalf("round %d: a renewed lease was recovered: %+v", round, got)
				}
			case errors.Is(err, storage.ErrStaleLease):
				lost++
				if got.Status != storage.StatusPending || got.Attempt != held[i].Execution.Attempt+1 {
					t.Fatalf("round %d: expected a lost lease to be recovered once: %+v", round, got)
				}
			default:
				t.Fatalf("RenewLease: %v", err)
			}
		}
		total := 0
		for _, count := range recovered {
			total += count
		}
		if total != lost {
			t.Fatalf("round %d: %d recoveries for %d lost leases", round, total, lost)
		}
		recoveredTotal += total
		clock.Advance(leaseTTL)
		if _, err := stores[0].RecoverExpired(ctx, "", executions); err != nil {
			t.Fatal(err)
		}
	}
	if renewedTotal == 0 || recoveredTotal == 0 {
		t.Fatalf("expected both outcomes to occur, got %d renewals and %d recoveries", renewedTotal, recoveredTotal)
	}
}

type rowLock struct {
	pool *pgxpool.Pool
	tx   pgx.Tx
}

func holdExecution(t *testing.T, pool *pgxpool.Pool, execID string) rowLock {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	if _, err := tx.Exec(ctx, "SELECT 1 FROM camille_executions WHERE id = $1 FOR UPDATE", execID); err != nil {
		t.Fatal(err)
	}
	return rowLock{pool, tx}
}

func (l rowLock) awaitBlocked(t *testing.T, sessions int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var blocked int
		err := l.pool.QueryRow(context.Background(), `
			SELECT count(DISTINCT l.pid) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			WHERE l.relation = 'camille_executions'::regclass AND a.wait_event_type = 'Lock'`).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked == sessions {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d sessions blocked on the execution, got %d", sessions, blocked)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (l rowLock) release(t *testing.T) {
	t.Helper()
	if err := l.tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func runInLockOrder(t *testing.T, pool *pgxpool.Pool, execID string, calls ...func() error) {
	t.Helper()
	lock := holdExecution(t, pool, execID)
	errs := make([]error, len(calls))
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Go(func() { errs[i] = call() })
		lock.awaitBlocked(t, i+1)
	}
	lock.release(t)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

func TestLeaseIsExtendedFromTheMomentTheRowIsLocked(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, extend := range map[string]func(store storage.Store, held storage.Execution) error{
		"RenewLease": func(store storage.Store, held storage.Execution) error {
			return store.RenewLease(ctx, held.ID, held.LeaseToken, leaseTTL)
		},
		"CommitTurn": func(store storage.Store, held storage.Execution) error {
			_, err := store.CommitTurn(ctx, checkpoint(held, "commit"))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clock := storagetest.NewManualClock(baseTime)
			pool := postgrestest.NewPool(t)
			store := postgrestest.NewStoreOn(t, pool, clock)
			mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
			held := mustClaimOne(t, store)

			lock := holdExecution(t, pool, "exec")
			done := make(chan error, 1)
			go func() { done <- extend(store, held) }()
			lock.awaitBlocked(t, 1)
			clock.Advance(time.Minute)
			lock.release(t)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if got := mustGet(t, store, "exec"); !got.LeaseExpiresAt.Equal(clock.Now().Add(leaseTTL)) {
				t.Fatalf("expected the lease to last until %s, got %s", clock.Now().Add(leaseTTL), got.LeaseExpiresAt)
			}
		})
	}
}

func TestDiscoverySkipsLockedExecutions(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	clock := storagetest.NewManualClock(baseTime)
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, clock)
	for _, id := range []string{"a", "b", "c"} {
		mustCreate(t, store, storage.Execution{ID: id, WorkflowName: "wf"})
	}

	lock := holdExecution(t, pool, "a")
	claimed, err := claim(ctx, store, 1)
	if err != nil || len(claimed) != 1 || claimed[0].Execution.ID != "b" {
		t.Fatalf("expected the claim to skip the locked execution, got %+v err=%v", claimed, err)
	}
	lock.release(t)
	if claimed, err := claim(ctx, store, 10); err != nil || len(claimed) != 2 {
		t.Fatalf("expected the remaining 2 executions, got %d err=%v", len(claimed), err)
	}

	clock.Advance(leaseTTL)
	lock = holdExecution(t, pool, "a")
	if recovered, err := store.RecoverExpired(ctx, "", 2); err != nil || len(recovered) != 2 {
		t.Fatalf("expected recovery to fill its limit past the locked execution, got %+v err=%v", recovered, err)
	}
	lock.release(t)
	if got := mustGet(t, store, "a"); got.Status != storage.StatusRunning {
		t.Fatalf("expected the locked execution to be left alone, got %s", got.Status)
	}
}

func TestSignalIsNeverLostWhileParking(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, signalFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("signal first %t", signalFirst), func(t *testing.T) {
			t.Parallel()
			pool := postgrestest.NewPool(t)
			store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
			mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
			held := mustClaimOne(t, store)

			var parked storage.CommitTurnResult
			park := func() (err error) {
				parked, err = store.CommitTurn(ctx, waitForSignal(held, "park", "go"))
				return err
			}
			deliver := func() error {
				return store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go"})
			}
			if signalFirst {
				runInLockOrder(t, pool, "exec", deliver, park)
			} else {
				runInLockOrder(t, pool, "exec", park, deliver)
			}
			if parked.WokenBySignal != signalFirst {
				t.Fatalf("expected WokenBySignal=%t, got %t", signalFirst, parked.WokenBySignal)
			}
			if got := mustGet(t, store, "exec"); got.Status != storage.StatusPending || got.WaitingSignal != "" {
				t.Fatalf("lost wakeup: %+v", got)
			}
			mustClaimOne(t, store)
		})
	}
}

func TestCancellationRacingCommitAlwaysTakesEffect(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, cancelFirst := range []bool{true, false} {
		for _, keepLease := range []bool{true, false} {
			t.Run(fmt.Sprintf("cancel first %t, keep lease %t", cancelFirst, keepLease), func(t *testing.T) {
				t.Parallel()
				pool := postgrestest.NewPool(t)
				store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
				mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
				held := mustClaimOne(t, store)

				request := waitForSignal(held, "commit", "go")
				if keepLease {
					request = checkpoint(held, "commit")
				}
				commit := func() error {
					_, err := store.CommitTurn(ctx, request)
					return err
				}
				cancel := func() error { return store.CancelExecution(ctx, "exec") }
				if cancelFirst {
					runInLockOrder(t, pool, "exec", cancel, commit)
				} else {
					runInLockOrder(t, pool, "exec", commit, cancel)
				}

				got := mustGet(t, store, "exec")
				if !keepLease {
					if got.Status != storage.StatusCanceled || got.WaitingSignal != "" {
						t.Fatalf("expected a released execution to be canceled, got %+v", got)
					}
					return
				}
				if got.Status != storage.StatusRunning || got.Version != held.Version+1 {
					t.Fatalf("expected the checkpoint to be kept, got %+v", got)
				}
				if err := store.RenewLease(ctx, "exec", held.LeaseToken, leaseTTL); !errors.Is(err, storage.ErrExecutionCanceled) {
					t.Fatalf("expected ErrExecutionCanceled, got %v", err)
				}
			})
		}
	}
}

func isDefiniteAnswer(err error) bool {
	for _, definite := range []error{storage.ErrStaleLease, storage.ErrExecutionCanceled, storage.ErrExecutionFinished, storage.ErrInvalidTransition} {
		if errors.Is(err, definite) {
			return true
		}
	}
	return err == nil
}

func TestMixedOperationsNeitherDeadlockNorCorruptTheJournal(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	clock := storagetest.NewManualClock(baseTime)
	stores := newWorkerStores(t, clock, 4)
	const executions = 5
	for i := range executions {
		mustCreate(t, stores[0], storage.Execution{ID: fmt.Sprintf("exec-%d", i), WorkflowName: "wf"})
	}

	var mu sync.Mutex
	committed := make(map[string]int)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range 16 {
		wg.Go(func() {
			random := rand.New(rand.NewPCG(uint64(worker), 0))
			store := stores[worker%len(stores)]
			check := func(operation string, err error) bool {
				if !isDefiniteAnswer(err) {
					t.Errorf("%s: %v", operation, err)
				}
				return err == nil
			}
			<-start
			for i := range 60 {
				id := fmt.Sprintf("exec-%d", random.IntN(executions))
				switch random.IntN(8) {
				case 0:
					check("DeliverSignal", store.DeliverSignal(ctx, id, storage.Signal{ID: fmt.Sprintf("%d-%d", worker, i), Name: "go"}))
				case 1:
					clock.Advance(time.Second)
					_, err := store.RecoverExpired(ctx, "", executions)
					check("RecoverExpired", err)
				case 2:
					check("CancelExecution", store.CancelExecution(ctx, id))
				case 3:
					if check("RetryExecution", store.RetryExecution(ctx, id, storage.RetryRequest{ID: fmt.Sprintf("%d-%d", worker, i)})) {
						mu.Lock()
						committed[id]++
						mu.Unlock()
					}
				default:
					claimed, err := claim(ctx, store, 3)
					check("ClaimExecutions", err)
					for _, c := range claimed {
						held := c.Execution
						journal, err := store.LoadJournal(ctx, held.ID)
						check("LoadJournal", err)
						check("RenewLease", store.RenewLease(ctx, held.ID, held.LeaseToken, leaseTTL))
						signals, err := store.ListUnconsumedSignals(ctx, held.ID, "go")
						check("ListUnconsumedSignals", err)
						seq := int64(len(journal) + 1)
						request := waitForSignal(held, fmt.Sprintf("%d-%d-%s", worker, i, held.ID), "go")
						request.Events = []storage.JournalEvent{{Seq: seq, Type: storage.EventSignalReceived}}
						if len(signals) > 0 {
							request.ConsumeSignal = &storage.SignalConsumption{ID: signals[0].ID, Seq: seq}
						}
						if _, err := store.CommitTurn(ctx, request); check("CommitTurn", err) {
							mu.Lock()
							committed[held.ID]++
							mu.Unlock()
						}
					}
				}
			}
		})
	}
	close(start)
	wg.Wait()

	for i := range executions {
		id := fmt.Sprintf("exec-%d", i)
		journal, err := stores[0].LoadJournal(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(journal) != committed[id] {
			t.Errorf("%s: expected %d journal events, got %d", id, committed[id], len(journal))
		}
		for i, ev := range journal {
			if ev.Seq != int64(i+1) {
				t.Errorf("%s: journal has a gap at %d: %+v", id, i+1, ev)
			}
		}
		exec := mustGet(t, stores[0], id)
		signals, err := stores[0].ListUnconsumedSignals(ctx, id, "go")
		if err != nil {
			t.Fatal(err)
		}
		if exec.Status == storage.StatusWaiting && len(signals) > 0 {
			t.Errorf("%s: waiting with %d buffered signals", id, len(signals))
		}
	}
}
