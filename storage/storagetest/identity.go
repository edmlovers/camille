package storagetest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func runIdentityCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	t.Run("DerivedIdentityIsStable", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		for _, tc := range []struct{ queue, key, wantID string }{
			{"", "order-42", "idem-531ae1e4a7a37ea1ed08e1c483cb2e8db397aeaf50b7cc7ae871ee61ccbae919"},
			{"orders", "idem-1", "idem-913306fa9f99fc354628717ec6faf355ccf7f58ddb3ad65dbbdd5562d88942be"},
		} {
			stored := createExecution(t, store, storage.Execution{Queue: tc.queue, IdempotencyKey: tc.key})
			if stored.ID != tc.wantID || stored.IdempotencyKey != tc.key {
				t.Fatalf("expected ID %s for (%q, %q), got %s with key %q", tc.wantID, tc.queue, tc.key, stored.ID, stored.IdempotencyKey)
			}
		}
		_, created, err := store.CreateExecution(ctx, storage.Execution{WorkflowName: testWorkflow, Queue: storage.DefaultQueue, IdempotencyKey: "order-42"})
		if err != nil || created {
			t.Fatalf("expected the empty queue and the default queue to share keys, got created=%v err=%v", created, err)
		}
	})

	t.Run("DerivedIdentityIsUnambiguous", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		for _, pair := range [][2]string{{"ab", "c"}, {"a", "bc"}, {"a:b", "c"}, {"a", "b:c"}, {"a/b", "c"}, {"a", "b/c"}, {"1", "11"}, {"11", "1"}} {
			createExecution(t, store, storage.Execution{Queue: pair[0], IdempotencyKey: pair[1]})
		}
	})

	t.Run("RejectAmbiguousOrMissingIdentity", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		for _, exec := range []storage.Execution{
			{ID: "exec", IdempotencyKey: "key", WorkflowName: testWorkflow},
			{WorkflowName: testWorkflow},
		} {
			if _, created, err := store.CreateExecution(ctx, exec); created || !errors.Is(err, storage.ErrPermanent) {
				t.Fatalf("expected ErrPermanent for ID=%q key=%q, got created=%v err=%v", exec.ID, exec.IdempotencyKey, created, err)
			}
		}
		if all, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{}); err != nil || len(all) != 0 {
			t.Fatalf("expected nothing stored, got %d err=%v", len(all), err)
		}
	})

	t.Run("IdentityBelongsToOneWorkflow", func(t *testing.T) {
		for name, identity := range map[string]storage.Execution{"IdempotencyKey": {IdempotencyKey: "order-1"}, "ExecutionID": {ID: "order-1"}} {
			t.Run(name, func(t *testing.T) {
				store := newStore(t, NewManualClock(baseTime))
				start := func(workflow string, input string) (storage.Execution, bool, error) {
					exec := identity
					exec.WorkflowName, exec.Input = workflow, []byte(input)
					return store.CreateExecution(ctx, exec)
				}
				charge, created, err := start("charge", "1")
				if err != nil || !created {
					t.Fatalf("CreateExecution: created=%v err=%v", created, err)
				}
				want := storage.WorkflowConflictError{ExecutionID: charge.ID, IdempotencyKey: identity.IdempotencyKey, ExistingWorkflow: "charge", RequestedWorkflow: "ship", ExistingQueue: storage.DefaultQueue, RequestedQueue: storage.DefaultQueue}
				for _, status := range []storage.ExecutionStatus{storage.StatusPending, storage.StatusCompleted} {
					var conflict *storage.WorkflowConflictError
					got, created, err := start("ship", "1")
					if created || got.ID != "" || !errors.As(err, &conflict) || *conflict != want || !errors.Is(err, storage.ErrPermanent) || storage.IsTransient(err) {
						t.Fatalf("expected %+v for a %s execution, got %+v created=%v err=%v", want, status, got, created, err)
					}
					for _, input := range []string{"1", "2"} {
						if again, created, err := start("charge", input); err != nil || created || again.ID != charge.ID || string(again.Input) != "1" {
							t.Fatalf("expected the resent start to return the execution, got %+v created=%v err=%v", again, created, err)
						}
					}
					if status == storage.StatusPending {
						claimed, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"charge"}, testLeaseTTL, 1)
						if err != nil || len(claimed) != 1 {
							t.Fatalf("ClaimExecutions: %+v err=%v", claimed, err)
						}
						done := releaseRequest(claimed[0].Execution, "done")
						done.NewStatus = storage.StatusCompleted
						mustCommit(t, store, done)
					}
				}
			})
		}
	})

	t.Run("ExecutionIDBelongsToOneQueue", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		start := func(queue string) (storage.Execution, bool, error) {
			return store.CreateExecution(ctx, storage.Execution{ID: "order-1", WorkflowName: "charge", Queue: queue})
		}
		if _, created, err := start("orders"); err != nil || !created {
			t.Fatalf("CreateExecution: created=%v err=%v", created, err)
		}
		if again, created, err := start("orders"); err != nil || created || again.Queue != "orders" {
			t.Fatalf("expected the resent start to return the execution, got %+v created=%v err=%v", again, created, err)
		}
		for requested, resolved := range map[string]string{"": storage.DefaultQueue, "refunds": "refunds"} {
			want := storage.WorkflowConflictError{ExecutionID: "order-1", ExistingWorkflow: "charge", RequestedWorkflow: "charge", ExistingQueue: "orders", RequestedQueue: resolved}
			var conflict *storage.WorkflowConflictError
			got, created, err := start(requested)
			if created || got.ID != "" || !errors.As(err, &conflict) || *conflict != want || !errors.Is(err, storage.ErrPermanent) || !strings.Contains(err.Error(), "orders") || !strings.Contains(err.Error(), resolved) {
				t.Fatalf("expected %+v, got %+v created=%v err=%v", want, got, created, err)
			}
		}
	})

	t.Run("ConcurrentCreateSameKeyCreatesOne", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		const callers = 16
		var createdCount atomic.Int32
		var wg sync.WaitGroup
		ids := make([]string, callers)
		start := make(chan struct{})
		for i := range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				exec, created, err := store.CreateExecution(ctx, storage.Execution{WorkflowName: testWorkflow, IdempotencyKey: "same"})
				if err != nil {
					t.Errorf("CreateExecution: %v", err)
					return
				}
				if created {
					createdCount.Add(1)
				}
				ids[i] = exec.ID
			}()
		}
		close(start)
		wg.Wait()

		if createdCount.Load() != 1 {
			t.Fatalf("expected exactly 1 creation, got %d", createdCount.Load())
		}
		for _, id := range ids {
			if id != ids[0] {
				t.Fatalf("expected every caller to get %s, got %s", ids[0], id)
			}
		}
		if all, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{}); err != nil || len(all) != 1 {
			t.Fatalf("expected 1 execution, got %d err=%v", len(all), err)
		}
	})
}
