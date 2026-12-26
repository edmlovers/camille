package storagetest

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func runRecoveryCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	t.Run("ClaimOnlyRegisteredWorkflows", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "old", WorkflowName: "old-wf"})
		createExecution(t, store, storage.Execution{ID: "new", WorkflowName: "new-wf"})
		createExecution(t, store, storage.Execution{ID: "unknown", WorkflowName: "unknown-wf"})

		none, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, nil, testLeaseTTL, 10)
		if err != nil || len(none) != 0 {
			t.Fatalf("expected no claims without workflow names, got %d err=%v", len(none), err)
		}
		only, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"new-wf"}, testLeaseTTL, 1)
		if err != nil || len(only) != 1 || only[0].Execution.ID != "new" {
			t.Fatalf("expected only new claimed, got %+v err=%v", only, err)
		}
		rest, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"new-wf", "old-wf"}, testLeaseTTL, 10)
		if err != nil || len(rest) != 1 || rest[0].Execution.ID != "old" {
			t.Fatalf("expected only old claimed, got %+v err=%v", rest, err)
		}
		if got := getExecution(t, store, "unknown"); got.Status != storage.StatusPending || got.Version != 1 {
			t.Fatalf("expected unknown untouched, got status=%s version=%d", got.Status, got.Version)
		}
	})

	t.Run("ProbeSucceedsWithoutChangingAnything", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		var probes sync.WaitGroup
		for range 8 {
			probes.Go(func() {
				if err := store.Probe(ctx); err != nil {
					t.Errorf("Probe: %v", err)
				}
			})
		}
		probes.Wait()
		if got := getExecution(t, store, "exec"); !reflect.DeepEqual(got, held) {
			t.Fatalf("expected %+v unchanged, got %+v", held, got)
		}
		if all, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{}); err != nil || len(all) != 1 {
			t.Fatalf("expected one execution, got %d err=%v", len(all), err)
		}
	})

	t.Run("CanceledProbeProvesNothing", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := store.Probe(canceled); !storage.IsTransient(err) {
			t.Fatalf("expected a transient error, got %v", err)
		}
	})

	t.Run("RecoverExpiredReturnsLeaseToPending", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 3})
		createExecution(t, store, storage.Execution{ID: "other-queue", Queue: "other", MaxAttempts: 3})
		held := claimOne(t, store, "w1")
		if claimed, err := store.ClaimExecutions(ctx, "w1", "other", []string{testWorkflow}, testLeaseTTL, 1); err != nil || len(claimed) != 1 {
			t.Fatalf("claim on other queue: got %d err=%v", len(claimed), err)
		}

		clock.Advance(testLeaseTTL - time.Second)
		recoverExpired(t, store, 0)
		clock.Advance(time.Second)
		expectNothingClaimable(t, store)
		if n, err := store.RecoverExpired(ctx, storage.DefaultQueue, 0); err != nil || len(n) != 0 {
			t.Fatalf("expected limit 0 to recover nothing, got %+v err=%v", n, err)
		}
		recoverExpired(t, store, 1)

		got := getExecution(t, store, "exec")
		if got.Status != storage.StatusPending || got.Attempt != 1 || got.LeaseOwner != "" || got.LeaseExpiresAt != nil {
			t.Fatalf("expected released pending execution with attempt=1, got %+v", got)
		}
		if other := getExecution(t, store, "other-queue"); other.Status != storage.StatusRunning {
			t.Fatalf("expected other queue untouched, got %s", other.Status)
		}
		if next := claimOne(t, store, "w2"); next.LeaseToken <= held.LeaseToken {
			t.Fatalf("expected higher fencing token than %d, got %d", held.LeaseToken, next.LeaseToken)
		}
	})

	t.Run("RecoverExpiredCancelsCancelRequested", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 1})
		held := claimOne(t, store, "w1")
		if err := store.CancelExecution(ctx, "exec"); err != nil {
			t.Fatalf("CancelExecution: %v", err)
		}
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusRunning || got.Version != held.Version {
			t.Fatalf("expected cancel to leave a running execution at version %d, got status=%s version=%d", held.Version, got.Status, got.Version)
		}

		clock.Advance(testLeaseTTL)
		recoverExpired(t, store, 1)
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusCanceled {
			t.Fatalf("expected canceled, got %s", got.Status)
		}
	})

	t.Run("ConcurrentRecoverExpiredRecoversOnce", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		const executions = 24
		for i := range executions {
			createExecution(t, store, storage.Execution{ID: fmt.Sprintf("exec-%02d", i), MaxAttempts: 5})
		}
		claimed, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{testWorkflow}, testLeaseTTL, executions)
		if err != nil || len(claimed) != executions {
			t.Fatalf("claimed %d err=%v", len(claimed), err)
		}
		clock.Advance(testLeaseTTL)

		var total atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for {
					recovered, err := store.RecoverExpired(ctx, storage.DefaultQueue, 3)
					n := len(recovered)
					if err != nil {
						t.Errorf("RecoverExpired: %v", err)
						return
					}
					if n > 3 {
						t.Errorf("RecoverExpired exceeded its limit: %d", n)
					}
					if n == 0 {
						return
					}
					total.Add(int64(n))
				}
			}()
		}
		close(start)
		wg.Wait()

		if total.Load() != executions {
			t.Fatalf("expected %d recoveries, got %d", executions, total.Load())
		}
		for _, c := range claimed {
			got := getExecution(t, store, c.Execution.ID)
			if got.Status != storage.StatusPending || got.Attempt != 1 {
				t.Fatalf("expected %s pending with attempt=1, got status=%s attempt=%d", got.ID, got.Status, got.Attempt)
			}
		}
	})
}
