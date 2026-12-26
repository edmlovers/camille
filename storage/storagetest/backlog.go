package storagetest

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func expectBacklog(t *testing.T, store storage.Store, queue string, limit int, want ...storage.WorkflowBacklog) {
	t.Helper()
	backlogs, err := store.MeasureBacklog(context.Background(), queue, limit)
	if err != nil {
		t.Fatalf("MeasureBacklog: %v", err)
	}
	if len(backlogs) != len(want) || len(want) > 0 && !reflect.DeepEqual(backlogs, want) {
		t.Fatalf("expected backlog %+v, got %+v", want, backlogs)
	}
}

func runBacklogCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()
	after := func(d time.Duration) *time.Time {
		instant := baseTime.Add(d)
		return &instant
	}

	t.Run("BacklogCountsOnlyReadyExecutionsByWorkflow", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		expectBacklog(t, store, "", 10)
		createExecution(t, store, storage.Execution{ID: "running", WorkflowName: testWorkflow})
		claimOne(t, store, "w1")
		clock.Advance(time.Minute)
		for _, exec := range []storage.Execution{
			{ID: "new", WorkflowName: "ship"},
			{ID: "backoff-over", WorkflowName: "ship", WakeupAt: after(30 * time.Second)},
			{ID: "backing-off", WorkflowName: "ship", WakeupAt: after(time.Hour)},
			{ID: "slept", WorkflowName: "bill", Status: storage.StatusWaiting, WakeupAt: after(20 * time.Second)},
			{ID: "sleeping", WorkflowName: "bill", Status: storage.StatusWaiting, WakeupAt: after(time.Hour)},
			{ID: "awaiting-signal", WorkflowName: "approve", Status: storage.StatusWaiting, WaitingSignal: "go"},
			{ID: "completed", WorkflowName: "archive", Status: storage.StatusCompleted},
			{ID: "failed", WorkflowName: "archive", Status: storage.StatusFailed},
			{ID: "canceled", WorkflowName: "archive", Status: storage.StatusCanceled},
			{ID: "elsewhere", WorkflowName: "ship", Queue: "other"},
		} {
			createExecution(t, store, exec)
		}

		expectBacklog(t, store, storage.DefaultQueue, 10,
			storage.WorkflowBacklog{WorkflowName: "bill", Ready: 1, OldestReadySince: *after(20 * time.Second)},
			storage.WorkflowBacklog{WorkflowName: "ship", Ready: 2, OldestReadySince: *after(30 * time.Second)})
		expectBacklog(t, store, "other", 10, storage.WorkflowBacklog{WorkflowName: "ship", Ready: 1, OldestReadySince: *after(time.Minute)})
		expectBacklog(t, store, "", 0)
	})

	t.Run("BacklogAgeStartsWhenAnExecutionBecomesReady", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "woken", Status: storage.StatusWaiting, WaitingSignal: "go"})
		clock.Advance(time.Hour)
		mustDeliver(t, store, "woken", storage.Signal{ID: "s1", Name: "go"})
		clock.Advance(time.Minute)
		expectBacklog(t, store, "", 10, storage.WorkflowBacklog{WorkflowName: testWorkflow, Ready: 1, OldestReadySince: *after(time.Hour)})

		claimOne(t, store, "w1")
		clock.Advance(testLeaseTTL)
		expectBacklog(t, store, "", 10)
		recoverExpired(t, store, 1)
		expectBacklog(t, store, "", 10, storage.WorkflowBacklog{WorkflowName: testWorkflow, Ready: 1, OldestReadySince: clock.Now()})
	})

	t.Run("BacklogCountStopsAtItsLimitForEachWorkflow", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		for i := range 5 {
			createExecution(t, store, storage.Execution{ID: fmt.Sprintf("many-%d", i), WorkflowName: "many"})
			createExecution(t, store, storage.Execution{ID: fmt.Sprintf("timed-%d", i), WorkflowName: "many", WakeupAt: after(time.Second)})
			clock.Advance(time.Second)
		}
		createExecution(t, store, storage.Execution{ID: "few", WorkflowName: "few"})
		expectBacklog(t, store, "", 3,
			storage.WorkflowBacklog{WorkflowName: "few", Ready: 1, OldestReadySince: clock.Now()},
			storage.WorkflowBacklog{WorkflowName: "many", Ready: 3, OldestReadySince: baseTime})
	})

	t.Run("RecoverExpiredReportsWhatBecameOfEachExecution", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		for _, exec := range []storage.Execution{{ID: "crashed", MaxAttempts: 3}, {ID: "poisoned", MaxAttempts: 1}, {ID: "stopped", MaxAttempts: 3}} {
			createExecution(t, store, exec)
			claimOne(t, store, "w1")
			clock.Advance(time.Second)
		}
		mustCancel(t, store, "stopped")
		clock.Advance(testLeaseTTL)
		recovered, err := store.RecoverExpired(ctx, storage.DefaultQueue, 10)
		want := []storage.RecoveredExecution{
			{ID: "crashed", WorkflowName: testWorkflow, Status: storage.StatusPending, Attempt: 1},
			{ID: "poisoned", WorkflowName: testWorkflow, Status: storage.StatusFailed, Attempt: 1},
			{ID: "stopped", WorkflowName: testWorkflow, Status: storage.StatusCanceled},
		}
		if err != nil || !reflect.DeepEqual(recovered, want) {
			t.Fatalf("expected %+v, got %+v err=%v", want, recovered, err)
		}
	})
}
