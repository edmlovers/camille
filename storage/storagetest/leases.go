package storagetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func runLeaseCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	t.Run("LeaseOperationsOnMissingExecution", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		_, commitErr := store.CommitTurn(ctx, checkpointRequest(storage.Execution{ID: "missing"}, "commit"))
		_, signalsErr := store.ListUnconsumedSignals(ctx, "missing", "")
		for operation, err := range map[string]error{
			"CommitTurn":            commitErr,
			"ListUnconsumedSignals": signalsErr,
			"RenewLease":            store.RenewLease(ctx, "missing", 1, testLeaseTTL),
			"DeliverSignal":         store.DeliverSignal(ctx, "missing", storage.Signal{ID: "s1", Name: "go"}),
		} {
			if !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("%s: expected ErrNotFound, got %v", operation, err)
			}
		}
	})

	t.Run("StaleRenewalOutranksCancellation", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		if err := store.CancelExecution(ctx, "exec"); err != nil {
			t.Fatalf("CancelExecution: %v", err)
		}
		if err := store.RenewLease(ctx, "exec", held.LeaseToken+1, testLeaseTTL); !errors.Is(err, storage.ErrStaleLease) {
			t.Fatalf("expected ErrStaleLease for another token, got %v", err)
		}
		if err := store.RenewLease(ctx, "exec", held.LeaseToken, testLeaseTTL); !errors.Is(err, storage.ErrExecutionCanceled) {
			t.Fatalf("expected ErrExecutionCanceled for the lease holder, got %v", err)
		}
		mustCommit(t, store, releaseRequest(held, "release"))
		if err := store.RenewLease(ctx, "exec", held.LeaseToken, testLeaseTTL); !errors.Is(err, storage.ErrStaleLease) {
			t.Fatalf("expected ErrStaleLease after the lease was released, got %v", err)
		}
	})

	t.Run("CancelRequestedAppliesWhenTheLeaseIsReleased", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		for _, tc := range []struct{ requested, want storage.ExecutionStatus }{
			{storage.StatusPending, storage.StatusCanceled},
			{storage.StatusWaiting, storage.StatusCanceled},
			{storage.StatusCompleted, storage.StatusCompleted},
			{storage.StatusFailed, storage.StatusFailed},
		} {
			id := string(tc.requested)
			createExecution(t, store, storage.Execution{ID: id})
			held := claimOne(t, store, "w1")
			if err := store.CancelExecution(ctx, id); err != nil {
				t.Fatalf("CancelExecution: %v", err)
			}
			held.Version = mustCommit(t, store, checkpointRequest(held, "checkpoint", stepCompleted(1))).NewVersion
			if got := getExecution(t, store, id); got.Status != storage.StatusRunning || !got.CancelRequested {
				t.Fatalf("expected a checkpoint to keep running with the cancellation requested, got %+v", got)
			}
			release := releaseRequest(held, "release")
			release.NewStatus = tc.requested
			if tc.requested == storage.StatusWaiting {
				release.WaitingSignal = "go"
			}
			mustCommit(t, store, release)
			if got := getExecution(t, store, id); got.Status != tc.want {
				t.Fatalf("release to %s: expected %s, got %s", tc.requested, tc.want, got.Status)
			}
		}
	})

	t.Run("ConcurrentCommitsApplyOnce", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")

		const callers = 8
		for _, tc := range []struct {
			name      string
			commitID  func(caller int) string
			successes int
		}{
			{"resent", func(int) string { return "same" }, callers},
			{"competing", func(caller int) string { return fmt.Sprintf("commit-%d", caller) }, 1},
		} {
			journalLength := int64(len(loadJournal(t, store, "exec")))
			errs := make([]error, callers)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range callers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_, errs[i] = store.CommitTurn(ctx, checkpointRequest(held, tc.commitID(i), stepCompleted(journalLength+1)))
				}()
			}
			close(start)
			wg.Wait()

			successes := 0
			for _, err := range errs {
				if err == nil {
					successes++
				} else if !errors.Is(err, storage.ErrStaleLease) {
					t.Fatalf("%s: expected ErrStaleLease, got %v", tc.name, err)
				}
			}
			got := getExecution(t, store, "exec")
			if successes != tc.successes || got.Version != held.Version+1 {
				t.Fatalf("%s: expected %d successes and version %d, got %d and %d", tc.name, tc.successes, held.Version+1, successes, got.Version)
			}
			if journal := loadJournal(t, store, "exec"); int64(len(journal)) != journalLength+1 {
				t.Fatalf("%s: expected 1 new journal event, got %d", tc.name, int64(len(journal))-journalLength)
			}
			held = got
		}
	})
}
