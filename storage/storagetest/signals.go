package storagetest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func deliverSignal(t *testing.T, store storage.Store, execID string, signalID string, name string) {
	t.Helper()
	if err := store.DeliverSignal(context.Background(), execID, storage.Signal{ID: signalID, Name: name}); err != nil {
		t.Fatalf("DeliverSignal(%s): %v", signalID, err)
	}
}

func expectUnconsumed(t *testing.T, store storage.Store, execID string, name string, want ...string) {
	t.Helper()
	signals, err := store.ListUnconsumedSignals(context.Background(), execID, name)
	if err != nil {
		t.Fatalf("ListUnconsumedSignals(%q): %v", name, err)
	}
	var got []string
	for _, sig := range signals {
		got = append(got, sig.ID)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("expected unconsumed signals %v for name %q, got %v", want, name, got)
	}
}

func waitRequest(held storage.Execution, commitID string, signalName string) storage.CommitTurnRequest {
	req := releaseRequest(held, commitID)
	req.NewStatus = storage.StatusWaiting
	req.WaitingSignal = signalName
	return req
}

func runSignalCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	t.Run("SignalsKeepDeliveryOrderAtTheSameInstant", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		createExecution(t, store, storage.Execution{ID: "other"})
		for _, sig := range [][2]string{{"z", "go"}, {"a", "stop"}, {"m", "go"}, {"b", "go"}} {
			deliverSignal(t, store, "exec", sig[0], sig[1])
			deliverSignal(t, store, "other", sig[0], "unrelated")
		}
		expectUnconsumed(t, store, "exec", "go", "z", "m", "b")
		expectUnconsumed(t, store, "exec", "stop", "a")
		expectUnconsumed(t, store, "exec", "", "z", "a", "m", "b")
		expectUnconsumed(t, store, "exec", "unknown")
	})

	t.Run("SignalWakesOnlyTheExecutionWaitingForIt", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec"})
		timeout := clock.Now().Add(time.Hour)
		wait := waitRequest(claimOne(t, store, "w1"), "wait", "go")
		wait.WakeupAt = &timeout
		parked := mustCommit(t, store, wait)

		deliverSignal(t, store, "exec", "s1", "unrelated")
		got := getExecution(t, store, "exec")
		if got.Status != storage.StatusWaiting || got.WaitingSignal != "go" || !sameInstant(got.WakeupAt, &timeout) || got.Version != parked.NewVersion {
			t.Fatalf("expected an unrelated signal to leave the execution waiting, got %+v", got)
		}
		expectNothingClaimable(t, store)

		deliverSignal(t, store, "exec", "s2", "go")
		got = getExecution(t, store, "exec")
		if got.Status != storage.StatusPending || got.WaitingSignal != "" || got.WakeupAt != nil || got.Version != parked.NewVersion+1 {
			t.Fatalf("expected the awaited signal to wake the execution, got %+v", got)
		}
		claimOne(t, store, "w1")
	})

	t.Run("ConsumedSignalNeitherWakesNorIsConsumedAgain", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		deliverSignal(t, store, "exec", "s1", "go")

		consume := checkpointRequest(held, "consume", stepCompleted(1))
		consume.ConsumeSignal = &storage.SignalConsumption{ID: "s1", Seq: 1}
		held.Version = mustCommit(t, store, consume).NewVersion
		expectUnconsumed(t, store, "exec", "go")

		again := checkpointRequest(held, "consume-again", stepCompleted(2))
		again.ConsumeSignal = &storage.SignalConsumption{ID: "s1", Seq: 2}
		expectCommitError(t, store, again, storage.ErrPermanent)
		if journal := loadJournal(t, store, "exec"); len(journal) != 1 {
			t.Fatalf("expected a rejected consumption to append nothing, got %d events", len(journal))
		}

		if parked := mustCommit(t, store, waitRequest(held, "wait", "go")); parked.WokenBySignal {
			t.Fatal("expected a consumed signal not to wake the execution")
		}
		deliverSignal(t, store, "exec", "s1", "go")
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusWaiting {
			t.Fatalf("expected a resent consumed signal to leave the execution waiting, got %s", got.Status)
		}
		expectNothingClaimable(t, store)
	})

	t.Run("ConcurrentSignalsAreListedInAcceptedOrder", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		const senders, perSender = 6, 10
		var wg sync.WaitGroup
		start := make(chan struct{})
		for sender := range senders {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := range perSender {
					sig := storage.Signal{ID: fmt.Sprintf("%d-%d", sender, perSender-i), Name: "go"}
					for range 2 {
						if err := store.DeliverSignal(ctx, "exec", sig); err != nil {
							t.Errorf("DeliverSignal(%s): %v", sig.ID, err)
						}
					}
				}
			}()
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		close(start)
		var seen []storage.Signal
		for finished := false; !finished; {
			select {
			case <-done:
				finished = true
			default:
			}
			listed, err := store.ListUnconsumedSignals(ctx, "exec", "go")
			if err != nil {
				t.Errorf("ListUnconsumedSignals: %v", err)
				break
			}
			for i, sig := range seen {
				if i >= len(listed) || listed[i].ID != sig.ID {
					t.Errorf("expected signals to be appended in the order they became visible, had %+v, got %+v", seen, listed)
					break
				}
			}
			seen = listed
		}
		<-done
		if len(seen) != senders*perSender {
			t.Fatalf("expected %d signals, got %d", senders*perSender, len(seen))
		}
	})
}
