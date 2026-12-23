package storagetest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func runLifecycleCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	for _, status := range []storage.ExecutionStatus{storage.StatusCompleted, storage.StatusFailed, storage.StatusCanceled} {
		t.Run("SignalToFinishedExecution/"+string(status), func(t *testing.T) {
			store := newStore(t, NewManualClock(baseTime))
			createExecution(t, store, storage.Execution{ID: "exec"})
			held := claimOne(t, store, "w1")
			accepted := storage.Signal{ID: "accepted", Name: "go", Payload: []byte(`1`)}
			if err := store.DeliverSignal(ctx, "exec", accepted); err != nil {
				t.Fatalf("DeliverSignal before finish: %v", err)
			}
			finish := releaseRequest(held, "finish")
			finish.NewStatus = status
			mustCommit(t, store, finish)

			if err := store.DeliverSignal(ctx, "exec", accepted); err != nil {
				t.Fatalf("expected resent signal to succeed, got %v", err)
			}
			late := storage.Signal{ID: "late", Name: "go", Payload: []byte(`2`)}
			if err := store.DeliverSignal(ctx, "exec", late); !errors.Is(err, storage.ErrExecutionFinished) {
				t.Fatalf("expected ErrExecutionFinished, got %v", err)
			}
			signals, err := store.ListUnconsumedSignals(ctx, "exec", "go")
			if err != nil || len(signals) != 1 || signals[0].ID != "accepted" {
				t.Fatalf("expected only the accepted signal, got %+v err=%v", signals, err)
			}
		})
	}

	t.Run("RetryAppendsMarker", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec"})

		for round := range int64(2) {
			held := claimOne(t, store, "w1")
			fail := releaseRequest(held, "fail-"+string(rune('a'+round)))
			fail.NewStatus = storage.StatusFailed
			fail.Error = "boom"
			fail.Events = []storage.JournalEvent{{Seq: 2*round + 1, Type: storage.EventStepFailed, StepKey: "charge", Error: "boom"}}
			mustCommit(t, store, fail)
			clock.Advance(time.Second)
			retry := storage.RetryRequest{ID: fmt.Sprint("retry-", round)}
			if err := store.RetryExecution(ctx, "exec", retry); err != nil {
				t.Fatalf("RetryExecution: %v", err)
			}
			mustCommit(t, store, fail)

			got := getExecution(t, store, "exec")
			if got.Status != storage.StatusPending || got.Error != "" || got.Attempt != 0 {
				t.Fatalf("expected clean pending execution, got status=%s error=%q attempt=%d", got.Status, got.Error, got.Attempt)
			}
			journal := loadJournal(t, store, "exec")
			if int64(len(journal)) != 2*round+2 {
				t.Fatalf("expected %d journal events, got %d", 2*round+2, len(journal))
			}
			marker := journal[len(journal)-1]
			if marker.Type != storage.EventRetryMarker || marker.Seq != 2*round+2 || marker.StepKey != retry.ID || marker.ExecutionID != "exec" || !marker.CreatedAt.Equal(clock.Now()) {
				t.Fatalf("unexpected retry marker: %+v", marker)
			}
		}

		if err := store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: "another"}); !errors.Is(err, storage.ErrInvalidTransition) {
			t.Fatalf("expected ErrInvalidTransition when retrying a pending execution, got %v", err)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 4 {
			t.Fatalf("expected a rejected retry to append nothing, got %d events", len(journal))
		}
	})
}
