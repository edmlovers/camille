package storagetest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func recorded(kind storage.EventType, attempt int) storage.JournalEvent {
	return storage.JournalEvent{Type: kind, StepKey: "charge", Attempt: attempt}
}

func finishWith(t *testing.T, store storage.Store, status storage.ExecutionStatus, commitID string, events ...storage.JournalEvent) {
	t.Helper()
	held := claimOne(t, store, "w1")
	next := int64(len(loadJournal(t, store, held.ID))) + 1
	for i := range events {
		events[i].Seq = next + int64(i)
	}
	finish := releaseRequest(held, commitID)
	finish.NewStatus = status
	finish.Events = events
	mustCommit(t, store, finish)
}

func mustRetry(t *testing.T, store storage.Store, retry storage.RetryRequest) {
	t.Helper()
	if err := store.RetryExecution(context.Background(), "exec", retry); err != nil {
		t.Fatalf("RetryExecution(%+v): %v", retry, err)
	}
}

func expectRetryRejected(t *testing.T, store storage.Store, retry storage.RetryRequest) error {
	t.Helper()
	exec, journal := getExecution(t, store, "exec"), loadJournal(t, store, "exec")
	err := store.RetryExecution(context.Background(), "exec", retry)
	if !errors.Is(err, storage.ErrInvalidTransition) || storage.IsTransient(err) {
		t.Fatalf("RetryExecution(%+v): expected ErrInvalidTransition, got %v", retry, err)
	}
	if !reflect.DeepEqual(getExecution(t, store, "exec"), exec) || !reflect.DeepEqual(loadJournal(t, store, "exec"), journal) {
		t.Fatalf("the rejected retry %+v changed the execution", retry)
	}
	return err
}

func expectNeedsConfirmation(t *testing.T, store storage.Store, retry storage.RetryRequest, want storage.RepeatNotConfirmedError) {
	t.Helper()
	want.ExecutionID, want.StepKey = "exec", "charge"
	var got *storage.RepeatNotConfirmedError
	if err := expectRetryRejected(t, store, retry); !errors.As(err, &got) || *got != want {
		t.Fatalf("RetryExecution(%+v): expected %+v, got %+v", retry, want, err)
	}
}

func expectConfirmedStarts(t *testing.T, store storage.Store, want ...int64) {
	t.Helper()
	var got []int64
	for _, ev := range loadJournal(t, store, "exec") {
		if ev.Type == storage.EventRetryMarker {
			got = append(got, ev.ConfirmedStart())
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected markers confirming %v, got %v", want, got)
	}
}

func runRetryCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()
	const (
		started   = storage.EventStepStarted
		unknown   = storage.EventStepOutcomeUnknown
		failed    = storage.EventStepFailed
		lost      = storage.EventStepResultLost
		scheduled = storage.EventStepRetryScheduled
	)
	open := func(t *testing.T) storage.Store {
		t.Helper()
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		return store
	}

	t.Run("RetryNeedsID", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail", recorded(failed, 1))
		expectRetryRejected(t, store, storage.RetryRequest{})
		expectRetryRejected(t, store, storage.RetryRequest{ID: "r", ConfirmedStart: -1})
	})

	t.Run("ResentRetryIsAppliedOnce", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(failed, 1))
		first := storage.RetryRequest{ID: "first"}
		mustRetry(t, store, first)
		resend := func(state string) {
			t.Helper()
			before := getExecution(t, store, "exec")
			mustRetry(t, store, first)
			if after := getExecution(t, store, "exec"); !reflect.DeepEqual(after, before) {
				t.Fatalf("resending the retry of a %s execution changed it from %+v to %+v", state, before, after)
			}
			markers := 0
			for _, ev := range loadJournal(t, store, "exec") {
				if ev.Type == storage.EventRetryMarker && ev.StepKey == first.ID {
					markers++
				}
			}
			if markers != 1 {
				t.Fatalf("expected 1 marker of the retry, got %d", markers)
			}
		}
		resend("pending")
		held := claimOne(t, store, "w1")
		resend("running")
		fail := releaseRequest(held, "fail-2")
		fail.NewStatus = storage.StatusFailed
		failure := recorded(failed, 1)
		failure.Seq = 3
		fail.Events = []storage.JournalEvent{failure}
		mustCommit(t, store, fail)
		resend("failed")
		mustRetry(t, store, storage.RetryRequest{ID: "second"})
		resend("retried")
		finishWith(t, store, storage.StatusCompleted, "complete")
		resend("completed")
		expectRetryRejected(t, store, storage.RetryRequest{ID: "third"})
	})

	t.Run("RetryIDIsScopedToItsExecution", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(failed, 1))
		mustRetry(t, store, storage.RetryRequest{ID: "r"})
		finishWith(t, store, storage.StatusCompleted, "complete")
		createExecution(t, store, storage.Execution{ID: "other"})
		finishWith(t, store, storage.StatusFailed, "fail-2")
		if err := store.RetryExecution(ctx, "other", storage.RetryRequest{ID: "r"}); err != nil {
			t.Fatal(err)
		}
		if got := getExecution(t, store, "other"); got.Status != storage.StatusPending {
			t.Fatalf("expected the other execution to be retried, got %s", got.Status)
		}
	})

	t.Run("StepKeyIsNotMistakenForRetryID", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail", recorded(failed, 1))
		mustRetry(t, store, storage.RetryRequest{ID: "charge"})
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusPending {
			t.Fatalf("expected a retry, got %s", got.Status)
		}
	})

	for name, tc := range map[string]struct {
		journal []storage.JournalEvent
		want    storage.RepeatNotConfirmedError
	}{
		"StartWithoutOutcome": {[]storage.JournalEvent{recorded(started, 1)}, storage.RepeatNotConfirmedError{Attempt: 1, StartSeq: 1}},
		"OutcomeUnknown":      {[]storage.JournalEvent{recorded(started, 1), recorded(unknown, 1)}, storage.RepeatNotConfirmedError{Attempt: 1, StartSeq: 1}},
		"LaterAttempt": {[]storage.JournalEvent{recorded(started, 1), recorded(scheduled, 1), recorded(started, 2), recorded(unknown, 2)},
			storage.RepeatNotConfirmedError{Attempt: 2, StartSeq: 3}},
		"ResultLost": {[]storage.JournalEvent{recorded(started, 1), recorded(lost, 1)}, storage.RepeatNotConfirmedError{Attempt: 1, StartSeq: 1, ResultLost: true}},
	} {
		for _, status := range []storage.ExecutionStatus{storage.StatusFailed, storage.StatusCanceled} {
			t.Run(fmt.Sprintf("RepeatNeedsConfirmation/%s/%s", name, status), func(t *testing.T) {
				store := open(t)
				finishWith(t, store, status, "finish", append([]storage.JournalEvent(nil), tc.journal...)...)
				expectNeedsConfirmation(t, store, storage.RetryRequest{ID: "r"}, tc.want)
				expectNeedsConfirmation(t, store, storage.RetryRequest{ID: "r", ConfirmedStart: tc.want.StartSeq + 1}, tc.want)
				confirmed := storage.RetryRequest{ID: "r", ConfirmedStart: tc.want.StartSeq}
				mustRetry(t, store, confirmed)
				mustRetry(t, store, confirmed)
				expectConfirmedStarts(t, store, tc.want.StartSeq)
				expectRetryRejected(t, store, storage.RetryRequest{ID: "r"})
			})
		}
	}

	t.Run("ConfirmationCoversOnlyItsOwnStart", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1), recorded(unknown, 1))
		mustRetry(t, store, storage.RetryRequest{ID: "a", ConfirmedStart: 1})
		if err := store.CancelExecution(ctx, "exec"); err != nil {
			t.Fatal(err)
		}
		mustRetry(t, store, storage.RetryRequest{ID: "b"})
		finishWith(t, store, storage.StatusFailed, "fail-2", recorded(started, 1), recorded(unknown, 1))
		later := storage.RepeatNotConfirmedError{Attempt: 1, StartSeq: 5}
		expectNeedsConfirmation(t, store, storage.RetryRequest{ID: "c"}, later)
		expectNeedsConfirmation(t, store, storage.RetryRequest{ID: "c", ConfirmedStart: 1}, later)
		mustRetry(t, store, storage.RetryRequest{ID: "c", ConfirmedStart: 5})
		expectConfirmedStarts(t, store, 1, 0, 5)
	})

	for name, journal := range map[string][]storage.JournalEvent{
		"NothingRecorded":         nil,
		"KnownFailure":            {recorded(started, 1), recorded(failed, 1)},
		"RetryScheduled":          {recorded(started, 1), recorded(scheduled, 1)},
		"OrdinaryResultLost":      {recorded(lost, 1)},
		"HandledUnknownOutcome":   {recorded(started, 1), recorded(unknown, 1), recorded(storage.EventSleepScheduled, 0)},
		"MovedPastUnknownOutcome": {recorded(started, 1), recorded(unknown, 1), recorded(storage.EventFailureHandled, 1)},
		"MovedPastFailure":        {recorded(failed, 1), recorded(storage.EventFailureHandled, 1)},
		"Misused":                 {recorded(storage.EventStepMisused, 1)},
	} {
		t.Run("RetryNeedsNoConfirmation/"+name, func(t *testing.T) {
			store := open(t)
			finishWith(t, store, storage.StatusFailed, "fail", journal...)
			expectRetryRejected(t, store, storage.RetryRequest{ID: "r", ConfirmedStart: 1})
			mustRetry(t, store, storage.RetryRequest{ID: "r"})
			expectConfirmedStarts(t, store, 0)
		})
	}

	t.Run("ConcurrentRetriesAppendOneMarker", func(t *testing.T) {
		for name, id := range map[string]func(int) string{
			"Resent":   func(int) string { return "same" },
			"Distinct": func(i int) string { return fmt.Sprint("retry-", i) },
		} {
			t.Run(name, func(t *testing.T) {
				store := open(t)
				finishWith(t, store, storage.StatusFailed, "fail", recorded(started, 1), recorded(unknown, 1))
				const callers = 8
				errs := make([]error, callers)
				start := make(chan struct{})
				var wg sync.WaitGroup
				for i := range callers {
					wg.Go(func() {
						<-start
						errs[i] = store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: id(i), ConfirmedStart: 1})
					})
				}
				close(start)
				wg.Wait()
				succeeded := 0
				for _, err := range errs {
					if err == nil {
						succeeded++
					} else if !errors.Is(err, storage.ErrInvalidTransition) {
						t.Fatalf("RetryExecution: %v", err)
					}
				}
				want := map[string]int{"Resent": callers, "Distinct": 1}[name]
				if succeeded != want {
					t.Fatalf("expected %d callers to succeed, got %d", want, succeeded)
				}
				expectConfirmedStarts(t, store, 1)
			})
		}
	})
}
