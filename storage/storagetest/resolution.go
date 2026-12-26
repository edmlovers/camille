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

func resolution(id string, start, replaces int64, result string) storage.RetryRequest {
	return storage.RetryRequest{ID: id, Resolution: &storage.StepResolution{Start: start, Replaces: replaces, Result: []byte(result), Note: "ticket 7"}}
}

func expectResolutionRejected(t *testing.T, store storage.Store, request storage.RetryRequest, want storage.ResolutionRejectedError) {
	t.Helper()
	want.ExecutionID, want.StepKey = "exec", "charge"
	var got *storage.ResolutionRejectedError
	if err := expectRetryRejected(t, store, request); !errors.As(err, &got) || *got != want {
		t.Fatalf("resolving with %+v: expected %+v, got %v", *request.Resolution, want, err)
	}
}

func runResolutionCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	const (
		started   = storage.EventStepStarted
		unknown   = storage.EventStepOutcomeUnknown
		failed    = storage.EventStepFailed
		lost      = storage.EventStepResultLost
		scheduled = storage.EventStepRetryScheduled
		resolved  = storage.EventStepResolved
	)
	open := func(t *testing.T) storage.Store {
		t.Helper()
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		return store
	}

	for name, tc := range map[string]struct {
		journal []storage.JournalEvent
		start   int64
		attempt int
	}{
		"StartWithoutOutcome": {[]storage.JournalEvent{recorded(started, 1)}, 1, 1},
		"OutcomeUnknown":      {[]storage.JournalEvent{recorded(started, 1), recorded(unknown, 1)}, 1, 1},
		"LaterAttempt":        {[]storage.JournalEvent{recorded(started, 1), recorded(scheduled, 1), recorded(started, 2), recorded(unknown, 2)}, 3, 2},
		"ResultLost":          {[]storage.JournalEvent{recorded(started, 1), recorded(lost, 1)}, 1, 1},
	} {
		for _, status := range []storage.ExecutionStatus{storage.StatusFailed, storage.StatusCanceled} {
			t.Run(fmt.Sprintf("ResolutionRecordsTheResult/%s/%s", name, status), func(t *testing.T) {
				store := open(t)
				finishWith(t, store, status, "finish", append([]storage.JournalEvent(nil), tc.journal...)...)
				before := loadJournal(t, store, "exec")
				wrongStart := storage.ResolutionRejectedError{Attempt: tc.attempt, StartSeq: tc.start}
				expectResolutionRejected(t, store, resolution("r", tc.start+1, 0, `"paid"`), wrongStart)
				expectResolutionRejected(t, store, resolution("r", tc.start, 1, `"paid"`), wrongStart)

				mustRetry(t, store, resolution("r", tc.start, 0, `"paid"`))
				pending := getExecution(t, store, "exec")
				if pending.Status != storage.StatusPending || pending.Error != "" || pending.Attempt != 0 || pending.CancelRequested {
					t.Fatalf("expected the execution to be ready, got %+v", pending)
				}
				journal := loadJournal(t, store, "exec")
				if len(journal) != len(before)+2 || !reflect.DeepEqual(journal[:len(before)], before) {
					t.Fatalf("expected two more events after %+v, got %+v", before, journal)
				}
				marker, result := journal[len(before)], journal[len(before)+1]
				if marker.Type != storage.EventRetryMarker || marker.StepKey != "r" || marker.ResolvedStart() != tc.start || marker.ConfirmedStart() != 0 || marker.ResolutionNote() != "ticket 7" {
					t.Fatalf("expected a marker of the operator's decision, got %+v", marker)
				}
				want := storage.JournalEvent{ExecutionID: "exec", Seq: marker.Seq + 1, Type: resolved, StepKey: "charge", Attempt: tc.attempt, Payload: []byte(`"paid"`), CreatedAt: marker.CreatedAt}
				if !reflect.DeepEqual(result, want) {
					t.Fatalf("expected %+v, got %+v", want, result)
				}
			})
		}
	}

	t.Run("ResentResolutionIsAppliedOnce", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1), recorded(unknown, 1))
		request := resolution("r", 1, 0, `{"id":"a","total":5}`)
		mustRetry(t, store, request)
		resend := func(state string) {
			t.Helper()
			exec, journal := getExecution(t, store, "exec"), loadJournal(t, store, "exec")
			mustRetry(t, store, request)
			mustRetry(t, store, resolution("r", 1, 0, `{ "total": 5, "id": "a" }`))
			if !reflect.DeepEqual(getExecution(t, store, "exec"), exec) || !reflect.DeepEqual(loadJournal(t, store, "exec"), journal) {
				t.Fatalf("resending the resolution of a %s execution changed it", state)
			}
			otherNote := resolution("r", 1, 0, `{"id":"a","total":5}`)
			otherNote.Resolution.Note = "ticket 8"
			for _, reused := range []storage.RetryRequest{
				{ID: "r"}, {ID: "r", ConfirmedStart: 1}, otherNote,
				resolution("r", 1, 0, `{"id":"a","total":6}`), resolution("r", 2, 0, `{"id":"a","total":5}`), resolution("r", 1, 4, `{"id":"a","total":5}`),
			} {
				expectRetryRejected(t, store, reused)
			}
		}
		resend("pending")
		held := claimOne(t, store, "w1")
		resend("running")
		mustCommit(t, store, releaseRequest(held, "release"))
		finishWith(t, store, storage.StatusFailed, "fail-2", recorded(failed, 1))
		resend("failed")
		mustRetry(t, store, storage.RetryRequest{ID: "plain"})
		finishWith(t, store, storage.StatusCompleted, "complete")
		resend("completed")
	})

	t.Run("RetryIDCannotBeReusedToResolve", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1), recorded(unknown, 1))
		mustRetry(t, store, storage.RetryRequest{ID: "r", ConfirmedStart: 1})
		if err := store.CancelExecution(context.Background(), "exec"); err != nil {
			t.Fatal(err)
		}
		expectRetryRejected(t, store, resolution("r", 1, 0, `"paid"`))
	})

	t.Run("ResolutionAfterConfirmedRepeats", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1), recorded(unknown, 1))
		mustRetry(t, store, storage.RetryRequest{ID: "a", ConfirmedStart: 1})
		finishWith(t, store, storage.StatusFailed, "fail-2", recorded(started, 1), recorded(unknown, 1))
		expectResolutionRejected(t, store, resolution("b", 1, 0, `"paid"`), storage.ResolutionRejectedError{Attempt: 1, StartSeq: 4})
		mustRetry(t, store, storage.RetryRequest{ID: "c", ConfirmedStart: 4})
		for _, id := range []string{"d", "e"} {
			if err := store.CancelExecution(context.Background(), "exec"); err != nil {
				t.Fatal(err)
			}
			mustRetry(t, store, storage.RetryRequest{ID: id})
		}
		if err := store.CancelExecution(context.Background(), "exec"); err != nil {
			t.Fatal(err)
		}
		mustRetry(t, store, resolution("f", 4, 0, `"paid"`))
		journal := loadJournal(t, store, "exec")
		if last := journal[len(journal)-1]; last.Type != resolved || last.Seq != 10 {
			t.Fatalf("expected the repeat that never ran to be resolved, got %+v", journal)
		}
	})

	t.Run("ResolvedResultIsReplacedOnlyByName", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1), recorded(unknown, 1))
		mustRetry(t, store, resolution("a", 1, 0, `"wrong"`))
		finishWith(t, store, storage.StatusFailed, "fail-2")
		already := storage.ResolutionRejectedError{Attempt: 1, StartSeq: 1, ResolvedSeq: 4}
		expectResolutionRejected(t, store, resolution("b", 1, 0, `"right"`), already)
		expectResolutionRejected(t, store, resolution("b", 1, 2, `"right"`), already)
		expectRetryRejected(t, store, storage.RetryRequest{ID: "b", ConfirmedStart: 1})
		mustRetry(t, store, storage.RetryRequest{ID: "plain"})
		finishWith(t, store, storage.StatusFailed, "fail-3")
		mustRetry(t, store, resolution("b", 1, 4, `"right"`))
		mustRetry(t, store, resolution("a", 1, 0, `"wrong"`))
		finishWith(t, store, storage.StatusFailed, "fail-4")
		expectResolutionRejected(t, store, resolution("c", 1, 4, `"late"`), storage.ResolutionRejectedError{Attempt: 1, StartSeq: 1, ResolvedSeq: 7})
		mustRetry(t, store, storage.RetryRequest{ID: "again"})
	})

	for name, journal := range map[string][]storage.JournalEvent{
		"NothingRecorded":         nil,
		"Completed":               {recorded(started, 1), recorded(storage.EventStepCompleted, 1)},
		"KnownFailure":            {recorded(started, 1), recorded(failed, 1)},
		"StartThatNeverRan":       {recorded(started, 1), recorded(scheduled, 0)},
		"OrdinaryResultLost":      {recorded(lost, 1)},
		"HandledUnknownOutcome":   {recorded(started, 1), recorded(unknown, 1), recorded(storage.EventSleepScheduled, 0)},
		"MovedPastUnknownOutcome": {recorded(started, 1), recorded(unknown, 1), recorded(storage.EventFailureHandled, 1)},
	} {
		t.Run("ResolutionNeedsAnOpenStart/"+name, func(t *testing.T) {
			store := open(t)
			finishWith(t, store, storage.StatusFailed, "fail", journal...)
			expectRetryRejected(t, store, resolution("r", 1, 0, `"paid"`))
		})
	}

	t.Run("ResultThatTheWorkflowUsedCannotBeReplaced", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail-1", recorded(started, 1))
		mustRetry(t, store, resolution("a", 1, 0, `"paid"`))
		finishWith(t, store, storage.StatusFailed, "fail-2", recorded(storage.EventSleepScheduled, 0))
		expectRetryRejected(t, store, resolution("b", 1, 3, `"other"`))
	})

	t.Run("OnlyStoppedExecutionsAreResolved", func(t *testing.T) {
		store := open(t)
		request := resolution("r", 1, 0, `"paid"`)
		expectRetryRejected(t, store, request)
		held := claimOne(t, store, "w1")
		mustCommit(t, store, checkpointRequest(held, "start", func() storage.JournalEvent { ev := recorded(started, 1); ev.Seq = 1; return ev }()))
		expectRetryRejected(t, store, request)
		if err := store.RetryExecution(context.Background(), "missing", request); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("InvalidResolutionsAreRejected", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail", recorded(started, 1))
		both := resolution("r", 1, 0, `"paid"`)
		both.ConfirmedStart = 1
		for _, invalid := range []storage.RetryRequest{both, resolution("", 1, 0, ""), resolution("r", 0, 0, ""), resolution("r", -1, 0, ""), resolution("r", 1, -1, "")} {
			expectRetryRejected(t, store, invalid)
		}
	})

	t.Run("StalledWorkerCannotCommitAfterAResolution", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 1})
		stalled := claimOne(t, store, "w1")
		start := recorded(started, 1)
		start.Seq = 1
		stalled.Version = mustCommit(t, store, checkpointRequest(stalled, "start", start)).NewVersion
		clock.Advance(testLeaseTTL)
		recoverExpired(t, store, 1)
		mustRetry(t, store, resolution("r", 1, 0, `"paid"`))
		late := recorded(storage.EventStepCompleted, 1)
		for _, held := range []bool{false, true} {
			if held {
				claimOne(t, store, "w2")
			}
			for seq := range int64(4) {
				late.Seq = seq + 1
				if _, err := store.CommitTurn(context.Background(), checkpointRequest(stalled, "late", late)); !errors.Is(err, storage.ErrStaleLease) {
					t.Fatalf("expected ErrStaleLease, got %v", err)
				}
			}
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 3 || string(journal[2].Payload) != `"paid"` {
			t.Fatalf("expected only the operator's result, got %+v", journal)
		}
	})

	t.Run("ConcurrentDecisionsApplyOnlyOne", func(t *testing.T) {
		store := open(t)
		finishWith(t, store, storage.StatusFailed, "fail", recorded(started, 1), recorded(unknown, 1))
		errs := make([]error, 8)
		begin := make(chan struct{})
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() {
				request := resolution(fmt.Sprint("r", i), 1, 0, fmt.Sprint(i))
				if i%2 == 0 {
					request = storage.RetryRequest{ID: fmt.Sprint("r", i), ConfirmedStart: 1}
				}
				<-begin
				errs[i] = store.RetryExecution(context.Background(), "exec", request)
			})
		}
		close(begin)
		wg.Wait()
		winners := []int{}
		for i, err := range errs {
			if err == nil {
				winners = append(winners, i)
			} else if !errors.Is(err, storage.ErrInvalidTransition) {
				t.Fatal(err)
			}
		}
		if len(winners) != 1 {
			t.Fatalf("expected one decision to win, got %v", winners)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 3+winners[0]%2 || journal[2].StepKey != fmt.Sprint("r", winners[0]) {
			t.Fatalf("expected only the decision of %v, got %+v", winners, journal)
		}
	})
}
