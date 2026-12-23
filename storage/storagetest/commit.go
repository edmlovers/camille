package storagetest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func runCommitCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	t.Run("ResendCommitThatKeptLease", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		req := checkpointRequest(held, "commit-1", stepCompleted(1))
		first := mustCommit(t, store, req)
		if got := getExecution(t, store, "exec"); got.LastCommitID != "commit-1" {
			t.Fatalf("expected LastCommitID=commit-1, got %q", got.LastCommitID)
		}

		resent := mustCommit(t, store, req)
		if !sameCommitResult(first, resent) {
			t.Fatalf("expected resend result %+v, got %+v", first, resent)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 1 {
			t.Fatalf("expected resend to append nothing, got %d events", len(journal))
		}

		held.Version = resent.NewVersion
		next := checkpointRequest(held, "commit-2", stepCompleted(2))
		mustCommit(t, store, next)
		expectCommitError(t, store, req, storage.ErrStaleLease)
	})

	t.Run("ResendKeptLeaseCommitAfterLeaseLost", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec"})
		req := checkpointRequest(claimOne(t, store, "w1"), "commit-1", stepCompleted(1))
		mustCommit(t, store, req)

		clock.Advance(testLeaseTTL)
		mustCommit(t, store, req)
		recoverExpired(t, store, 1)
		expectCommitError(t, store, req, storage.ErrStaleLease)
		claimOne(t, store, "w2")
		expectCommitError(t, store, req, storage.ErrStaleLease)
		if journal := loadJournal(t, store, "exec"); len(journal) != 1 {
			t.Fatalf("expected 1 journal event, got %d", len(journal))
		}
	})

	t.Run("ResendCommitThatReleasedLease", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		req := releaseRequest(claimOne(t, store, "w1"), "commit-1")
		req.Events = []storage.JournalEvent{stepCompleted(1)}
		first := mustCommit(t, store, req)

		if resent := mustCommit(t, store, req); !sameCommitResult(first, resent) {
			t.Fatalf("expected resend result %+v, got %+v", first, resent)
		}
		claimed := claimOne(t, store, "w2")
		if resent := mustCommit(t, store, req); !sameCommitResult(first, resent) {
			t.Fatalf("expected resend result %+v after another claim, got %+v", first, resent)
		}
		if got := getExecution(t, store, "exec"); !sameLease(got, claimed) {
			t.Fatalf("expected resend to leave the new lease untouched: want %+v, got %+v", claimed, got)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 1 {
			t.Fatalf("expected 1 journal event, got %d", len(journal))
		}
	})

	t.Run("ResendTerminalAndSignalWokenCommits", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		wait := releaseRequest(claimOne(t, store, "w1"), "commit-wait")
		wait.NewStatus = storage.StatusWaiting
		wait.WaitingSignal = "go"
		if err := store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go"}); err != nil {
			t.Fatalf("DeliverSignal: %v", err)
		}
		first := mustCommit(t, store, wait)
		if resent := mustCommit(t, store, wait); !resent.WokenBySignal || !sameCommitResult(first, resent) {
			t.Fatalf("expected woken resend result %+v, got %+v", first, resent)
		}

		done := releaseRequest(claimOne(t, store, "w1"), "commit-done")
		done.NewStatus = storage.StatusCompleted
		done.Output = []byte(`"ok"`)
		mustCommit(t, store, done)
		mustCommit(t, store, done)
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusCompleted || string(got.Output) != `"ok"` {
			t.Fatalf("expected completed with output, got status=%s output=%s", got.Status, got.Output)
		}
	})

	t.Run("PermanentCommitErrors", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")

		runningWithoutLease := checkpointRequest(held, "running-without-lease")
		runningWithoutLease.KeepLease = false
		parkedWithLease := releaseRequest(held, "parked-with-lease")
		parkedWithLease.KeepLease = true
		countedCheckpoint := checkpointRequest(held, "counted-checkpoint")
		countedCheckpoint.CountAttempt = true
		countedProgress := releaseRequest(held, "counted-progress")
		countedProgress.CountAttempt = true
		countedProgress.Events = []storage.JournalEvent{stepCompleted(1)}
		unknownSignal := checkpointRequest(held, "unknown-signal", stepCompleted(1))
		unknownSignal.ConsumeSignal = &storage.SignalConsumption{ID: "missing", Seq: 1}
		unknownStatus := releaseRequest(held, "unknown-status")
		unknownStatus.NewStatus = "paused"
		waitingForNothing := releaseRequest(held, "waiting-for-nothing")
		waitingForNothing.NewStatus = storage.StatusWaiting
		signalWithoutWaiting := releaseRequest(held, "signal-without-waiting")
		signalWithoutWaiting.WaitingSignal = "go"
		consumedWithoutSeq := checkpointRequest(held, "consumed-without-seq", stepCompleted(1))
		consumedWithoutSeq.ConsumeSignal = &storage.SignalConsumption{ID: "buffered"}
		if err := store.DeliverSignal(ctx, "exec", storage.Signal{ID: "buffered", Name: "go"}); err != nil {
			t.Fatalf("DeliverSignal: %v", err)
		}

		for _, req := range []storage.CommitTurnRequest{
			checkpointRequest(held, "", stepCompleted(1)),
			checkpointRequest(held, "journal-gap", stepCompleted(2)),
			runningWithoutLease,
			parkedWithLease,
			countedCheckpoint,
			countedProgress,
			unknownSignal,
			unknownStatus,
			waitingForNothing,
			signalWithoutWaiting,
			consumedWithoutSeq,
		} {
			expectCommitError(t, store, req, storage.ErrPermanent)
		}
		if got := getExecution(t, store, "exec"); !sameLease(got, held) {
			t.Fatalf("expected rejected commits to change nothing: want %+v, got %+v", held, got)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 0 {
			t.Fatalf("expected empty journal, got %d events", len(journal))
		}
		for _, passing := range []error{storage.ErrStaleLease, storage.ErrNotFound, storage.ErrExecutionCanceled} {
			if errors.Is(passing, storage.ErrPermanent) {
				t.Fatalf("expected %v not to be a permanent write error", passing)
			}
		}
	})

	t.Run("RenewalKeepsVersionAndOutlivesExpiry", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")

		clock.Advance(testLeaseTTL + time.Second)
		if err := store.RenewLease(ctx, "exec", held.LeaseToken, testLeaseTTL); err != nil {
			t.Fatalf("expected an unrecovered lease to be renewable, got %v", err)
		}
		got := getExecution(t, store, "exec")
		if got.Version != held.Version || got.LeaseExpiresAt == nil || !got.LeaseExpiresAt.Equal(clock.Now().Add(testLeaseTTL)) {
			t.Fatalf("expected version %d and extended lease, got version=%d expires=%v", held.Version, got.Version, got.LeaseExpiresAt)
		}
		recoverExpired(t, store, 0)
	})

	t.Run("RenewalRacingCommit", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")

		for i := range int64(50) {
			start := make(chan struct{})
			var wg sync.WaitGroup
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					if err := store.RenewLease(ctx, "exec", held.LeaseToken, testLeaseTTL); err != nil {
						t.Errorf("RenewLease during commit %d: %v", i, err)
					}
				}()
			}
			var res storage.CommitTurnResult
			var commitErr error
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				res, commitErr = store.CommitTurn(ctx, checkpointRequest(held, fmt.Sprintf("commit-%d", i), stepCompleted(i+1)))
			}()
			close(start)
			wg.Wait()
			if commitErr != nil {
				t.Fatalf("CommitTurn %d during renewal: %v", i, commitErr)
			}
			held.Version = res.NewVersion
		}
		if got := getExecution(t, store, "exec"); got.Version != held.Version {
			t.Fatalf("expected version %d, got %d", held.Version, got.Version)
		}
	})

	t.Run("ProgressPreventsPoisonPill", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 2})

		for i := range int64(6) {
			held := claimOne(t, store, "w1")
			mustCommit(t, store, checkpointRequest(held, fmt.Sprintf("commit-%d", i), stepCompleted(i+1)))
			if got := getExecution(t, store, "exec"); got.Attempt != 0 {
				t.Fatalf("expected progress to reset attempt, got %d", got.Attempt)
			}
			clock.Advance(testLeaseTTL)
			recoverExpired(t, store, 1)
			if got := getExecution(t, store, "exec"); got.Status != storage.StatusPending || got.Attempt != 1 {
				t.Fatalf("expected pending with attempt=1, got status=%s attempt=%d", got.Status, got.Attempt)
			}
		}

		held := claimOne(t, store, "w1")
		mustCommit(t, store, checkpointRequest(held, "no-progress"))
		clock.Advance(testLeaseTTL)
		recoverExpired(t, store, 1)
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusFailed || got.Error == "" {
			t.Fatalf("expected poison pill after 2 expiries without progress, got status=%s error=%q", got.Status, got.Error)
		}
	})

	t.Run("PlainReleaseKeepsAttempt", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 2})
		claimOne(t, store, "w1")
		clock.Advance(testLeaseTTL)
		recoverExpired(t, store, 1)

		for i := range 3 {
			mustCommit(t, store, releaseRequest(claimOne(t, store, "w1"), fmt.Sprintf("release-%d", i)))
			if got := getExecution(t, store, "exec"); got.Status != storage.StatusPending || got.Attempt != 1 || got.LeaseOwner != "" || got.LeaseExpiresAt != nil {
				t.Fatalf("expected released pending execution with attempt=1, got %+v", got)
			}
		}
	})

	t.Run("CountedReleaseFailsAtMaxAttempts", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 2})

		wakeup := clock.Now().Add(time.Minute)
		release := releaseRequest(claimOne(t, store, "w1"), "release-1")
		release.CountAttempt = true
		release.WakeupAt = &wakeup
		release.Error = "journal mismatch"
		mustCommit(t, store, release)
		mustCommit(t, store, release)
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusPending || got.Attempt != 1 || got.Error != "" {
			t.Fatalf("expected pending with attempt=1 and no error, got status=%s attempt=%d error=%q", got.Status, got.Attempt, got.Error)
		}
		expectNothingClaimable(t, store)

		clock.Advance(time.Minute)
		last := releaseRequest(claimOne(t, store, "w2"), "release-2")
		last.CountAttempt = true
		last.WakeupAt = &wakeup
		last.Error = "journal mismatch"
		mustCommit(t, store, last)
		got := getExecution(t, store, "exec")
		if got.Status != storage.StatusFailed || got.Attempt != 2 || got.WakeupAt != nil || !strings.Contains(got.Error, "journal mismatch") {
			t.Fatalf("expected failed after 2 attempts with the release error, got %+v", got)
		}
	})

	t.Run("CancelRequestedWinsOverCountedRelease", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 1})
		release := releaseRequest(claimOne(t, store, "w1"), "release")
		release.CountAttempt = true
		if err := store.CancelExecution(ctx, "exec"); err != nil {
			t.Fatalf("CancelExecution: %v", err)
		}
		mustCommit(t, store, release)
		if got := getExecution(t, store, "exec"); got.Status != storage.StatusCanceled {
			t.Fatalf("expected canceled, got %s", got.Status)
		}
	})

	for name, tc := range map[string]struct {
		requested   storage.ExecutionStatus
		count       bool
		maxAttempts int
		before      func(t *testing.T, store storage.Store)
		want        storage.ExecutionStatus
	}{
		"Checkpoint":                {requested: storage.StatusRunning, want: storage.StatusRunning},
		"CheckpointWhileCanceling":  {requested: storage.StatusRunning, before: cancelExec, want: storage.StatusRunning},
		"Parked":                    {requested: storage.StatusWaiting, want: storage.StatusWaiting},
		"WokenByBufferedSignal":     {requested: storage.StatusWaiting, before: signalExec, want: storage.StatusPending},
		"CanceledWhileParking":      {requested: storage.StatusWaiting, before: cancelExec, want: storage.StatusCanceled},
		"SignaledAndCanceled":       {requested: storage.StatusWaiting, before: signalAndCancelExec, want: storage.StatusCanceled},
		"Released":                  {requested: storage.StatusPending, want: storage.StatusPending},
		"CountedRelease":            {requested: storage.StatusPending, count: true, maxAttempts: 2, want: storage.StatusPending},
		"LastCountedRelease":        {requested: storage.StatusPending, count: true, maxAttempts: 1, want: storage.StatusFailed},
		"CanceledLastRelease":       {requested: storage.StatusPending, count: true, maxAttempts: 1, before: cancelExec, want: storage.StatusCanceled},
		"Completed":                 {requested: storage.StatusCompleted, want: storage.StatusCompleted},
		"CompletedDespiteCanceling": {requested: storage.StatusCompleted, before: cancelExec, want: storage.StatusCompleted},
		"Failed":                    {requested: storage.StatusFailed, want: storage.StatusFailed},
	} {
		t.Run("CommitReportsWrittenStatus/"+name, func(t *testing.T) {
			store := newStore(t, NewManualClock(baseTime))
			createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: tc.maxAttempts})
			req := releaseRequest(claimOne(t, store, "w1"), "commit")
			req.NewStatus = tc.requested
			req.CountAttempt = tc.count
			if tc.requested == storage.StatusRunning {
				req.KeepLease, req.LeaseTTL = true, testLeaseTTL
			}
			if tc.requested == storage.StatusWaiting {
				req.WaitingSignal = "go"
			}
			if tc.before != nil {
				tc.before(t, store)
			}
			first := mustCommit(t, store, req)
			if got := getExecution(t, store, "exec"); first.Status != tc.want || got.Status != tc.want || got.LastCommitStatus != tc.want {
				t.Fatalf("expected %s, got %+v and stored status %s", tc.want, first, got.Status)
			}
			if resent := mustCommit(t, store, req); !sameCommitResult(first, resent) {
				t.Fatalf("expected resend result %+v, got %+v", first, resent)
			}
		})
	}

	t.Run("ResendReportsWrittenStatusAfterLaterChanges", func(t *testing.T) {
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)
		createExecution(t, store, storage.Execution{ID: "exec", MaxAttempts: 1})
		park := releaseRequest(claimOne(t, store, "w1"), "park")
		park.NewStatus = storage.StatusWaiting
		park.WaitingSignal = "go"
		parked := mustCommit(t, store, park)
		expectSameAnswer := func(after string) {
			t.Helper()
			if resent := mustCommit(t, store, park); resent.Status != storage.StatusWaiting || !sameCommitResult(parked, resent) {
				t.Fatalf("expected resend result %+v after %s, got %+v", parked, after, resent)
			}
		}
		signalExec(t, store)
		expectSameAnswer("a signal")
		claimOne(t, store, "w2")
		expectSameAnswer("another claim")
		clock.Advance(testLeaseTTL)
		recoverExpired(t, store, 1)
		expectSameAnswer("the last attempt failed")
		if err := store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: "r"}); err != nil {
			t.Fatal(err)
		}
		mustCancel(t, store, "exec")
		expectSameAnswer("a retry and a cancellation")
	})

	t.Run("CommitThatKeepsTheLeaseReportsARequestedCancellation", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		expectReport := func(req storage.CommitTurnRequest, want bool) storage.CommitTurnResult {
			t.Helper()
			result := mustCommit(t, store, req)
			if result.CancelRequested != want || result.Status != storage.StatusRunning {
				t.Fatalf("commit %s: expected a running execution with cancel requested=%v, got %+v", req.CommitID, want, result)
			}
			return result
		}
		before := checkpointRequest(held, "before", stepCompleted(1))
		held.Version = expectReport(before, false).NewVersion
		expectReport(before, false)
		mustCancel(t, store, "exec")
		expectReport(before, true)
		after := checkpointRequest(held, "after", stepCompleted(2))
		held.Version = expectReport(after, true).NewVersion
		expectReport(after, true)
		if journal := loadJournal(t, store, "exec"); len(journal) != 2 {
			t.Fatalf("expected both checkpoints to be kept, got %+v", journal)
		}

		release := releaseRequest(held, "release")
		release.Events = []storage.JournalEvent{stepCompleted(3)}
		first := mustCommit(t, store, release)
		if first.Status != storage.StatusCanceled || first.CancelRequested {
			t.Fatalf("expected a released commit to report the cancellation only as its status, got %+v", first)
		}
		if err := store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: "r"}); err != nil {
			t.Fatal(err)
		}
		if resent := mustCommit(t, store, release); !sameCommitResult(first, resent) {
			t.Fatalf("expected resend result %+v, got %+v", first, resent)
		}
		expectReport(checkpointRequest(claimOne(t, store, "w2"), "retried", storage.JournalEvent{Seq: 5, Type: storage.EventStepCompleted, StepKey: "s"}), false)
	})

	t.Run("SignalConsumedByTheParkingCommitDoesNotWakeIt", func(t *testing.T) {
		for remaining, want := range []storage.ExecutionStatus{storage.StatusWaiting, storage.StatusPending} {
			store := newStore(t, NewManualClock(baseTime))
			createExecution(t, store, storage.Execution{ID: "exec"})
			park := releaseRequest(claimOne(t, store, "w1"), "park")
			for i := range remaining + 1 {
				mustDeliver(t, store, "exec", storage.Signal{ID: fmt.Sprint("s", i), Name: "go"})
			}
			park.NewStatus = storage.StatusWaiting
			park.WaitingSignal = "go"
			park.Events = []storage.JournalEvent{{Seq: 1, Type: storage.EventSignalReceived, StepKey: "go"}}
			park.ConsumeSignal = &storage.SignalConsumption{ID: "s0", Seq: 1}
			if got := mustCommit(t, store, park); got.Status != want || got.WokenBySignal != (want == storage.StatusPending) {
				t.Fatalf("expected %s with %d signals left, got %+v", want, remaining, got)
			}
		}
	})
}

func cancelExec(t *testing.T, store storage.Store) {
	t.Helper()
	mustCancel(t, store, "exec")
}

func signalExec(t *testing.T, store storage.Store) {
	t.Helper()
	mustDeliver(t, store, "exec", storage.Signal{ID: "s1", Name: "go"})
}

func signalAndCancelExec(t *testing.T, store storage.Store) {
	t.Helper()
	signalExec(t, store)
	cancelExec(t, store)
}
