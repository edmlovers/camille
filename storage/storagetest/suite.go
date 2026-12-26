package storagetest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

type ManualClock struct {
	mu  sync.RWMutex
	now time.Time
}

func NewManualClock(start time.Time) *ManualClock {
	return &ManualClock{now: start.UTC()}
}

func (c *ManualClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *ManualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type Factory func(t *testing.T, clock storage.Clock) storage.Store

func Run(t *testing.T, newStore Factory) {
	t.Helper()

	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("CreateAndIdempotency", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		exec1, created, err := store.CreateExecution(ctx, storage.Execution{
			WorkflowName:   "order",
			Queue:          "orders",
			IdempotencyKey: "idem-1",
			Input:          []byte(`{"id":1}`),
		})
		if err != nil {
			t.Fatalf("CreateExecution: %v", err)
		}
		if !created {
			t.Fatalf("expected created=true")
		}
		if exec1.Status != storage.StatusPending || exec1.Version != 1 {
			t.Fatalf("unexpected initial state: status=%s version=%d", exec1.Status, exec1.Version)
		}

		execDup, created, err := store.CreateExecution(ctx, storage.Execution{
			WorkflowName:   "order",
			Queue:          "orders",
			IdempotencyKey: "idem-1",
			Input:          []byte(`{"id":2}`),
		})
		if err != nil {
			t.Fatalf("duplicate CreateExecution: %v", err)
		}
		if created {
			t.Fatalf("expected created=false on duplicate idempotency key")
		}
		if execDup.ID != exec1.ID || string(execDup.Input) != `{"id":1}` {
			t.Fatalf("expected existing execution %s, got %s with input %s", exec1.ID, execDup.ID, execDup.Input)
		}

		execOtherQ, created, err := store.CreateExecution(ctx, storage.Execution{
			WorkflowName:   "order",
			Queue:          "billing",
			IdempotencyKey: "idem-1",
		})
		if err != nil || !created || execOtherQ.ID == exec1.ID {
			t.Fatalf("expected new execution on different queue, got id=%s created=%v err=%v", execOtherQ.ID, created, err)
		}

		byID, created, err := store.CreateExecution(ctx, storage.Execution{ID: "exec-1", WorkflowName: "order"})
		if err != nil || !created || byID.ID != "exec-1" {
			t.Fatalf("expected explicit ID exec-1, got id=%s created=%v err=%v", byID.ID, created, err)
		}
		again, created, err := store.CreateExecution(ctx, storage.Execution{ID: "exec-1", WorkflowName: "order"})
		if err != nil || created || again.ID != "exec-1" {
			t.Fatalf("expected existing exec-1, got id=%s created=%v err=%v", again.ID, created, err)
		}
	})

	t.Run("ConcurrentClaimSingleWinner", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, err := store.CreateExecution(ctx, storage.Execution{
			ID:           "exec-race",
			WorkflowName: "wf",
		})
		if err != nil {
			t.Fatalf("CreateExecution: %v", err)
		}

		const workers = 16
		var winners atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})

		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				claimed, err := store.ClaimExecutions(ctx, "worker", storage.DefaultQueue, []string{"wf"}, 30*time.Second, 1)
				if err != nil {
					t.Errorf("worker %d claim error: %v", idx, err)
					return
				}
				if len(claimed) == 1 {
					winners.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if got := winners.Load(); got != 1 {
			t.Fatalf("expected exactly 1 winner, got %d", got)
		}
	})

	t.Run("LeaseExpiryAndFencingToken", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, err := store.CreateExecution(ctx, storage.Execution{
			ID:           "exec-fence",
			WorkflowName: "wf",
			MaxAttempts:  5,
		})
		if err != nil {
			t.Fatalf("CreateExecution: %v", err)
		}

		c1, err := store.ClaimExecutions(ctx, "worker-a", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		if err != nil || len(c1) != 1 {
			t.Fatalf("claim 1 failed: len=%d err=%v", len(c1), err)
		}
		tok1 := c1[0].Execution.LeaseToken
		ver1 := c1[0].Execution.Version

		clock.Advance(5 * time.Second)
		cNone, err := store.ClaimExecutions(ctx, "worker-b", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		if err != nil || len(cNone) != 0 {
			t.Fatalf("expected 0 claimed before expiry, got %d err=%v", len(cNone), err)
		}

		clock.Advance(6 * time.Second)
		recoverExpired(t, store, 1)
		c2, err := store.ClaimExecutions(ctx, "worker-b", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		if err != nil || len(c2) != 1 {
			t.Fatalf("claim 2 failed: len=%d err=%v", len(c2), err)
		}
		tok2 := c2[0].Execution.LeaseToken
		ver2 := c2[0].Execution.Version
		if tok2 <= tok1 {
			t.Fatalf("expected LeaseToken to increment: tok1=%d tok2=%d", tok1, tok2)
		}

		if err := store.RenewLease(ctx, "exec-fence", tok1, 10*time.Second); !errors.Is(err, storage.ErrStaleLease) {
			t.Fatalf("expected ErrStaleLease on zombie RenewLease, got %v", err)
		}
		_, err = store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-1",
			ExecutionID:     "exec-fence",
			LeaseToken:      tok1,
			ExpectedVersion: ver1,
			NewStatus:       storage.StatusCompleted,
		})
		if !errors.Is(err, storage.ErrStaleLease) {
			t.Fatalf("expected ErrStaleLease on zombie CommitTurn, got %v", err)
		}

		_, err = store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-2",
			ExecutionID:     "exec-fence",
			LeaseToken:      tok2,
			ExpectedVersion: ver2,
			NewStatus:       storage.StatusCompleted,
			Output:          []byte(`"ok"`),
		})
		if err != nil {
			t.Fatalf("worker-b CommitTurn failed: %v", err)
		}
	})

	t.Run("CheckpointKeepLeaseAndCAS", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, _ = store.CreateExecution(ctx, storage.Execution{ID: "exec-cp", WorkflowName: "wf"})
		claimed, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 30*time.Second, 1)
		ex := claimed[0].Execution

		res1, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-3",
			ExecutionID:     ex.ID,
			LeaseToken:      ex.LeaseToken,
			ExpectedVersion: ex.Version,
			NewStatus:       storage.StatusRunning,
			KeepLease:       true,
			LeaseTTL:        30 * time.Second,
			Events: []storage.JournalEvent{
				{Seq: 1, Type: storage.EventStepCompleted, StepKey: "step-1", Payload: []byte(`1`)},
			},
		})
		if err != nil {
			t.Fatalf("checkpoint 1 failed: %v", err)
		}
		if res1.NewVersion != ex.Version+1 {
			t.Fatalf("expected version %d, got %d", ex.Version+1, res1.NewVersion)
		}

		_, err = store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-4",
			ExecutionID:     ex.ID,
			LeaseToken:      ex.LeaseToken,
			ExpectedVersion: ex.Version,
			NewStatus:       storage.StatusCompleted,
		})
		if !errors.Is(err, storage.ErrStaleLease) {
			t.Fatalf("expected ErrStaleLease on stale version, got %v", err)
		}

		_, err = store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-5",
			ExecutionID:     ex.ID,
			LeaseToken:      ex.LeaseToken,
			ExpectedVersion: res1.NewVersion,
			NewStatus:       storage.StatusCompleted,
			Output:          []byte(`"done"`),
		})
		if err != nil {
			t.Fatalf("final commit failed: %v", err)
		}

		journal, err := store.LoadJournal(ctx, ex.ID)
		if err != nil || len(journal) != 1 || journal[0].StepKey != "step-1" {
			t.Fatalf("unexpected journal: %+v err=%v", journal, err)
		}
	})

	t.Run("PoisonPillMaxAttempts", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, _ = store.CreateExecution(ctx, storage.Execution{
			ID:           "exec-poison",
			WorkflowName: "wf",
			MaxAttempts:  2,
		})

		c1, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 5*time.Second, 1)
		if len(c1) != 1 {
			t.Fatalf("expected first claim")
		}

		clock.Advance(6 * time.Second)
		recoverExpired(t, store, 1)
		c2, _ := store.ClaimExecutions(ctx, "w2", storage.DefaultQueue, []string{"wf"}, 5*time.Second, 1)
		if len(c2) != 1 || c2[0].Execution.Attempt != 1 {
			t.Fatalf("expected second claim with attempt=1, got len=%d", len(c2))
		}

		clock.Advance(6 * time.Second)
		recoverExpired(t, store, 1)
		c3, _ := store.ClaimExecutions(ctx, "w3", storage.DefaultQueue, []string{"wf"}, 5*time.Second, 1)
		if len(c3) != 0 {
			t.Fatalf("expected 0 claims after poison pill, got %d", len(c3))
		}
		got, _ := store.GetExecution(ctx, "exec-poison")
		if got.Status != storage.StatusFailed {
			t.Fatalf("expected status failed, got %s", got.Status)
		}
	})

	t.Run("SleepAndWakeupAt", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, _ = store.CreateExecution(ctx, storage.Execution{ID: "exec-sleep", WorkflowName: "wf"})
		c1, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		wakeup := clock.Now().Add(10 * time.Minute)
		_, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-6",
			ExecutionID:     "exec-sleep",
			LeaseToken:      c1[0].Execution.LeaseToken,
			ExpectedVersion: c1[0].Execution.Version,
			NewStatus:       storage.StatusWaiting,
			WakeupAt:        &wakeup,
		})
		if err != nil {
			t.Fatalf("CommitTurn waiting: %v", err)
		}

		clock.Advance(9 * time.Minute)
		cEarly, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		if len(cEarly) != 0 {
			t.Fatalf("expected not claimable before wakeup_at")
		}

		clock.Advance(1 * time.Minute)
		cReady, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		if len(cReady) != 1 {
			t.Fatalf("expected claimable at wakeup_at")
		}
	})

	t.Run("SignalIdempotencyFIFOAndLostWakeupPrevention", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, _ = store.CreateExecution(ctx, storage.Execution{ID: "exec-sig", WorkflowName: "wf"})
		c1, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)

		if err := store.DeliverSignal(ctx, "exec-sig", storage.Signal{ID: "s1", Name: "paid", Payload: []byte(`1`)}); err != nil {
			t.Fatalf("DeliverSignal s1: %v", err)
		}

		if err := store.DeliverSignal(ctx, "exec-sig", storage.Signal{ID: "s1", Name: "paid", Payload: []byte(`1`)}); err != nil {
			t.Fatalf("DeliverSignal duplicate s1: %v", err)
		}
		if err := store.DeliverSignal(ctx, "exec-sig", storage.Signal{ID: "s2", Name: "paid", Payload: []byte(`2`)}); err != nil {
			t.Fatalf("DeliverSignal s2: %v", err)
		}

		res, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-7",
			ExecutionID:     "exec-sig",
			LeaseToken:      c1[0].Execution.LeaseToken,
			ExpectedVersion: c1[0].Execution.Version,
			NewStatus:       storage.StatusWaiting,
			WaitingSignal:   "paid",
		})
		if err != nil {
			t.Fatalf("CommitTurn: %v", err)
		}
		if !res.WokenBySignal {
			t.Fatalf("expected WokenBySignal=true")
		}

		ex, _ := store.GetExecution(ctx, "exec-sig")
		if ex.Status != storage.StatusPending {
			t.Fatalf("expected StatusPending after lost-wakeup prevention, got %s", ex.Status)
		}

		c2, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
		sigs, err := store.ListUnconsumedSignals(ctx, "exec-sig", "paid")
		if err != nil || len(sigs) != 2 || sigs[0].ID != "s1" || sigs[1].ID != "s2" {
			t.Fatalf("expected [s1, s2], got %+v err=%v", sigs, err)
		}

		_, err = store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-8",
			ExecutionID:     "exec-sig",
			LeaseToken:      c2[0].Execution.LeaseToken,
			ExpectedVersion: c2[0].Execution.Version,
			NewStatus:       storage.StatusRunning,
			KeepLease:       true,
			LeaseTTL:        10 * time.Second,
			ConsumeSignal:   &storage.SignalConsumption{ID: "s1", Seq: 1},
			Events: []storage.JournalEvent{
				{Seq: 1, Type: storage.EventSignalReceived, StepKey: "paid", Payload: []byte(`1`)},
			},
		})
		if err != nil {
			t.Fatalf("consume signal s1: %v", err)
		}

		rem, _ := store.ListUnconsumedSignals(ctx, "exec-sig", "paid")
		if len(rem) != 1 || rem[0].ID != "s2" {
			t.Fatalf("expected only s2 remaining, got %+v", rem)
		}
	})

	t.Run("CancelAndRetryExecution", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		_, _, _ = store.CreateExecution(ctx, storage.Execution{ID: "exec-cancel", WorkflowName: "wf"})
		c1, _ := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)

		if err := store.CancelExecution(ctx, "exec-cancel"); err != nil {
			t.Fatalf("CancelExecution: %v", err)
		}
		if err := store.RenewLease(ctx, "exec-cancel", c1[0].Execution.LeaseToken, 10*time.Second); !errors.Is(err, storage.ErrExecutionCanceled) {
			t.Fatalf("expected ErrExecutionCanceled on RenewLease, got %v", err)
		}

		_, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
			CommitID:        "suite-commit-9",
			ExecutionID:     "exec-cancel",
			LeaseToken:      c1[0].Execution.LeaseToken,
			ExpectedVersion: c1[0].Execution.Version,
			NewStatus:       storage.StatusCanceled,
		})
		if err != nil {
			t.Fatalf("CommitTurn canceled: %v", err)
		}

		if err := store.RetryExecution(ctx, "exec-cancel", storage.RetryRequest{ID: "retry"}); err != nil {
			t.Fatalf("RetryExecution: %v", err)
		}
		got, _ := store.GetExecution(ctx, "exec-cancel")
		if got.Status != storage.StatusPending || got.CancelRequested {
			t.Fatalf("expected pending with CancelRequested=false, got status=%s cancel=%v", got.Status, got.CancelRequested)
		}
	})

	t.Run("ConcurrentSignalVsCommitWaitingRace", func(t *testing.T) {
		ctx := context.Background()
		clock := NewManualClock(baseTime)
		store := newStore(t, clock)

		for i := range 32 {
			id := "exec-sig-race-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: id, WorkflowName: "wf"})
			if err != nil {
				t.Fatalf("CreateExecution: %v", err)
			}
			c, err := store.ClaimExecutions(ctx, "w1", storage.DefaultQueue, []string{"wf"}, 10*time.Second, 1)
			if err != nil || len(c) != 1 {
				t.Fatalf("claim failed: len=%d err=%v", len(c), err)
			}
			ex := c[0].Execution

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				_ = store.DeliverSignal(ctx, id, storage.Signal{ID: "sig-" + id, Name: "go", Payload: []byte(`true`)})
			}()
			go func() {
				defer wg.Done()
				<-start
				_, _ = store.CommitTurn(ctx, storage.CommitTurnRequest{
					CommitID:        "suite-commit-10",
					ExecutionID:     id,
					LeaseToken:      ex.LeaseToken,
					ExpectedVersion: ex.Version,
					NewStatus:       storage.StatusWaiting,
					WaitingSignal:   "go",
				})
			}()
			close(start)
			wg.Wait()

			got, err := store.GetExecution(ctx, id)
			if err != nil {
				t.Fatalf("GetExecution: %v", err)
			}
			if got.Status != storage.StatusPending {
				t.Fatalf("lost wakeup in iteration %d: expected StatusPending, got %s", i, got.Status)
			}
		}
	})

	runRecoveryCases(t, newStore, baseTime)
	runBacklogCases(t, newStore, baseTime)
	runCommitCases(t, newStore, baseTime)
	runIdentityCases(t, newStore, baseTime)
	runLifecycleCases(t, newStore, baseTime)
	runRetryCases(t, newStore, baseTime)
	runResolutionCases(t, newStore, baseTime)
	runSignalCases(t, newStore, baseTime)
	runLeaseCases(t, newStore, baseTime)
	runNameCases(t, newStore, baseTime)
}
