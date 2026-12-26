package storagetest_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

const (
	workflow = "wf"
	leaseTTL = 10 * time.Second
)

var startTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type fixture struct {
	inner  *memory.Store
	faulty *storagetest.FaultyStore
	held   map[string]storage.Execution
}

func newFixture(t *testing.T, executionIDs ...string) fixture {
	t.Helper()
	inner := memory.New(storagetest.NewManualClock(startTime))
	f := fixture{inner: inner, faulty: storagetest.NewFaultyStore(inner), held: make(map[string]storage.Execution)}
	for _, id := range executionIDs {
		if _, _, err := inner.CreateExecution(context.Background(), storage.Execution{ID: id, WorkflowName: workflow}); err != nil {
			t.Fatalf("CreateExecution(%s): %v", id, err)
		}
	}
	claimed, err := inner.ClaimExecutions(context.Background(), "worker", "", []string{workflow}, leaseTTL, len(executionIDs))
	if err != nil || len(claimed) != len(executionIDs) {
		t.Fatalf("claimed %d of %d: %v", len(claimed), len(executionIDs), err)
	}
	for _, c := range claimed {
		f.held[c.Execution.ID] = c.Execution
	}
	return f
}

func (f fixture) commit(ctx context.Context, executionID string) (storage.CommitTurnResult, error) {
	held := f.held[executionID]
	return f.faulty.CommitTurn(ctx, storage.CommitTurnRequest{
		ExecutionID:     executionID,
		CommitID:        "commit-" + executionID,
		LeaseToken:      held.LeaseToken,
		ExpectedVersion: held.Version,
		NewStatus:       storage.StatusRunning,
		KeepLease:       true,
		LeaseTTL:        leaseTTL,
		Events:          []storage.JournalEvent{{Seq: 1, Type: storage.EventStepCompleted, StepKey: "step"}},
	})
}

func (f fixture) expectJournalLength(t *testing.T, executionID string, want int) {
	t.Helper()
	journal, err := f.inner.LoadJournal(context.Background(), executionID)
	if err != nil || len(journal) != want {
		t.Fatalf("expected %d journal events for %s, got %d err=%v", want, executionID, len(journal), err)
	}
}

func expectTransient(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, storagetest.ErrInjected) {
		t.Fatalf("expected an injected error, got %v", err)
	}
	for _, definite := range []error{storage.ErrPermanent, storage.ErrStaleLease, storage.ErrExecutionCanceled, storage.ErrExecutionFinished, storage.ErrNotFound} {
		if errors.Is(err, definite) {
			t.Fatalf("expected a transient error, got one wrapping %v", definite)
		}
	}
}

func expectSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestFaultyStoreWithoutFaultsConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T, clock storage.Clock) storage.Store {
		return storagetest.NewFaultyStore(memory.New(clock))
	})
}

func TestFailRejectsBeforeReachingTheInnerStore(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	fault := f.faulty.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 2})

	for range 2 {
		_, err := f.commit(ctx, "a")
		expectTransient(t, err)
		f.expectJournalLength(t, "a", 0)
	}
	expectSuccess(t, fault.Wait(ctx, 2))

	_, err := f.commit(ctx, "a")
	expectSuccess(t, err)
	f.expectJournalLength(t, "a", 1)
}

func TestTargetSelectsMethodAndExecution(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a", "b")
	fault := f.faulty.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "a"})

	_, err := f.commit(ctx, "b")
	expectSuccess(t, err)
	_, err = f.faulty.LoadJournal(ctx, "a")
	expectSuccess(t, err)
	_, err = f.commit(ctx, "a")
	expectTransient(t, err)

	fault.Release()
	_, err = f.commit(ctx, "a")
	expectSuccess(t, err)
}

func TestTargetSelectsExecutionCreatedByIdempotencyKey(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t)
	f.faulty.Fail(storagetest.Target{Method: storagetest.MethodCreateExecution, ExecutionID: storage.DeriveExecutionID("", "key-1")})

	_, _, err := f.faulty.CreateExecution(ctx, storage.Execution{WorkflowName: workflow, IdempotencyKey: "key-2"})
	expectSuccess(t, err)
	_, _, err = f.faulty.CreateExecution(ctx, storage.Execution{WorkflowName: workflow, IdempotencyKey: "key-1"})
	expectTransient(t, err)
}

func TestTargetSkipsLeadingCalls(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	f.faulty.Fail(storagetest.Target{Method: storagetest.MethodLoadJournal, Skip: 1, Times: 1})

	_, err := f.faulty.LoadJournal(ctx, "a")
	expectSuccess(t, err)
	_, err = f.faulty.LoadJournal(ctx, "a")
	expectTransient(t, err)
	_, err = f.faulty.LoadJournal(ctx, "a")
	expectSuccess(t, err)
}

func TestFailWithReturnsTheGivenError(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	f.faulty.FailWith(storagetest.Target{Method: storagetest.MethodCommitTurn}, storage.ErrPermanent)

	_, err := f.commit(ctx, "a")
	if !errors.Is(err, storage.ErrPermanent) || errors.Is(err, storagetest.ErrInjected) {
		t.Fatalf("expected a permanent store error, got %v", err)
	}
	f.expectJournalLength(t, "a", 0)
}

func TestWaitReportsAnUnmetExpectation(t *testing.T) {
	f := newFixture(t, "a")
	fault := f.faulty.Fail(storagetest.Target{})
	ctx, cancel := context.WithCancel(testContext(t))
	cancel()

	if err := fault.Wait(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
}

func TestDropResponseAppliesTheCallAndHidesItsResult(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	fault := f.faulty.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})

	result, err := f.commit(ctx, "a")
	expectTransient(t, err)
	if result.NewVersion != 0 || result.LeaseExpiresAt != nil {
		t.Fatalf("expected no result with a dropped response, got %+v", result)
	}
	expectSuccess(t, fault.Wait(ctx, 1))
	f.expectJournalLength(t, "a", 1)

	result, err = f.commit(ctx, "a")
	expectSuccess(t, err)
	if want := f.held["a"].Version + 1; result.NewVersion != want {
		t.Fatalf("expected the resend to report version %d, got %d", want, result.NewVersion)
	}
	f.expectJournalLength(t, "a", 1)
}

func TestDropResponseHidesDefiniteErrors(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	f.faulty.DropResponse(storagetest.Target{Method: storagetest.MethodRenewLease, Times: 1})
	staleToken := f.held["a"].LeaseToken - 1

	expectTransient(t, f.faulty.RenewLease(ctx, "a", staleToken, leaseTTL))
	if err := f.faulty.RenewLease(ctx, "a", staleToken, leaseTTL); !errors.Is(err, storage.ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease once responses arrive, got %v", err)
	}
}

func TestFailuresThenDroppedResponseFormASequence(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	target := storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1}
	f.faulty.Fail(target)
	f.faulty.DropResponse(target)

	_, err := f.commit(ctx, "a")
	expectTransient(t, err)
	f.expectJournalLength(t, "a", 0)
	_, err = f.commit(ctx, "a")
	expectTransient(t, err)
	f.expectJournalLength(t, "a", 1)
	_, err = f.commit(ctx, "a")
	expectSuccess(t, err)
}

func TestHoldBlocksOneExecutionWhileOthersProceed(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "stuck", "free")
	hold := f.faulty.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "stuck"})
	stuck := make(chan error, 1)
	go func() {
		_, err := f.commit(ctx, "stuck")
		stuck <- err
	}()
	expectSuccess(t, hold.Wait(ctx, 1))

	_, err := f.commit(ctx, "free")
	expectSuccess(t, err)
	expectSuccess(t, f.faulty.RenewLease(ctx, "stuck", f.held["stuck"].LeaseToken, leaseTTL))
	f.expectJournalLength(t, "free", 1)
	f.expectJournalLength(t, "stuck", 0)
	select {
	case err := <-stuck:
		t.Fatalf("held call returned before release: %v", err)
	default:
	}

	hold.Release()
	hold.Release()
	expectSuccess(t, <-stuck)
	f.expectJournalLength(t, "stuck", 1)
}

func TestHeldCallStopsOnContextCancellation(t *testing.T) {
	f := newFixture(t, "a")
	hold := f.faulty.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn})
	ctx, cancel := context.WithCancel(testContext(t))
	held := make(chan error, 1)
	go func() {
		_, err := f.commit(ctx, "a")
		held <- err
	}()
	expectSuccess(t, hold.Wait(testContext(t), 1))

	cancel()
	if err := <-held; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	f.expectJournalLength(t, "a", 0)
}

func TestHeldCallThenDropsItsResponse(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	target := storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1}
	hold := f.faulty.Hold(target)
	drop := f.faulty.DropResponse(target)
	held := make(chan error, 1)
	go func() {
		_, err := f.commit(ctx, "a")
		held <- err
	}()
	expectSuccess(t, hold.Wait(ctx, 1))
	hold.Release()

	expectTransient(t, <-held)
	expectSuccess(t, drop.Wait(ctx, 1))
	f.expectJournalLength(t, "a", 1)
}

func TestDelayPostponesTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, "a")
		f.faulty.Delay(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1}, time.Minute)

		start := time.Now()
		_, err := f.commit(context.Background(), "a")
		expectSuccess(t, err)
		if elapsed := time.Since(start); elapsed != time.Minute {
			t.Fatalf("expected a delay of one minute, got %s", elapsed)
		}
		f.expectJournalLength(t, "a", 1)
	})
}

func TestDelayStopsOnContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, "a")
		f.faulty.Delay(storagetest.Target{Method: storagetest.MethodCommitTurn}, time.Hour)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		start := time.Now()
		_, err := f.commit(ctx, "a")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("expected the deadline after one second, got %v after %s", err, time.Since(start))
		}
		f.expectJournalLength(t, "a", 0)
	})
}

func TestCanceledCallDoesNotUseUpAFault(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	f.faulty.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	if _, err := f.commit(canceled, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	_, err := f.commit(ctx, "a")
	expectTransient(t, err)
	f.expectJournalLength(t, "a", 1)
}

func callEveryMethod(ctx context.Context, store storage.Store) map[storagetest.Method]error {
	errs := make(map[storagetest.Method]error)
	errs[storagetest.MethodProbe] = store.Probe(ctx)
	_, _, errs[storagetest.MethodCreateExecution] = store.CreateExecution(ctx, storage.Execution{ID: "created", WorkflowName: workflow})
	_, errs[storagetest.MethodClaimExecutions] = store.ClaimExecutions(ctx, "worker", "", []string{workflow}, leaseTTL, 1)
	_, errs[storagetest.MethodRecoverExpired] = store.RecoverExpired(ctx, "", 1)
	errs[storagetest.MethodRenewLease] = store.RenewLease(ctx, "a", 1, leaseTTL)
	_, errs[storagetest.MethodCommitTurn] = store.CommitTurn(ctx, storage.CommitTurnRequest{ExecutionID: "a"})
	errs[storagetest.MethodDeliverSignal] = store.DeliverSignal(ctx, "a", storage.Signal{ID: "s", Name: "s"})
	_, errs[storagetest.MethodListUnconsumedSignals] = store.ListUnconsumedSignals(ctx, "a", "")
	errs[storagetest.MethodCancelExecution] = store.CancelExecution(ctx, "a")
	errs[storagetest.MethodRetryExecution] = store.RetryExecution(ctx, "a", storage.RetryRequest{ID: "retry"})
	_, errs[storagetest.MethodGetExecution] = store.GetExecution(ctx, "a")
	_, errs[storagetest.MethodLoadJournal] = store.LoadJournal(ctx, "a")
	_, errs[storagetest.MethodListExecutions] = store.ListExecutions(ctx, storage.ListExecutionsFilter{})
	_, errs[storagetest.MethodMeasureBacklog] = store.MeasureBacklog(ctx, "", 1)
	return errs
}

func TestOutageFailsEveryMethodUntilReleased(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	outage := f.faulty.StartOutage()

	errs := callEveryMethod(ctx, f.faulty)
	if methods := reflect.TypeFor[storage.Store]().NumMethod(); len(errs) != methods {
		t.Fatalf("expected all %d store methods to be exercised, got %d", methods, len(errs))
	}
	for method, err := range errs {
		expectTransient(t, err)
		expectSuccess(t, outage.WaitFor(ctx, method, "", 1))
	}
	if exec, err := f.inner.GetExecution(ctx, "a"); err != nil || exec.CancelRequested {
		t.Fatalf("expected the inner store untouched, got %+v err=%v", exec, err)
	}

	outage.Release()
	_, err := f.commit(ctx, "a")
	expectSuccess(t, err)
}

func TestWriteOutageFailsOnlyWritesUntilReleased(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	outage := f.faulty.StartWriteOutage()

	for method, err := range callEveryMethod(ctx, f.faulty) {
		switch method {
		case storagetest.MethodGetExecution, storagetest.MethodLoadJournal, storagetest.MethodListExecutions, storagetest.MethodListUnconsumedSignals, storagetest.MethodMeasureBacklog:
			expectSuccess(t, err)
		default:
			expectTransient(t, err)
			expectSuccess(t, outage.WaitFor(ctx, method, "", 1))
		}
	}
	if exec, err := f.inner.GetExecution(ctx, "a"); err != nil || exec.CancelRequested {
		t.Fatalf("expected the inner store untouched, got %+v err=%v", exec, err)
	}

	outage.Release()
	expectSuccess(t, f.faulty.Probe(ctx))
	_, err := f.commit(ctx, "a")
	expectSuccess(t, err)
}

func TestOutageAffectsAllGoroutinesAndCanBeAwaited(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a", "b", "c")
	outage := f.faulty.StartOutage()
	var wg sync.WaitGroup
	for executionID := range f.held {
		wg.Go(func() {
			for {
				_, err := f.commit(ctx, executionID)
				if err == nil {
					return
				}
				if !errors.Is(err, storagetest.ErrInjected) {
					t.Errorf("commit %s: %v", executionID, err)
					return
				}
				runtime.Gosched()
			}
		})
	}
	for executionID := range f.held {
		expectSuccess(t, outage.WaitFor(ctx, storagetest.MethodCommitTurn, executionID, 2))
		f.expectJournalLength(t, executionID, 0)
	}

	outage.Release()
	wg.Wait()
	for executionID := range f.held {
		f.expectJournalLength(t, executionID, 1)
	}
}

func TestOutageRejectsHeldCallOnRelease(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	hold := f.faulty.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn})
	held := make(chan error, 1)
	go func() {
		_, err := f.commit(ctx, "a")
		held <- err
	}()
	expectSuccess(t, hold.Wait(ctx, 1))

	f.faulty.StartOutage()
	hold.Release()
	expectTransient(t, <-held)
	f.expectJournalLength(t, "a", 0)
}

func TestOutageDoesNotUseUpScriptedFaults(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	f.faulty.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
	outage := f.faulty.StartOutage()
	_, err := f.commit(ctx, "a")
	expectTransient(t, err)
	outage.Release()

	_, err = f.commit(ctx, "a")
	expectTransient(t, err)
	f.expectJournalLength(t, "a", 1)
}

type chaosOutcome struct {
	rejected bool
	dropped  bool
	delay    time.Duration
}

func deliverUnderChaos(t *testing.T, f fixture, executionID string, calls int) []chaosOutcome {
	t.Helper()
	ctx := context.Background()
	outcomes := make([]chaosOutcome, calls)
	for i := range calls {
		signalID := fmt.Sprintf("signal-%d", i)
		start := time.Now()
		err := f.faulty.DeliverSignal(ctx, executionID, storage.Signal{ID: signalID, Name: signalID})
		outcomes[i].delay = time.Since(start)
		if err != nil && !errors.Is(err, storagetest.ErrInjected) {
			t.Errorf("DeliverSignal: %v", err)
		}
		applied, listErr := f.inner.ListUnconsumedSignals(ctx, executionID, signalID)
		if listErr != nil {
			t.Errorf("ListUnconsumedSignals: %v", listErr)
		}
		if err == nil && len(applied) != 1 {
			t.Errorf("call %d succeeded without being applied", i)
		}
		outcomes[i].rejected = err != nil && len(applied) == 0
		outcomes[i].dropped = err != nil && len(applied) == 1
	}
	return outcomes
}

func chaosSequence(t *testing.T, chaos storagetest.Chaos, calls int) []chaosOutcome {
	t.Helper()
	var outcomes []chaosOutcome
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, "a")
		f.faulty.StartChaos(chaos)
		outcomes = deliverUnderChaos(t, f, "a", calls)
	})
	return outcomes
}

func TestChaosRepeatsForTheSameSeedAndCallSequence(t *testing.T) {
	chaos := storagetest.Chaos{Seed: 7, ErrorRate: 0.2, DropRate: 0.3, DelayRate: 0.4, MaxDelay: time.Second}
	first := chaosSequence(t, chaos, 1000)
	if second := chaosSequence(t, chaos, 1000); !slices.Equal(first, second) {
		t.Fatal("expected the same seed to repeat the same faults")
	}
	chaos.Seed = 8
	if other := chaosSequence(t, chaos, 1000); slices.Equal(first, other) {
		t.Fatal("expected another seed to give other faults")
	}
}

func TestChaosFollowsTheConfiguredRates(t *testing.T) {
	outcomes := chaosSequence(t, storagetest.Chaos{Seed: 1, ErrorRate: 0.2, DropRate: 0.3, DelayRate: 0.4, MaxDelay: time.Second}, 2000)
	rejected, dropped, delayed := 0, 0, 0
	for _, outcome := range outcomes {
		if outcome.rejected {
			rejected++
		}
		if outcome.dropped {
			dropped++
		}
		if outcome.delay > 0 {
			delayed++
		}
		if outcome.delay > time.Second {
			t.Fatalf("delay %s exceeds the maximum", outcome.delay)
		}
	}
	for _, rate := range []struct {
		name           string
		got, low, high int
	}{
		{"rejected", rejected, 300, 500},
		{"dropped", dropped, 500, 700},
		{"delayed", delayed, 700, 900},
	} {
		if rate.got < rate.low || rate.got > rate.high {
			t.Errorf("%s %d of %d calls, expected %d to %d", rate.name, rate.got, len(outcomes), rate.low, rate.high)
		}
	}
}

func TestChaosPerExecutionIsIndependentOfInterleaving(t *testing.T) {
	const calls = 200
	executionIDs := []string{"a", "b", "c", "d"}
	chaos := storagetest.Chaos{Seed: 3, ErrorRate: 0.3, DropRate: 0.3}
	run := func(concurrent bool) map[string][]chaosOutcome {
		f := newFixture(t, executionIDs...)
		f.faulty.StartChaos(chaos)
		var mu sync.Mutex
		outcomes := make(map[string][]chaosOutcome)
		var wg sync.WaitGroup
		for _, executionID := range executionIDs {
			wg.Go(func() {
				got := deliverUnderChaos(t, f, executionID, calls)
				for i := range got {
					got[i].delay = 0
				}
				mu.Lock()
				defer mu.Unlock()
				outcomes[executionID] = got
			})
			if !concurrent {
				wg.Wait()
			}
		}
		wg.Wait()
		return outcomes
	}

	sequential := run(false)
	if concurrent := run(true); !reflect.DeepEqual(sequential, concurrent) {
		t.Fatal("expected each execution to see the same faults in any interleaving")
	}
	if slices.Equal(sequential["a"], sequential["b"]) {
		t.Fatal("expected different executions to see different faults")
	}
}

func TestOutageDoesNotShiftChaos(t *testing.T) {
	chaos := storagetest.Chaos{Seed: 5, ErrorRate: 0.5}
	want := chaosSequence(t, chaos, 50)
	f := newFixture(t, "a")
	f.faulty.StartChaos(chaos)
	outage := f.faulty.StartOutage()
	for range 3 {
		expectTransient(t, f.faulty.DeliverSignal(context.Background(), "a", storage.Signal{ID: "s", Name: "s"}))
	}
	outage.Release()

	for i, got := range deliverUnderChaos(t, f, "a", 50) {
		if got.rejected != want[i].rejected {
			t.Fatalf("call %d: expected rejected=%t after the outage", i, want[i].rejected)
		}
	}
}

func TestChaosErrorsAreTransientAndStopOnRelease(t *testing.T) {
	ctx := testContext(t)
	f := newFixture(t, "a")
	chaos := f.faulty.StartChaos(storagetest.Chaos{ErrorRate: 1})
	_, err := f.commit(ctx, "a")
	expectTransient(t, err)
	expectSuccess(t, chaos.WaitFor(ctx, storagetest.MethodCommitTurn, "a", 1))
	f.expectJournalLength(t, "a", 0)
	chaos.Release()

	chaos = f.faulty.StartChaos(storagetest.Chaos{DropRate: 1})
	_, err = f.commit(ctx, "a")
	expectTransient(t, err)
	f.expectJournalLength(t, "a", 1)
	chaos.Release()

	_, err = f.commit(ctx, "a")
	expectSuccess(t, err)
}

func TestInvalidFaultConfigurationPanics(t *testing.T) {
	for name, configure := range map[string]func(*storagetest.FaultyStore){
		"negative rate":          func(s *storagetest.FaultyStore) { s.StartChaos(storagetest.Chaos{ErrorRate: -0.1}) },
		"rate above one":         func(s *storagetest.FaultyStore) { s.StartChaos(storagetest.Chaos{DelayRate: 1.1, MaxDelay: 1}) },
		"error plus drop":        func(s *storagetest.FaultyStore) { s.StartChaos(storagetest.Chaos{ErrorRate: 0.6, DropRate: 0.6}) },
		"delay without maximum":  func(s *storagetest.FaultyStore) { s.StartChaos(storagetest.Chaos{DelayRate: 0.5}) },
		"negative times":         func(s *storagetest.FaultyStore) { s.Fail(storagetest.Target{Times: -1}) },
		"negative skip":          func(s *storagetest.FaultyStore) { s.Fail(storagetest.Target{Skip: -1}) },
		"nil error":              func(s *storagetest.FaultyStore) { s.FailWith(storagetest.Target{}, nil) },
		"delay without duration": func(s *storagetest.FaultyStore) { s.Delay(storagetest.Target{}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected a panic")
				}
			}()
			configure(newFixture(t).faulty)
		})
	}
}
