package chaostest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func outageLongerThanLeaseKeepsFinishedStep(w *world) {
	step := w.blockingStep()
	wf := sdk.NewWorkflow("outage", func(ctx *sdk.Context, _ struct{}) (string, error) {
		charged, err := sdk.Step(ctx, "charge", step.run)
		if err != nil {
			return "", err
		}
		return sdk.Step(ctx, "receipt", func(context.Context) (string, error) { return charged + "+receipt", nil })
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	handle := startAs(w, wf, "outage-1", struct{}{})
	w.awaitClosed("the step to start", step.started)

	outage := worker.faults.StartOutage()
	time.Sleep(2 * w.ttl)
	step.release()
	w.awaitInjected(outage, storagetest.MethodCommitTurn, handle.ID, 2)
	time.Sleep(2 * w.ttl)
	outage.Release()

	exec := w.awaitStatus(handle.ID, storage.StatusCompleted)
	if string(exec.Output) != `"finished+receipt"` || step.calls.Load() != 1 {
		w.t.Fatalf("expected one step run and its result kept, got output %s after %d runs", exec.Output, step.calls.Load())
	}
	if exec.LeaseToken != 1 || exec.Attempt != 0 {
		w.t.Fatalf("expected the same worker to finish under its first lease, got token %d attempt %d", exec.LeaseToken, exec.Attempt)
	}
}

func nextStepWaitsForAcknowledgedCheckpoint(w *world) {
	var secondStarted atomic.Bool
	wf := sdk.NewWorkflow("ordered", func(ctx *sdk.Context, _ struct{}) (int, error) {
		if _, err := sdk.Step(ctx, "first", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		return sdk.Step(ctx, "second", func(context.Context) (int, error) {
			secondStarted.Store(true)
			return 2, nil
		})
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	held := worker.faults.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn})
	worker.start()
	handle := startAs(w, wf, "ordered-1", struct{}{})

	w.awaitInjected(held, storagetest.MethodCommitTurn, handle.ID, 1)
	time.Sleep(2 * w.ttl)
	if secondStarted.Load() || len(w.journal(handle.ID)) != 0 {
		w.t.Fatal("the second step started before the first checkpoint was acknowledged")
	}
	held.Release()
	w.awaitStatus(handle.ID, storage.StatusCompleted)
	if !secondStarted.Load() {
		w.t.Fatal("the second step never ran")
	}
}

type everyPrimitive struct {
	wf          sdk.WorkflowDef[struct{}, string]
	chargeCalls atomic.Int32
	flakyCalls  atomic.Int32
}

func (w *world) everyPrimitive() *everyPrimitive {
	p := &everyPrimitive{}
	p.wf = sdk.NewWorkflow("every-primitive", func(ctx *sdk.Context, _ struct{}) (string, error) {
		charge, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			p.chargeCalls.Add(1)
			return "charged", nil
		})
		if err != nil {
			return "", err
		}
		flaky, err := sdk.Step(ctx, "flaky", func(context.Context) (string, error) {
			if p.flakyCalls.Add(1) == 1 {
				return "", errors.New("unavailable")
			}
			return "retried", nil
		}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: w.ttl / 10}))
		if err != nil {
			return "", err
		}
		sdk.Sleep(ctx, w.ttl/10)
		approver, err := sdk.WaitForEvent[string](ctx, "approval")
		if err != nil {
			return "", err
		}
		return strings.Join([]string{charge, flaky, approver}, ","), nil
	})
	return p
}

func (w *world) expectEveryPrimitiveCompletesOnce(worker *worker, p *everyPrimitive, execID string) {
	w.t.Helper()
	sdk.Register(worker.engine, p.wf)
	worker.start()
	startAs(w, p.wf, execID, struct{}{})
	w.await("the workflow to wait for its signal", func() bool {
		return w.execution(execID).WaitingSignal == "approval"
	})
	if err := sdk.Signal(context.Background(), worker.client, execID, "sig-1", "approval", "alice"); err != nil {
		w.t.Fatalf("Signal: %v", err)
	}
	exec := w.awaitStatus(execID, storage.StatusCompleted)
	if string(exec.Output) != `"charged,retried,alice"` {
		w.t.Fatalf("unexpected output %s", exec.Output)
	}
	w.expectJournal(execID,
		storage.EventStepCompleted, storage.EventStepRetryScheduled, storage.EventStepCompleted,
		storage.EventSleepScheduled, storage.EventSleepCompleted, storage.EventWaitSignal, storage.EventSignalReceived)
	if p.chargeCalls.Load() != 1 || p.flakyCalls.Load() != 2 {
		w.t.Fatalf("expected 1 charge and 2 flaky calls, got %d and %d", p.chargeCalls.Load(), p.flakyCalls.Load())
	}
	if exec.LeaseToken != 4 || exec.Attempt != 0 {
		w.t.Fatalf("expected 4 turns without a lost lease, got token %d attempt %d", exec.LeaseToken, exec.Attempt)
	}
}

func transientErrorsNeverFailExecution(w *world) {
	worker := w.worker("only")
	for _, method := range []storagetest.Method{storagetest.MethodLoadJournal, storagetest.MethodListUnconsumedSignals, storagetest.MethodDeliverSignal} {
		worker.faults.Fail(storagetest.Target{Method: method, Times: 3})
	}
	for commit := range 9 {
		worker.faults.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: commit, Times: 2})
	}
	w.expectEveryPrimitiveCompletesOnce(worker, w.everyPrimitive(), "transient-1")
}

func droppedCommitResponsesRepeatNothing(w *world) {
	worker := w.worker("only")
	const commits = 8
	drops := make([]*storagetest.Fault, commits)
	for commit := range commits {
		drops[commit] = worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: commit, Times: 1})
	}
	w.expectEveryPrimitiveCompletesOnce(worker, w.everyPrimitive(), "dropped-1")
	for _, drop := range drops[:7] {
		w.awaitInjected(drop, storagetest.MethodCommitTurn, "dropped-1", 1)
	}
}

func signalDuringParkingIsNotLost(w *world) {
	wf := sdk.NewWorkflow("parking", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.WaitForEvent[string](ctx, "approval")
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	parking := worker.faults.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
	worker.start()
	handle := startAs(w, wf, "parking-1", struct{}{})
	w.awaitInjected(parking, storagetest.MethodCommitTurn, handle.ID, 1)
	if err := sdk.Signal(context.Background(), w.client(), handle.ID, "sig-1", "approval", "alice"); err != nil {
		w.t.Fatalf("Signal: %v", err)
	}
	parking.Release()

	if exec := w.awaitStatus(handle.ID, storage.StatusCompleted); string(exec.Output) != `"alice"` {
		w.t.Fatalf("unexpected output %s", exec.Output)
	}
	w.expectJournal(handle.ID, storage.EventWaitSignal, storage.EventSignalReceived)
}

func (w *world) oneStep(name string, calls *atomic.Int32) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow(name, func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", func(context.Context) (string, error) {
			calls.Add(1)
			return "done", nil
		})
	})
}

func permanentErrorFailsExecutionAndFreesSlot(w *world) {
	var calls atomic.Int32
	wf := w.oneStep("oversized", &calls)
	worker := w.worker("only", func(cfg *engine.Config) { cfg.MaxConcurrency = 1 })
	sdk.Register(worker.engine, wf)
	worker.faults.FailWith(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "oversized-1", Times: 1},
		fmt.Errorf("%w: payload too large", storage.ErrPermanent))
	transient := worker.faults.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "oversized-1", Times: 3})
	worker.start()

	startAs(w, wf, "oversized-1", struct{}{})
	exec := w.awaitStatus("oversized-1", storage.StatusFailed)
	if !strings.Contains(exec.Error, "payload too large") || calls.Load() != 1 {
		w.t.Fatalf("expected the permanent error after one step run, got %q after %d runs", exec.Error, calls.Load())
	}
	w.awaitInjected(transient, storagetest.MethodCommitTurn, "oversized-1", 3)
	startAs(w, wf, "healthy-1", struct{}{})
	w.awaitStatus("healthy-1", storage.StatusCompleted)
}

func unrecordableFailureFreesSlot(w *world) {
	var calls atomic.Int32
	wf := w.oneStep("rejected", &calls)
	worker := w.worker("only", func(cfg *engine.Config) { cfg.MaxConcurrency = 1 })
	sdk.Register(worker.engine, wf)
	rejection := fmt.Errorf("%w: rejected", storage.ErrPermanent)
	worker.faults.FailWith(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "text-rejected", Times: 2}, rejection)
	worker.faults.FailWith(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: "all-rejected"}, rejection)
	worker.start()

	startAs(w, wf, "text-rejected", struct{}{})
	if exec := w.awaitStatus("text-rejected", storage.StatusFailed); exec.Error == "" {
		w.t.Fatal("expected a fallback error text")
	}
	startAs(w, wf, "all-rejected", struct{}{}, sdk.WithMaxAttempts(2))
	startAs(w, wf, "healthy-1", struct{}{})
	w.awaitStatus("healthy-1", storage.StatusCompleted)
	w.awaitStatus("all-rejected", storage.StatusFailed)
}

func unstorableErrorTextIsSanitized(w *world) {
	var seen []string
	wf := sdk.NewWorkflow("unstorable", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "binary", func(context.Context) (string, error) {
			return "", errors.New("bad\x00reply\xff")
		}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: w.ttl / 10}))
		seen = append(seen, err.Error())
		sdk.Sleep(ctx, w.ttl/10)
		return "", fmt.Errorf("workflow\x00: %w", err)
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "unstorable-1", struct{}{})

	exec := w.awaitStatus("unstorable-1", storage.StatusFailed)
	journal := w.expectJournal("unstorable-1", storage.EventStepRetryScheduled, storage.EventStepFailed, storage.EventSleepScheduled, storage.EventSleepCompleted)
	const readable = "bad\uFFFDreply\uFFFD"
	if journal[0].Error != readable || journal[1].Error != readable || exec.Error != "workflow\uFFFD: "+readable {
		w.t.Fatalf("expected readable recorded errors, got %q, %q and %q", journal[0].Error, journal[1].Error, exec.Error)
	}
	worker.shutdown()
	if len(seen) != 2 || seen[0] != readable || seen[1] != readable {
		w.t.Fatalf("expected the same step error live and on replay, got %q", seen)
	}
}

func stuckCommitsDelayNoOtherExecution(w *world) {
	var stuckCalls, healthyCalls atomic.Int32
	stuckWF := w.oneStep("stuck", &stuckCalls)
	healthyWF := sdk.NewWorkflow("healthy", func(ctx *sdk.Context, _ struct{}) (int, error) {
		for i := range 3 {
			if _, err := sdk.Step(ctx, fmt.Sprint("step-", i), func(context.Context) (int, error) {
				healthyCalls.Add(1)
				return i, nil
			}); err != nil {
				return 0, err
			}
		}
		return 3, nil
	})
	slow := w.blockingStep()
	slowWF := sdk.NewWorkflow("slow", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "slow", slow.run)
	})
	worker := w.worker("busy", func(cfg *engine.Config) { cfg.MaxConcurrency = 5 })
	sdk.Register(worker.engine, stuckWF)
	sdk.Register(worker.engine, healthyWF)
	sdk.Register(worker.engine, slowWF)

	stuckIDs := []string{"stuck-1", "stuck-2", "stuck-3"}
	var held []*storagetest.Fault
	for _, id := range stuckIDs {
		held = append(held, worker.faults.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn, ExecutionID: id}))
	}
	worker.start()
	for i, id := range stuckIDs {
		startAs(w, stuckWF, id, struct{}{})
		w.awaitInjected(held[i], storagetest.MethodCommitTurn, id, 1)
	}
	startAs(w, slowWF, "slow-1", struct{}{})
	w.awaitClosed("the slow step to start", slow.started)
	w.worker("other").start()

	began := time.Now()
	for i := range 5 {
		startAs(w, healthyWF, fmt.Sprint("healthy-", i), struct{}{})
	}
	for i := range 5 {
		w.awaitStatus(fmt.Sprint("healthy-", i), storage.StatusCompleted)
	}
	if elapsed := time.Since(began); elapsed > w.ttl+w.allowance {
		w.t.Fatalf("stuck commits delayed the others by %s", elapsed)
	}
	time.Sleep(3 * w.ttl)
	for _, id := range append(stuckIDs, "slow-1") {
		if exec := w.execution(id); exec.Status != storage.StatusRunning || exec.LeaseToken != 1 || !exec.LeaseExpiresAt.After(time.Now()) {
			w.t.Fatalf("%s lost its lease: %+v", id, exec)
		}
	}
	slow.release()
	w.awaitStatus("slow-1", storage.StatusCompleted)
	for i, id := range stuckIDs {
		held[i].Release()
		w.awaitStatus(id, storage.StatusCompleted)
	}
	if stuckCalls.Load() != 3 || healthyCalls.Load() != 15 {
		w.t.Fatalf("expected each step once, got %d stuck and %d healthy calls", stuckCalls.Load(), healthyCalls.Load())
	}
}

func cancellationSurvivesFaults(w *world) {
	step := w.blockingStep()
	wf := sdk.NewWorkflow("canceled", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", step.run)
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "canceled-1", struct{}{})
	w.awaitClosed("the step to start", step.started)

	worker.faults.Fail(storagetest.Target{Method: storagetest.MethodRenewLease, Times: 2})
	worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
	if err := worker.client.Cancel(context.Background(), "canceled-1"); err != nil {
		w.t.Fatalf("Cancel: %v", err)
	}
	w.awaitStatus("canceled-1", storage.StatusCanceled)
	w.expectJournal("canceled-1")
}

func finishedStepIsKeptWhenCanceled(w *world) {
	step := w.blockingStep()
	wf := sdk.NewWorkflow("canceled-late", func(ctx *sdk.Context, _ struct{}) (string, error) {
		if _, err := sdk.Step(ctx, "charge", step.runIgnoringCancellation); err != nil {
			return "", err
		}
		return sdk.Step(ctx, "never", func(context.Context) (string, error) {
			w.t.Error("a step ran after cancellation")
			return "", nil
		})
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "canceled-late-1", struct{}{})
	w.awaitClosed("the step to start", step.started)
	if err := worker.client.Cancel(context.Background(), "canceled-late-1"); err != nil {
		w.t.Fatalf("Cancel: %v", err)
	}
	time.Sleep(w.ttl / 2)
	step.release()
	w.awaitStatus("canceled-late-1", storage.StatusCanceled)
	w.expectJournal("canceled-late-1", storage.EventStepCompleted)
}

func nothingStartsOnceCancelHasReturned(opts ...sdk.StepOption) func(w *world) {
	return func(w *world) {
		step := w.blockingStep()
		effects := &sideEffects{}
		wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
			if _, err := sdk.Step(ctx, "reserve", step.runIgnoringCancellation); err != nil {
				return "", err
			}
			return sdk.Step(ctx, "charge", func(context.Context) (string, error) {
				effects.happen("charge")
				return "charged", nil
			}, opts...)
		})
		worker := w.worker("only")
		sdk.Register(worker.engine, wf)
		worker.start()
		startAs(w, wf, "order-1", struct{}{})
		w.awaitClosed("the step to start", step.started)
		worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
		if err := worker.client.Cancel(context.Background(), "order-1"); err != nil {
			w.t.Fatalf("Cancel: %v", err)
		}
		step.release()
		w.awaitStatus("order-1", storage.StatusCanceled)
		w.expectJournal("order-1", storage.EventStepCompleted)
		if effects.count("charge") != 0 {
			w.t.Fatal("a step started after Cancel had returned")
		}
	}
}

func stepTimeoutIsAnOutcome(w *world) {
	step := w.blockingStep()
	wf := sdk.NewWorkflow("timed-out", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "slow", step.run, sdk.WithStepTimeout(w.ttl/2))
	})
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "timed-out-1", struct{}{})
	w.awaitStatus("timed-out-1", storage.StatusFailed)
	journal := w.expectJournal("timed-out-1", storage.EventStepFailed)
	if journal[0].Error != context.DeadlineExceeded.Error() {
		w.t.Fatalf("expected the timeout to be recorded, got %q", journal[0].Error)
	}
}
