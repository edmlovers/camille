package chaostest

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

type stalledTurnEnd struct {
	engine.NopHooks
	executionID string
	proceed     chan struct{}
	ended       chan struct{}
}

func stallFirstTurnEnd(executionID string) *stalledTurnEnd {
	return &stalledTurnEnd{executionID: executionID, proceed: make(chan struct{}), ended: make(chan struct{})}
}

func (h *stalledTurnEnd) OnTurnEnd(_ context.Context, exec storage.Execution, _ storage.ExecutionStatus, _ time.Duration, _ error) {
	if exec.ID == h.executionID && exec.LeaseToken == 1 {
		<-h.proceed
		close(h.ended)
	}
}

func (w *world) looksUpUnansweredClaims(worker *worker) {
	w.t.Helper()
	rejected := worker.faults.Fail(storagetest.Target{Method: storagetest.MethodClaimExecutions, Times: 1})
	w.awaitInjected(rejected, storagetest.MethodClaimExecutions, "", 1)
	var calls atomic.Int32
	later := w.oneStep("later", &calls)
	sdk.Register(worker.engine, later)
	startAs(w, later, "later-1", struct{}{})
	w.awaitStatus("later-1", storage.StatusCompleted)
}

func lateTurnEndKeepsNewerClaim(opts ...sdk.StepOption) func(w *world) {
	return func(w *world) {
		charge := w.blockingStep()
		wf := sdk.NewWorkflow("approved", func(ctx *sdk.Context, _ struct{}) (string, error) {
			if _, err := sdk.WaitForEvent[string](ctx, "approval"); err != nil {
				return "", err
			}
			return sdk.Step(ctx, "charge", charge.run, opts...)
		})
		firstTurn := stallFirstTurnEnd("approved-1")
		worker := w.worker("only", func(cfg *engine.Config) { cfg.Hooks = firstTurn })
		sdk.Register(worker.engine, wf)
		worker.start()
		startAs(w, wf, "approved-1", struct{}{})
		w.awaitStatus("approved-1", storage.StatusWaiting)
		if err := sdk.Signal(context.Background(), w.client(), "approved-1", "sig-1", "approval", "alice"); err != nil {
			w.t.Fatalf("Signal: %v", err)
		}
		w.awaitClosed("the step to start under the second claim", charge.started)

		close(firstTurn.proceed)
		w.awaitClosed("the first turn to end", firstTurn.ended)
		w.looksUpUnansweredClaims(worker)
		charge.release()
		if exec := w.awaitStatus("approved-1", storage.StatusCompleted); exec.LeaseToken != 2 || charge.calls.Load() != 1 {
			w.t.Fatalf("expected one charge under the second claim, got %d and token %d", charge.calls.Load(), exec.LeaseToken)
		}
	}
}

func supersededTurnKeepsNewerClaimOfItsWorker(w *world) {
	first, second := w.blockingStep(), w.blockingStep()
	var runs atomic.Int32
	wf := sdk.NewWorkflow("superseded", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "charge", func(stepCtx context.Context) (string, error) {
			if runs.Add(1) == 1 {
				return first.runIgnoringCancellation(stepCtx)
			}
			return second.run(stepCtx)
		})
	})
	firstTurn := stallFirstTurnEnd("superseded-1")
	worker := w.worker("only", func(cfg *engine.Config) { cfg.Hooks = firstTurn })
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "superseded-1", struct{}{})
	w.awaitClosed("the first run to start", first.started)
	if n, err := w.connect(skewedClock{offset: 2 * w.ttl}).RecoverExpired(context.Background(), storage.DefaultQueue, 1); n != 1 || err != nil {
		w.t.Fatalf("RecoverExpired: n=%d err=%v", n, err)
	}
	w.awaitClosed("the same worker to claim again", second.started)

	first.release()
	close(firstTurn.proceed)
	w.awaitClosed("the superseded turn to end", firstTurn.ended)
	w.looksUpUnansweredClaims(worker)
	second.release()
	if exec := w.awaitStatus("superseded-1", storage.StatusCompleted); exec.LeaseToken != 2 || runs.Load() != 2 {
		w.t.Fatalf("expected one run per claim, got %d and token %d", runs.Load(), exec.LeaseToken)
	}
}

func deferredStepWaitsForTheWorkflowToEnd(w *world) {
	charge := w.blockingStep()
	var releases atomic.Int32
	wf := sdk.NewWorkflow("deferring", func(ctx *sdk.Context, _ struct{}) (string, error) {
		defer func() {
			_, _ = sdk.Step(ctx, "release", func(context.Context) (int32, error) { return releases.Add(1), nil })
		}()
		if _, err := sdk.WaitForEvent[string](ctx, "approval"); err != nil {
			return "", err
		}
		return sdk.Step(ctx, "charge", charge.run)
	})
	leaving := w.worker("leaving", func(cfg *engine.Config) { cfg.ShutdownGracePeriod = w.ttl / 10 })
	sdk.Register(leaving.engine, wf)
	leaving.start()
	startAs(w, wf, "deferring-1", struct{}{})
	w.awaitStatus("deferring-1", storage.StatusWaiting)
	if err := sdk.Signal(context.Background(), w.client(), "deferring-1", "sig-1", "approval", "alice"); err != nil {
		w.t.Fatalf("Signal: %v", err)
	}
	w.awaitClosed("the charge to start", charge.started)
	leaving.shutdown()
	if exec := w.execution("deferring-1"); exec.Status != storage.StatusPending || releases.Load() != 0 {
		w.t.Fatalf("expected a release without cleanup, got %s after %d cleanups", exec.Status, releases.Load())
	}

	charge.release()
	successor := w.worker("successor")
	sdk.Register(successor.engine, wf)
	successor.start()
	w.awaitStatus("deferring-1", storage.StatusCompleted)
	w.expectJournal("deferring-1", storage.EventWaitSignal, storage.EventSignalReceived, storage.EventStepCompleted, storage.EventStepCompleted)
	if releases.Load() != 1 {
		w.t.Fatalf("the cleanup ran %d times", releases.Load())
	}
}
