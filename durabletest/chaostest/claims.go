package chaostest

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

type lateReleases struct {
	storage.Store
	proceed <-chan struct{}
	late    atomic.Bool
}

func (s *lateReleases) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	result, err := s.Store.CommitTurn(ctx, req)
	if err == nil && !req.KeepLease && s.late.CompareAndSwap(false, true) {
		<-s.proceed
	}
	return result, err
}

func signalFirstTurnEnd(ended chan<- struct{}) func(*engine.Config) {
	var once sync.Once
	return func(cfg *engine.Config) {
		cfg.Hooks.OnTurnEnd = func(engine.TurnEnd) { once.Do(func() { close(ended) }) }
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
		ended, proceed := make(chan struct{}), make(chan struct{})
		proceedOnce := sync.OnceFunc(func() { close(proceed) })
		w.t.Cleanup(proceedOnce)
		late := *w
		late.connect = func(clock storage.Clock) storage.Store {
			return &lateReleases{Store: w.connect(clock), proceed: proceed}
		}
		worker := late.worker("only", signalFirstTurnEnd(ended))
		sdk.Register(worker.engine, wf)
		worker.start()
		startAs(w, wf, "approved-1", struct{}{})
		w.awaitStatus("approved-1", storage.StatusWaiting)
		if err := sdk.Signal(context.Background(), w.client(), "approved-1", "sig-1", "approval", "alice"); err != nil {
			w.t.Fatalf("Signal: %v", err)
		}
		w.awaitClosed("the step to start under the second claim", charge.started)

		proceedOnce()
		w.awaitClosed("the first turn to end", ended)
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
	ended := make(chan struct{})
	worker := w.worker("only", signalFirstTurnEnd(ended))
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "superseded-1", struct{}{})
	w.awaitClosed("the first run to start", first.started)
	if recovered, err := w.connect(skewedClock{offset: 2 * w.ttl}).RecoverExpired(context.Background(), storage.DefaultQueue, 1); len(recovered) != 1 || err != nil {
		w.t.Fatalf("RecoverExpired: recovered %+v err=%v", recovered, err)
	}
	w.awaitClosed("the same worker to claim again", second.started)

	first.release()
	w.awaitClosed("the superseded turn to end", ended)
	w.looksUpUnansweredClaims(worker)
	second.release()
	if exec := w.awaitStatus("superseded-1", storage.StatusCompleted); exec.LeaseToken != 2 || runs.Load() != 2 {
		w.t.Fatalf("expected one run per claim, got %d and token %d", runs.Load(), exec.LeaseToken)
	}
}

type lateClaims struct {
	storage.Store
	delay time.Duration
	lost  bool
	late  atomic.Bool
}

func (s *lateClaims) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	claimed, err := s.Store.ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
	if len(claimed) == 0 || !s.late.CompareAndSwap(false, true) {
		return claimed, err
	}
	time.Sleep(s.delay)
	if s.lost {
		return nil, storagetest.ErrInjected
	}
	return claimed, err
}

func lateClaimKeepsItsLease(lost bool) func(w *world) {
	return func(w *world) {
		var runs atomic.Int32
		wf := sdk.NewWorkflow("late", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "charge", func(context.Context) (string, error) {
				runs.Add(1)
				time.Sleep(w.ttl)
				return "charged", nil
			})
		})
		other := w.worker("other").start()
		time.Sleep(w.ttl + w.ttl/2)
		slow := *w
		slow.connect = func(clock storage.Clock) storage.Store {
			return &lateClaims{Store: w.connect(clock), delay: 3 * w.ttl / 4, lost: lost}
		}
		worker := slow.worker("slow")
		sdk.Register(worker.engine, wf)
		startAs(w, wf, "late-1", struct{}{})
		worker.start()
		w.await("the slow claim", func() bool { return w.execution("late-1").LeaseToken == 1 })
		sdk.Register(other.engine, wf)
		if exec := w.awaitStatus("late-1", storage.StatusCompleted); exec.LeaseToken != 1 || runs.Load() != 1 {
			w.t.Fatalf("expected one run under the first claim, got %d and token %d", runs.Load(), exec.LeaseToken)
		}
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
