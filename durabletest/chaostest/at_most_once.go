package chaostest

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

type sideEffects struct {
	mu   sync.Mutex
	runs map[string]int
}

func (s *sideEffects) happen(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs == nil {
		s.runs = make(map[string]int)
	}
	s.runs[key]++
	return s.runs[key]
}

func (s *sideEffects) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs[key]
}

const handledUnknown = "outcome unknown"

func payment(effects *sideEffects, charge func(context.Context) (string, error)) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("payment", func(ctx *sdk.Context, _ struct{}) (string, error) {
		result, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (string, error) {
			effects.happen(ctx.ExecutionID())
			return charge(stepCtx)
		}, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 5}))
		if errors.Is(err, sdk.ErrOutcomeUnknown) {
			return handledUnknown, nil
		}
		return result, err
	})
}

func paid(context.Context) (string, error) { return "paid", nil }

func crash(context.Context) (string, error) {
	runtime.Goexit()
	return "", nil
}

func (w *world) expectPayment(execID string, effects *sideEffects, wantRuns int, output string, events ...storage.EventType) {
	w.t.Helper()
	exec := w.awaitStatus(execID, storage.StatusCompleted)
	if string(exec.Output) != fmt.Sprintf("%q", output) || effects.count(execID) != wantRuns {
		w.t.Fatalf("%s: expected %q after %d side effects, got %s after %d", execID, output, wantRuns, exec.Output, effects.count(execID))
	}
	w.expectJournal(execID, events...)
}

func atMostOnceWaitsForAcknowledgedStart(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, paid)
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	drop := worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
	reject := worker.faults.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: 1})
	worker.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitInjected(drop, storagetest.MethodCommitTurn, "payment-1", 1)
	w.awaitInjected(reject, storagetest.MethodCommitTurn, "payment-1", 2)
	time.Sleep(2 * w.ttl)
	w.expectJournal("payment-1", storage.EventStepStarted)
	if effects.count("payment-1") != 0 {
		w.t.Fatal("the step ran before the store acknowledged its start")
	}
	reject.Release()
	w.expectPayment("payment-1", effects, 1, "paid", storage.EventStepStarted, storage.EventStepCompleted)
}

func atMostOnceNeverRunsWithoutStart(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, paid)
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.faults.FailWith(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1}, fmt.Errorf("%w: rejected", storage.ErrPermanent))
	worker.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitStatus("payment-1", storage.StatusFailed)
	w.expectJournal("payment-1")
	if effects.count("payment-1") != 0 {
		w.t.Fatal("the step ran although its start was rejected")
	}
}

func atMostOnceSurvivesDroppedResponses(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, paid)
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	for commit := range 3 {
		worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: 2 * commit, Times: 1})
	}
	worker.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.expectPayment("payment-1", effects, 1, "paid", storage.EventStepStarted, storage.EventStepCompleted)
}

func atMostOnceKeepsOutcomeThroughOutage(w *world) {
	effects := &sideEffects{}
	step := w.blockingStep()
	wf := payment(effects, step.run)
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitClosed("the step to start", step.started)
	outage := worker.faults.StartOutage()
	step.release()
	time.Sleep(3 * w.ttl)
	outage.Release()
	w.expectPayment("payment-1", effects, 1, "finished", storage.EventStepStarted, storage.EventStepCompleted)
}

func atMostOnceIsUnknownAfterCrash(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, crash)
	crashing, survivor := w.worker("crashing"), w.worker("survivor")
	sdk.Register(crashing.engine, wf)
	crashing.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.await("the side effect", func() bool { return effects.count("payment-1") == 1 })
	crashing.shutdown()
	survivor.faults.StartChaos(storagetest.Chaos{Seed: 11, ErrorRate: 0.2, DropRate: 0.2})
	sdk.Register(survivor.engine, wf)
	survivor.start()
	w.expectPayment("payment-1", effects, 1, handledUnknown, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
}

func atMostOnceIsUnknownWhenPartitioned(w *world) {
	effects := &sideEffects{}
	step := w.blockingStep()
	wf := payment(effects, step.runIgnoringCancellation)
	partitioned, successor := w.worker("partitioned"), w.worker("successor")
	sdk.Register(partitioned.engine, wf)
	sdk.Register(successor.engine, wf)
	partitioned.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitClosed("the step to start", step.started)
	partition := partitioned.faults.StartOutage()
	successor.start()
	events := []storage.EventType{storage.EventStepStarted, storage.EventStepOutcomeUnknown}
	w.expectPayment("payment-1", effects, 1, handledUnknown, events...)

	step.release()
	partition.Release()
	time.Sleep(2 * w.ttl)
	w.expectPayment("payment-1", effects, 1, handledUnknown, events...)
}

type stalledStart struct {
	engine.NopHooks
	reached chan struct{}
	resume  chan struct{}
}

func (h *stalledStart) OnStepStart(context.Context, string, string, int) {
	close(h.reached)
	<-h.resume
}

func atMostOnceMayRunLateButNeverTwice(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, paid)
	stall := &stalledStart{reached: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(stall.resume) })
	w.t.Cleanup(resume)
	stalled := w.worker("stalled", func(cfg *engine.Config) { cfg.Hooks = stall })
	successor := w.worker("successor")
	sdk.Register(stalled.engine, wf)
	sdk.Register(successor.engine, wf)
	stalled.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitClosed("the start to be acknowledged", stall.reached)
	partition := stalled.faults.StartOutage()
	successor.start()
	events := []storage.EventType{storage.EventStepStarted, storage.EventStepOutcomeUnknown}
	w.expectPayment("payment-1", effects, 0, handledUnknown, events...)

	resume()
	partition.Release()
	time.Sleep(2 * w.ttl)
	w.expectPayment("payment-1", effects, 1, handledUnknown, events...)
}

func atMostOnceIsUnknownAfterShutdown(w *world) {
	for name, stubborn := range map[string]bool{"honoured": false, "ignored": true} {
		effects := &sideEffects{}
		step := w.blockingStep()
		charge := step.run
		if stubborn {
			charge = step.runIgnoringCancellation
		}
		wf := payment(effects, charge)
		execID := "payment-" + name
		leaving := w.worker("leaving-" + name)
		sdk.Register(leaving.engine, wf)
		leaving.start()
		startAs(w, wf, execID, struct{}{})
		w.awaitClosed("the step to start", step.started)
		leaving.shutdown()
		step.release()

		successor := w.worker("successor-" + name)
		sdk.Register(successor.engine, wf)
		successor.start()
		w.expectPayment(execID, effects, 1, handledUnknown, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
		successor.shutdown()
	}
}

func atMostOnceDoesNotRunWhenShutdownInterruptsItsStart(w *world) {
	effects := &sideEffects{}
	wf := payment(effects, paid)
	leaving := w.worker("leaving")
	sdk.Register(leaving.engine, wf)
	held := leaving.faults.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn})
	leaving.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitInjected(held, storagetest.MethodCommitTurn, "payment-1", 1)
	leaving.cancel()
	time.Sleep(w.ttl + w.ttl/10)
	held.Release()
	w.awaitClosed("the worker to stop", leaving.done)
	w.expectPayment("payment-1", effects, 0, handledUnknown, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
}

func atMostOnceIsRepeatedOnlyWithConfirmation(w *world) {
	effects := &sideEffects{}
	step := w.blockingStep()
	wf := payment(effects, step.run)
	worker := w.worker("only")
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, wf, "payment-1", struct{}{})
	w.awaitClosed("the step to start", step.started)
	if err := worker.client.Cancel(context.Background(), "payment-1"); err != nil {
		w.t.Fatalf("Cancel: %v", err)
	}
	w.awaitStatus("payment-1", storage.StatusCanceled)
	w.expectJournal("payment-1", storage.EventStepStarted, storage.EventStepOutcomeUnknown)
	step.release()
	var unconfirmed *sdk.RepeatNotConfirmedError
	if err := worker.client.Retry(context.Background(), "payment-1"); !errors.As(err, &unconfirmed) {
		w.t.Fatalf("expected the retry to need confirmation, got %v", err)
	}
	w.expectJournal("payment-1", storage.EventStepStarted, storage.EventStepOutcomeUnknown)
	worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution, Times: 2})
	if err := worker.client.Retry(context.Background(), "payment-1", sdk.WithConfirmedRepeat(unconfirmed.StartSeq)); err != nil {
		w.t.Fatalf("Retry: %v", err)
	}
	w.expectPayment("payment-1", effects, 2, "finished", storage.EventStepStarted, storage.EventStepOutcomeUnknown,
		storage.EventRetryMarker, storage.EventStepStarted, storage.EventStepCompleted)
}

func atMostOnceIsResolvedWhileItsWorkerIsStalled(w *world) {
	effects := &sideEffects{}
	step := w.blockingStep()
	stalled, successor := w.worker("stalled"), w.worker("successor")
	wf := payment(effects, func(ctx context.Context) (string, error) {
		_, _ = step.runIgnoringCancellation(ctx)
		return "charged late", nil
	})
	sdk.Register(stalled.engine, wf)
	stalled.start()
	startAs(w, wf, "payment-1", struct{}{}, sdk.WithMaxAttempts(1))
	w.awaitClosed("the step to start", step.started)
	partition := stalled.faults.StartOutage()
	sdk.Register(successor.engine, wf)
	successor.start()
	w.awaitStatus("payment-1", storage.StatusFailed)
	w.expectJournal("payment-1", storage.EventStepStarted)

	successor.faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution, Times: 2})
	if err := sdk.ResolveStep(context.Background(), successor.client, wf, "payment-1", 1, "charged"); err != nil {
		w.t.Fatalf("ResolveStep: %v", err)
	}
	events := []storage.EventType{storage.EventStepStarted, storage.EventRetryMarker, storage.EventStepResolved}
	w.expectPayment("payment-1", effects, 1, "charged", events...)
	step.release()
	partition.Release()
	time.Sleep(2 * w.ttl)
	w.expectPayment("payment-1", effects, 1, "charged", events...)
}

func (w *world) expectStartsCoverSideEffects(execID, stepKey string, effects *sideEffects) (unknown bool) {
	w.t.Helper()
	starts := 0
	for i, ev := range w.journal(execID) {
		if ev.Seq != int64(i+1) {
			w.t.Fatalf("%s: journal gap at %d: %+v", execID, i, ev)
		}
		if ev.StepKey != stepKey {
			continue
		}
		attempt := fmt.Sprintf("%s/%s/%d", execID, stepKey, ev.Attempt)
		runs := effects.count(attempt)
		switch ev.Type {
		case storage.EventStepStarted:
			starts++
			if ev.Attempt != starts || runs > 1 {
				w.t.Fatalf("%s: start %d has attempt %d and %d side effects", execID, starts, ev.Attempt, runs)
			}
		case storage.EventStepOutcomeUnknown:
			unknown = true
		default:
			if runs != 1 {
				w.t.Fatalf("%s: known outcome %s after %d side effects", attempt, ev.Type, runs)
			}
		}
	}
	if total := effects.count(execID + "/" + stepKey); total > starts {
		w.t.Fatalf("%s: %d side effects for %d recorded starts of %s", execID, total, starts, stepKey)
	}
	return unknown
}

func atMostOnceSeededChaos(t *testing.T, backend Backend, seed uint64) {
	backend.run(t, fmt.Sprintf("AtMostOnceSeededChaos/%d", seed), func(w *world) {
		effects := &sideEffects{}
		charges := []string{"charge-0", "charge-1", "charge-2"}
		wf := sdk.NewWorkflow("chaotic-payment", func(ctx *sdk.Context, id int) (string, error) {
			var results []string
			for i, key := range charges {
				result, err := sdk.Step(ctx, key, func(stepCtx context.Context) (string, error) {
					run := effects.happen(ctx.ExecutionID() + "/" + key)
					effects.happen(fmt.Sprintf("%s/%s/%d", ctx.ExecutionID(), key, run))
					select {
					case <-time.After(w.ttl / 20):
					case <-stepCtx.Done():
						return "", stepCtx.Err()
					}
					switch (id + i + run + int(seed)) % 6 {
					case 0:
						runtime.Goexit()
					case 1:
						return "", errors.New("busy")
					}
					return "paid", nil
				}, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: w.ttl / 20}))
				switch {
				case errors.Is(err, sdk.ErrOutcomeUnknown):
					result = "unknown"
				case err != nil:
					return "", err
				}
				results = append(results, result)
				sdk.Sleep(ctx, w.ttl/20)
			}
			return strings.Join(results, ","), nil
		})
		start := func(name string, chaosSeed uint64) *worker {
			worker := w.worker(name)
			worker.faults.StartChaos(storagetest.Chaos{
				Seed: chaosSeed, ErrorRate: 0.15, DropRate: 0.15, DelayRate: 0.2, MaxDelay: w.ttl / 10,
			})
			sdk.Register(worker.engine, wf)
			return worker.start()
		}
		first, second := start("first", seed), start("second", seed+1000)
		const executions = 12
		for id := range executions {
			startAs(w, wf, fmt.Sprint("payment-", id), id)
		}
		w.await("some side effects", func() bool {
			return effects.count("payment-0/charge-0")+effects.count("payment-1/charge-0") > 0
		})
		start("third", seed+2000)
		first.faults.StartOutage()
		second.shutdown()
		start("fourth", seed+3000)

		unknowns := 0
		for id := range executions {
			execID := fmt.Sprint("payment-", id)
			exec := w.awaitStatus(execID, storage.StatusCompleted)
			var unknownKeys []bool
			for _, key := range charges {
				unknown := w.expectStartsCoverSideEffects(execID, key, effects)
				unknownKeys = append(unknownKeys, unknown)
				if unknown {
					unknowns++
				}
			}
			for i, result := range strings.Split(strings.Trim(string(exec.Output), `"`), ",") {
				if (result == "unknown") != unknownKeys[i] {
					w.t.Fatalf("%s returned %s, but its journal says unknown=%v", execID, exec.Output, unknownKeys)
				}
			}
		}
		if unknowns == 0 {
			w.t.Fatal("the chaos never left an outcome unknown")
		}
	})
}
