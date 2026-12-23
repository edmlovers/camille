package chaostest

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func liveWorkerKeepsLeaseAfterOutage(w *world) {
	step := w.blockingStep()
	wf := sdk.NewWorkflow("live", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", step.run)
	})
	live, idle := w.worker("live"), w.worker("idle")
	sdk.Register(live.engine, wf)
	live.start()
	startAs(w, wf, "live-1", struct{}{})
	w.awaitClosed("the step to start", step.started)
	sdk.Register(idle.engine, wf)
	idle.start()
	time.Sleep(2 * w.ttl)

	outages := []*storagetest.Fault{live.faults.StartOutage(), idle.faults.StartOutage()}
	time.Sleep(3 * w.ttl)
	if exec := w.execution("live-1"); exec.LeaseExpiresAt.After(time.Now()) {
		w.t.Fatal("expected the lease to look expired during the outage")
	}
	for _, outage := range outages {
		outage.Release()
	}
	time.Sleep(3 * w.ttl)
	step.release()
	exec := w.awaitStatus("live-1", storage.StatusCompleted)
	if exec.LeaseToken != 1 || step.calls.Load() != 1 {
		w.t.Fatalf("a live worker lost its execution: token %d after %d step runs", exec.LeaseToken, step.calls.Load())
	}
}

func liveWorkerKeepsLeaseWhileOnlyReadsSucceed(emptyCallsSucceed bool) func(w *world) {
	return func(w *world) {
		step := w.blockingStep()
		wf := sdk.NewWorkflow("live", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "work", step.run)
		})
		stopWrites := func(observer *worker) *storagetest.Fault {
			if emptyCallsSucceed {
				return observer.faults.Fail(storagetest.Target{Method: storagetest.MethodProbe})
			}
			return observer.faults.StartWriteOutage()
		}
		live, idle, late := w.worker("live"), w.worker("idle"), w.worker("late")
		sdk.Register(live.engine, wf)
		live.start()
		startAs(w, wf, "live-1", struct{}{})
		w.awaitClosed("the step to start", step.started)
		sdk.Register(idle.engine, wf)
		sdk.Register(late.engine, wf)
		idle.start()
		time.Sleep(2 * w.ttl)

		liveOutage := live.faults.StartWriteOutage()
		observerOutages := []*storagetest.Fault{stopWrites(idle), stopWrites(late)}
		time.Sleep(w.ttl)
		late.start()
		time.Sleep(2 * w.ttl)
		if exec := w.execution("live-1"); exec.LeaseToken != 1 || exec.Status != storage.StatusRunning || exec.LeaseExpiresAt.After(time.Now()) {
			w.t.Fatalf("expected an expired lease that nobody recovered during the outage, got %s token %d", exec.Status, exec.LeaseToken)
		}
		for _, outage := range observerOutages {
			outage.Release()
		}
		time.Sleep(w.ttl / 2)
		liveOutage.Release()

		time.Sleep(3 * w.ttl)
		step.release()
		exec := w.awaitStatus("live-1", storage.StatusCompleted)
		if exec.LeaseToken != 1 || step.calls.Load() != 1 {
			w.t.Fatalf("a live worker lost its execution: token %d after %d step runs", exec.LeaseToken, step.calls.Load())
		}
	}
}

func (w *world) claimAsCrashedWorker(workflow string) {
	w.t.Helper()
	claimed, err := w.store.ClaimExecutions(context.Background(), "crashed", storage.DefaultQueue, []string{workflow}, w.ttl, 1)
	if err != nil || len(claimed) != 1 {
		w.t.Fatalf("crashed worker claim: got %d err=%v", len(claimed), err)
	}
}

func crashedWorkerIsRecoveredDespiteErrors(w *world) {
	var calls atomic.Int32
	wf := w.oneStep("crashed", &calls)
	startAs(w, wf, "crashed-1", struct{}{})
	w.claimAsCrashedWorker(wf.Name())

	survivor := w.worker("survivor")
	survivor.faults.StartChaos(storagetest.Chaos{Seed: 7, ErrorRate: 0.2})
	sdk.Register(survivor.engine, wf)
	survivor.start()
	began := time.Now()
	w.awaitStatus("crashed-1", storage.StatusCompleted)
	if elapsed := time.Since(began); elapsed > 4*w.ttl+w.allowance {
		w.t.Fatalf("isolated errors held back recovery for %s", elapsed)
	}
}

func droppedClaimResponsesCostNoAttempt(w *world) {
	active := w.blockingStep()
	activeWF := sdk.NewWorkflow("active", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", active.run)
	})
	var calls atomic.Int32
	wf := w.oneStep("orphaned", &calls)
	worker := w.worker("only")
	sdk.Register(worker.engine, activeWF)
	sdk.Register(worker.engine, wf)
	worker.start()
	startAs(w, activeWF, "active-1", struct{}{})
	w.awaitClosed("the active step to start", active.started)

	began := time.Now()
	const rounds = 6
	for round := range rounds {
		drop := worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodClaimExecutions})
		id := fmt.Sprint("orphaned-", round)
		startAs(w, wf, id, struct{}{}, sdk.WithMaxAttempts(1))
		if exec := w.awaitStatus(id, storage.StatusCompleted); exec.LeaseToken != 1 || exec.Attempt != 0 {
			w.t.Fatalf("expected %s to finish under its orphaned claim, got token %d attempt %d", id, exec.LeaseToken, exec.Attempt)
		}
		drop.Release()
	}
	if elapsed := time.Since(began); elapsed > w.ttl+w.allowance {
		w.t.Fatalf("orphaned claims waited %s for their leases to expire", elapsed)
	}
	active.release()
	if exec := w.awaitStatus("active-1", storage.StatusCompleted); exec.LeaseToken != 1 || active.calls.Load() != 1 || calls.Load() != rounds {
		w.t.Fatalf("expected each step once under its first lease, got token %d, %d active and %d orphaned calls", exec.LeaseToken, active.calls.Load(), calls.Load())
	}
}

func droppedClaimDuringShutdownIsReleased(w *world) {
	var calls atomic.Int32
	wf := w.oneStep("orphaned", &calls)
	worker := w.worker("leaving")
	sdk.Register(worker.engine, wf)
	startAs(w, wf, "leaving-1", struct{}{})
	held := worker.faults.Hold(storagetest.Target{Method: storagetest.MethodClaimExecutions, Times: 1})
	worker.faults.DropResponse(storagetest.Target{Method: storagetest.MethodClaimExecutions, Times: 1})
	worker.start()
	w.awaitInjected(held, storagetest.MethodClaimExecutions, "", 1)
	worker.cancel()
	held.Release()
	w.awaitClosed("the worker to stop", worker.done)
	w.expectHandedOver("leaving-1", 0)
	if calls.Load() != 0 {
		w.t.Fatal("a step started during shutdown")
	}
}

type contestedStep struct {
	blockingStep *blockingStep
	calls        atomic.Int32
}

func (w *world) contested(name string) (*contestedStep, func(owner string) sdk.WorkflowDef[struct{}, string]) {
	contested := &contestedStep{blockingStep: w.blockingStep()}
	return contested, func(owner string) sdk.WorkflowDef[struct{}, string] {
		return sdk.NewWorkflow(name, func(ctx *sdk.Context, _ struct{}) (string, error) {
			result, err := sdk.Step(ctx, "work", func(stepCtx context.Context) (string, error) {
				contested.calls.Add(1)
				if owner == "superseded" && ctx.ExecutionID() == "contested-1" {
					_, err := contested.blockingStep.runIgnoringCancellation(stepCtx)
					return owner, err
				}
				return owner, nil
			})
			if err != nil {
				return "", err
			}
			sdk.Sleep(ctx, w.ttl/10)
			return result, nil
		})
	}
}

func (w *world) expectSuperseded(superseded, successor *worker, contested *contestedStep, define func(string) sdk.WorkflowDef[struct{}, string], heal func()) {
	w.t.Helper()
	exec := w.awaitStatus("contested-1", storage.StatusCompleted)
	journal := w.journal("contested-1")
	contested.blockingStep.release()
	time.Sleep(w.ttl / 2)
	heal()
	time.Sleep(w.ttl)

	after := w.execution("contested-1")
	if string(after.Output) != `"successor"` || after.Version != exec.Version || after.LeaseToken != exec.LeaseToken || len(w.journal("contested-1")) != len(journal) {
		w.t.Fatalf("the superseded worker changed the execution: before %+v, after %+v", exec, after)
	}
	if contested.calls.Load() != 2 {
		w.t.Fatalf("expected the step to run on both workers, got %d runs", contested.calls.Load())
	}
	successor.shutdown()
	startAs(w, define(""), "after-1", struct{}{})
	if exec := w.awaitStatus("after-1", storage.StatusCompleted); string(exec.Output) != `"superseded"` {
		w.t.Fatalf("expected the superseded worker to keep working, got %s", exec.Output)
	}
}

func partitionedWorkerRecordsNothing(w *world) {
	contested, define := w.contested("partitioned")
	superseded := w.worker("superseded", func(cfg *engine.Config) { cfg.MaxConcurrency = 1 })
	successor := w.worker("successor")
	sdk.Register(superseded.engine, define("superseded"))
	sdk.Register(successor.engine, define("successor"))
	superseded.start()
	startAs(w, define(""), "contested-1", struct{}{})
	w.awaitClosed("the step to start", contested.blockingStep.started)
	partition := superseded.faults.StartOutage()
	successor.start()
	w.expectSuperseded(superseded, successor, contested, define, partition.Release)
}

func skewedClocksFenceSupersededWorker(w *world) {
	contested, define := w.contested("skewed")
	superseded := w.worker("superseded", func(cfg *engine.Config) { cfg.MaxConcurrency = 1 })
	successor := w.worker("successor", func(cfg *engine.Config) { cfg.Clock = skewedClock{offset: 10 * w.ttl} })
	sdk.Register(superseded.engine, define("superseded"))
	sdk.Register(successor.engine, define("successor"))
	superseded.start()
	startAs(w, define(""), "contested-1", struct{}{})
	w.awaitClosed("the step to start", contested.blockingStep.started)
	successor.start()
	w.expectSuperseded(superseded, successor, contested, define, func() {})
}

func mixedVersionsCompleteOnNewWorker(w *world) {
	changed := func(second string) sdk.WorkflowDef[struct{}, string] {
		return sdk.NewWorkflow("changed", func(ctx *sdk.Context, _ struct{}) (string, error) {
			for _, key := range []string{"same", second} {
				if _, err := sdk.Step(ctx, key, func(context.Context) (string, error) { return key, nil }); err != nil {
					return "", err
				}
			}
			sdk.Sleep(ctx, w.ttl)
			return second, nil
		})
	}
	added := sdk.NewWorkflow("added", func(*sdk.Context, struct{}) (string, error) { return "added", nil })

	first := w.worker("new-first")
	sdk.Register(first.engine, changed("new-step"))
	first.start()
	startAs(w, changed(""), "changed-1", struct{}{})
	w.awaitStatus("changed-1", storage.StatusWaiting)
	first.shutdown()

	old := w.worker("old", func(cfg *engine.Config) { cfg.PollInterval = w.ttl * 7 / 4 })
	sdk.Register(old.engine, changed("old-step"))
	old.start()
	w.await("the old worker to release the changed execution", func() bool {
		exec := w.execution("changed-1")
		return exec.Status == storage.StatusPending && exec.Attempt == 1 && exec.WakeupAt != nil
	})

	replacement := w.worker("new")
	sdk.Register(replacement.engine, changed("new-step"))
	sdk.Register(replacement.engine, added)
	startAs(w, added, "added-1", struct{}{})
	replacement.start()
	for id, output := range map[string]string{"changed-1": `"new-step"`, "added-1": `"added"`} {
		if exec := w.awaitStatus(id, storage.StatusCompleted); string(exec.Output) != output {
			w.t.Fatalf("%s: expected %s, got %s", id, output, exec.Output)
		}
	}
}

func genuineMismatchFailsWithDiff(w *world) {
	recorded := sdk.NewWorkflow("mismatched", func(ctx *sdk.Context, _ struct{}) (string, error) {
		if _, err := sdk.Step(ctx, "recorded", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		return sdk.WaitForEvent[string](ctx, "go")
	})
	author := w.worker("author")
	sdk.Register(author.engine, recorded)
	author.start()
	startAs(w, recorded, "mismatched-1", struct{}{}, sdk.WithMaxAttempts(3))
	w.awaitStatus("mismatched-1", storage.StatusWaiting)
	author.shutdown()

	broken := sdk.NewWorkflow("mismatched", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "renamed", func(context.Context) (string, error) {
			w.t.Error("a step ran against a mismatched journal")
			return "", nil
		})
	})
	for _, name := range []string{"one", "two"} {
		worker := w.worker(name)
		sdk.Register(worker.engine, broken)
		worker.start()
	}
	if err := sdk.Signal(context.Background(), author.client, "mismatched-1", "sig", "go", "now"); err != nil {
		w.t.Fatalf("Signal: %v", err)
	}
	exec := w.awaitStatus("mismatched-1", storage.StatusFailed)
	if exec.Attempt != 3 || !strings.Contains(exec.Error, `"recorded"`) || !strings.Contains(exec.Error, `"renamed"`) {
		w.t.Fatalf("expected the diff after 3 attempts, got attempt %d error %q", exec.Attempt, exec.Error)
	}
}

func twoSteps(name string, first func(context.Context) (string, error)) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow(name, func(ctx *sdk.Context, _ struct{}) (string, error) {
		result, err := sdk.Step(ctx, "first", first)
		if err != nil {
			return "", err
		}
		return sdk.Step(ctx, "second", func(context.Context) (string, error) { return result + "+second", nil })
	})
}

func (w *world) expectHandedOver(execID string, wantAttempt int, recorded ...storage.EventType) {
	w.t.Helper()
	exec := w.execution(execID)
	if exec.Status != storage.StatusPending || exec.Attempt != wantAttempt || exec.LeaseToken != 1 {
		w.t.Fatalf("expected a pending execution with attempt %d, got %s attempt %d token %d", wantAttempt, exec.Status, exec.Attempt, exec.LeaseToken)
	}
	w.expectJournal(execID, recorded...)
}

func shutdownWritesPendingCheckpoint(w *world) {
	step := w.blockingStep()
	wf := twoSteps("pending-checkpoint", step.run)
	leaving := w.worker("leaving", func(cfg *engine.Config) { cfg.ShutdownGracePeriod = 10 * w.ttl })
	sdk.Register(leaving.engine, wf)
	leaving.start()
	startAs(w, wf, "leaving-1", struct{}{})
	w.awaitClosed("the step to start", step.started)

	outage := leaving.faults.StartOutage()
	step.release()
	w.awaitInjected(outage, storagetest.MethodCommitTurn, "leaving-1", 1)
	leaving.cancel()
	time.Sleep(2 * w.ttl)
	select {
	case <-leaving.done:
		w.t.Fatal("the worker stopped with a pending checkpoint")
	default:
	}
	outage.Release()
	w.awaitClosed("the worker to stop", leaving.done)
	w.expectHandedOver("leaving-1", 0, storage.EventStepCompleted)

	successor := w.worker("successor")
	sdk.Register(successor.engine, wf)
	successor.start()
	if exec := w.awaitStatus("leaving-1", storage.StatusCompleted); string(exec.Output) != `"finished+second"` || step.calls.Load() != 1 {
		w.t.Fatalf("expected the kept result, got %s after %d step runs", exec.Output, step.calls.Load())
	}
}

func shutdownPastGraceReleasesCanceledStep(w *world) {
	step := w.blockingStep()
	wf := twoSteps("canceled-by-shutdown", step.run)
	leaving := w.worker("leaving")
	sdk.Register(leaving.engine, wf)
	leaving.start()
	startAs(w, wf, "leaving-1", struct{}{})
	w.awaitClosed("the step to start", step.started)

	leaving.faults.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 2})
	leaving.shutdown()
	w.expectHandedOver("leaving-1", 0)

	step.release()
	successor := w.worker("successor")
	sdk.Register(successor.engine, wf)
	successor.start()
	if exec := w.awaitStatus("leaving-1", storage.StatusCompleted); string(exec.Output) != `"finished+second"` {
		w.t.Fatalf("unexpected output %s", exec.Output)
	}
}

func shutdownAbandonsStepIgnoringCancellation(w *world) {
	step := w.blockingStep()
	wf := twoSteps("stubborn", step.runIgnoringCancellation)
	leaving := w.worker("leaving")
	sdk.Register(leaving.engine, wf)
	leaving.start()
	startAs(w, wf, "leaving-1", struct{}{})
	w.awaitClosed("the step to start", step.started)

	began := time.Now()
	leaving.shutdown()
	if elapsed := time.Since(began); elapsed > 2*w.ttl+w.allowance {
		w.t.Fatalf("a step ignoring cancellation held up shutdown for %s", elapsed)
	}
	if exec := w.execution("leaving-1"); exec.Status != storage.StatusRunning {
		w.t.Fatalf("the execution was given up while its step was still running: %s", exec.Status)
	}
	step.release()
	time.Sleep(w.ttl / 10)
	w.expectJournal("leaving-1")

	successor := w.worker("successor")
	sdk.Register(successor.engine, wf)
	successor.start()
	if exec := w.awaitStatus("leaving-1", storage.StatusCompleted); exec.LeaseToken != 2 {
		w.t.Fatalf("expected recovery by the successor, got token %d", exec.LeaseToken)
	}
}

func seededChaos(t *testing.T, backend Backend, seed uint64) {
	backend.run(t, fmt.Sprintf("SeededChaos/%d", seed), func(w *world) {
		wf := sdk.NewWorkflow("chaotic", func(ctx *sdk.Context, id int) (int, error) {
			total := 0
			for i := range 3 {
				value, err := sdk.Step(ctx, fmt.Sprint("step-", i), func(stepCtx context.Context) (int, error) {
					select {
					case <-time.After(w.ttl / 20):
						return id * (i + 1), nil
					case <-stepCtx.Done():
						return 0, stepCtx.Err()
					}
				})
				if err != nil {
					return 0, err
				}
				total += value
				sdk.Sleep(ctx, w.ttl/20)
			}
			bonus, err := sdk.WaitForEvent[int](ctx, "bonus")
			return total + bonus, err
		})
		var workers []*worker
		for i := range 3 {
			worker := w.worker(fmt.Sprint("worker-", i))
			worker.faults.StartChaos(storagetest.Chaos{
				Seed: seed + uint64(i)*1000, ErrorRate: 0.15, DropRate: 0.1, DelayRate: 0.2, MaxDelay: w.ttl / 10,
			})
			sdk.Register(worker.engine, wf)
			workers = append(workers, worker.start())
		}
		const executions = 12
		for id := range executions {
			execID := fmt.Sprint("chaotic-", id)
			w.await("the start to be accepted", func() bool {
				_, err := sdk.Start(context.Background(), workers[0].client, wf, id, sdk.WithExecutionID(execID))
				return err == nil
			})
			w.await("the signal to be accepted", func() bool {
				return sdk.Signal(context.Background(), workers[1].client, execID, "bonus-"+execID, "bonus", 100) == nil
			})
			if id == executions/2 {
				workers[2].faults.StartOutage()
			}
		}
		for id := range executions {
			execID := fmt.Sprint("chaotic-", id)
			exec := w.awaitStatus(execID, storage.StatusCompleted)
			if want := fmt.Sprint(6*id + 100); string(exec.Output) != want {
				w.t.Fatalf("%s: expected %s, got %s", execID, want, exec.Output)
			}
			step := []storage.EventType{storage.EventStepCompleted, storage.EventSleepScheduled, storage.EventSleepCompleted}
			want := append(append(append([]storage.EventType{}, step...), step...), step...)
			journal := w.expectJournal(execID, append(want, storage.EventWaitSignal, storage.EventSignalReceived)...)
			for i, ev := range journal {
				if ev.Seq != int64(i+1) {
					w.t.Fatalf("%s: journal gap at %d: %+v", execID, i, ev)
				}
			}
		}
	})
}
