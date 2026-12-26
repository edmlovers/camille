package engine_test

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
)

func hooksCalling(misbehave func()) engine.Hooks {
	return engine.Hooks{
		OnTurnStart:          func(engine.TurnStart) { misbehave() },
		OnTurnEnd:            func(engine.TurnEnd) { misbehave() },
		OnStepStart:          func(engine.StepStart) { misbehave() },
		OnStepEnd:            func(engine.StepEnd) { misbehave() },
		OnLeaseLost:          func(engine.LeaseLost) { misbehave() },
		OnLeasesRecovered:    func(engine.LeasesRecovered) { misbehave() },
		OnMismatch:           func(engine.Mismatch) { misbehave() },
		OnPoisonPill:         func(engine.PoisonPill) { misbehave() },
		OnOutcomeUnknown:     func(engine.OutcomeUnknown) { misbehave() },
		OnStorageUnavailable: func(engine.StorageUnavailable) { misbehave() },
		OnStorageRestored:    func(engine.StorageRestored) { misbehave() },
	}
}

func countedStep(name string, runs *atomic.Int64, opts ...sdk.StepOption) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow(name, func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", func(context.Context) (string, error) {
			runs.Add(1)
			return "done", nil
		}, opts...)
	})
}

func TestHooksThatNeverReturnNormallyDoNotAffectExecutions(t *testing.T) {
	for name, misbehave := range map[string]func(){
		"Panic":         func() { panic("bug in hook") },
		"GoroutineExit": runtime.Goexit,
	} {
		for kind, opts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cfg := quietConfig(storage.RealClock{})
					cfg.Hooks = hooksCalling(misbehave)
					eng := engine.NewEmbedded(memory.New(storage.RealClock{}), cfg)
					var runs atomic.Int64
					wf := countedStep("observed", &runs, opts...)
					sdk.Register(eng, wf)
					stop := startRun(t, eng)
					for _, id := range []string{"a", "b"} {
						handle := mustStart(t, eng, wf, id)
						time.Sleep(time.Second)
						if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted || exec.LeaseToken != 1 {
							t.Fatalf("expected %s to complete in one turn, got %+v", id, exec)
						}
					}
					stop()
					if totals := eng.Snapshot().Totals; runs.Load() != 2 || totals.HookFailures != 8 || totals.HookEventsDropped != 0 {
						t.Fatalf("expected 2 runs and 8 failed hook calls, got %d and %+v", runs.Load(), totals)
					}
				})
			})
		}
	}
}

func TestStuckHookDelaysNothingAndDropsOnlyWhatDoesNotFit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := quietConfig(storage.RealClock{})
		unblock := make(chan struct{})
		var delivered atomic.Int64
		cfg.Hooks = hooksCalling(func() {
			<-unblock
			delivered.Add(1)
		})
		eng := engine.NewEmbedded(memory.New(storage.RealClock{}), cfg)
		var runs atomic.Int64
		wf := countedStep("observed", &runs)
		sdk.Register(eng, wf)
		stop := startRun(t, eng)
		const executions = 500
		began := time.Now()
		for i := range executions {
			mustStart(t, eng, wf, fmt.Sprint("exec-", i))
		}
		synctest.Wait()
		if elapsed := time.Since(began); runs.Load() != executions || elapsed > time.Second {
			t.Fatalf("a stuck hook held back executions: %d of %d after %s", runs.Load(), executions, elapsed)
		}
		if dropped := eng.Snapshot().Totals.HookEventsDropped; dropped != 4*executions-engine.HookBufferSize-1 {
			t.Fatalf("expected only the overflow to be dropped, got %d", dropped)
		}

		stopping := time.Now()
		stop()
		if elapsed := time.Since(stopping); elapsed != time.Second {
			t.Fatalf("expected Run to give a stuck hook one second, it took %s", elapsed)
		}
		close(unblock)
		synctest.Wait()
		if dropped := eng.Snapshot().Totals.HookEventsDropped; delivered.Load() != 1 || dropped != 4*executions-1 {
			t.Fatalf("expected every event to be delivered or counted, got %d and %d", delivered.Load(), dropped)
		}
	})
}

func TestEventsAreDeliveredInOrderBeforeProcessOnceReturns(t *testing.T) {
	cfg := quietConfig(storage.RealClock{})
	var seen []string
	cfg.Hooks = engine.Hooks{
		OnTurnStart: func(ev engine.TurnStart) { seen = append(seen, "turn "+ev.Execution.ID+" "+ev.Execution.WorkflowName) },
		OnStepStart: func(ev engine.StepStart) { seen = append(seen, "step "+ev.StepKey) },
		OnStepEnd:   func(ev engine.StepEnd) { seen = append(seen, "step ended") },
		OnTurnEnd:   func(ev engine.TurnEnd) { seen = append(seen, "turn "+string(ev.Status)) },
	}
	eng := engine.NewEmbedded(memory.New(storage.RealClock{}), cfg)
	var runs atomic.Int64
	wf := countedStep("observed", &runs)
	sdk.Register(eng, wf)
	mustStart(t, eng, wf, "a")
	if _, err := eng.ProcessOnce(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	want := []string{"turn a observed", "step work", "step ended", "turn completed"}
	if len(seen) != len(want) {
		t.Fatalf("expected %v, got %v", want, seen)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, seen)
		}
	}
}
