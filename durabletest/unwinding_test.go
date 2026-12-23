package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type unwinding struct {
	h        *durabletest.Harness
	shutdown context.CancelFunc
}

func failedCharge(ctx *sdk.Context, charge func(context.Context) (float64, error), opts ...sdk.StepOption) {
	_, _ = sdk.Step(ctx, "charge", charge, opts...)
}

func unwindingCauses() map[string]struct {
	want    storage.ExecutionStatus
	trigger func(u unwinding, ctx *sdk.Context)
} {
	return map[string]struct {
		want    storage.ExecutionStatus
		trigger func(u unwinding, ctx *sdk.Context)
	}{
		"Sleep":  {storage.StatusWaiting, func(_ unwinding, ctx *sdk.Context) { sdk.Sleep(ctx, time.Minute) }},
		"Signal": {storage.StatusWaiting, func(_ unwinding, ctx *sdk.Context) { _, _ = sdk.WaitForEvent[string](ctx, "go") }},
		"RetryScheduled": {storage.StatusPending, func(_ unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(context.Context) (float64, error) { return 0, errors.New("busy") }, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Hour}))
		}},
		"LeaseLost": {storage.StatusPending, func(u unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(context.Context) (float64, error) {
				u.h.Clock.Advance(time.Minute)
				_, err := u.h.Store.RecoverExpired(context.Background(), storage.DefaultQueue, 1)
				return 1, err
			})
		}},
		"Shutdown": {storage.StatusPending, func(u unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(stepCtx context.Context) (float64, error) {
				u.shutdown()
				<-stepCtx.Done()
				return 0, stepCtx.Err()
			})
		}},
		"Cancellation": {storage.StatusCanceled, func(u unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(stepCtx context.Context) (float64, error) {
				if err := u.h.Client.Cancel(context.Background(), ctx.ExecutionID()); err != nil {
					return 0, err
				}
				<-stepCtx.Done()
				return 0, stepCtx.Err()
			})
		}},
		"Mismatch": {storage.StatusPending, func(_ unwinding, ctx *sdk.Context) { sdk.Version(ctx, "invalid", 2, 1) }},
		"UndecodableResult": {storage.StatusPending, func(_ unwinding, ctx *sdk.Context) {
			type receipt struct{ Total fmt.Stringer }
			_, _ = sdk.Step(ctx, "charge", func(context.Context) (receipt, error) { return receipt{Total: time.Second}, nil })
		}},
		"LostResult": {storage.StatusFailed, func(_ unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(context.Context) (float64, error) { return math.NaN(), nil })
		}},
		"LostAtMostOnceResult": {storage.StatusFailed, func(_ unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(context.Context) (float64, error) { return math.NaN(), nil }, sdk.WithAtMostOnce())
		}},
		"StepPanic": {storage.StatusFailed, func(_ unwinding, ctx *sdk.Context) {
			failedCharge(ctx, func(context.Context) (float64, error) { panic("bug in step") })
		}},
	}
}

func TestNothingRunsWhileTheEngineUnwindsTheWorkflow(t *testing.T) {
	cleanups := 0
	cleanup := func(ctx *sdk.Context, opts ...sdk.StepOption) {
		_, _ = sdk.Step(ctx, "cleanup", func(context.Context) (int, error) { cleanups++; return 1, nil }, opts...)
	}
	recovering := func(then func(ctx *sdk.Context)) func(ctx *sdk.Context, trigger func()) {
		return func(ctx *sdk.Context, trigger func()) {
			defer func() {
				if recover() != nil {
					then(ctx)
				}
			}()
			trigger()
		}
	}
	reactions := map[string]func(ctx *sdk.Context, trigger func()){
		"DeferredStep":           func(ctx *sdk.Context, trigger func()) { defer cleanup(ctx); trigger() },
		"DeferredAtMostOnceStep": func(ctx *sdk.Context, trigger func()) { defer cleanup(ctx, sdk.WithAtMostOnce()); trigger() },
		"DeferredSleep":          func(ctx *sdk.Context, trigger func()) { defer sdk.Sleep(ctx, 0); trigger() },
		"DeferredVersion":        func(ctx *sdk.Context, trigger func()) { defer sdk.Version(ctx, "cleanup", 1, 1); trigger() },
		"DeferredWait": func(ctx *sdk.Context, trigger func()) {
			defer func() { _, _ = sdk.WaitForEvent[string](ctx, "cleanup") }()
			trigger()
		},
		"RecoverAndReturn": recovering(func(*sdk.Context) {}),
		"RecoverAndPanic":  recovering(func(*sdk.Context) { panic("another panic") }),
		"RecoverAndStep":   recovering(func(ctx *sdk.Context) { cleanup(ctx) }),
		"RecoverTwice": func(ctx *sdk.Context, trigger func()) {
			recovering(func(ctx *sdk.Context) { recovering(func(*sdk.Context) {})(ctx, func() { cleanup(ctx) }) })(ctx, trigger)
		},
	}
	outcomeOf := func(t *testing.T, trigger func(unwinding, *sdk.Context), react func(*sdk.Context, func())) (storage.Execution, []storage.EventType) {
		h := durabletest.New(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		wf := sdk.NewWorkflow("unwound", func(wctx *sdk.Context, _ struct{}) (string, error) {
			react(wctx, func() { trigger(unwinding{h: h, shutdown: cancel}, wctx) })
			return "done", nil
		})
		durabletest.Register(h, wf)
		handle := durabletest.Start(h, wf, struct{}{}, sdk.WithExecutionID("unwound-1"))
		if n, err := h.Engine.ProcessOnce(ctx, 1); n != 1 || err != nil {
			t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
		}
		exec, err := handle.Get(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		journal, err := h.Client.LoadJournal(context.Background(), handle.ID)
		if err != nil {
			t.Fatal(err)
		}
		var kinds []storage.EventType
		for _, ev := range journal {
			kinds = append(kinds, ev.Type)
		}
		replayed, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(handle.ID))
		var mismatch *sdk.DeterminismError
		if err != nil && !errors.As(err, &mismatch) || replayed.Completed && replayed.WorkflowErr == nil {
			t.Fatalf("JSON replay did not stop where the workflow was unwound: %+v err=%v", replayed, err)
		}
		return exec, kinds
	}
	for cause, tc := range unwindingCauses() {
		for name, react := range reactions {
			t.Run(cause+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cleanups = 0
					plain, plainJournal := outcomeOf(t, tc.trigger, func(_ *sdk.Context, trigger func()) { trigger() })
					got, journal := outcomeOf(t, tc.trigger, react)
					if cleanups != 0 {
						t.Fatalf("the cleanup ran %d times after the turn had ended", cleanups)
					}
					if plain.Status != tc.want || got.Status != tc.want || got.Error != plain.Error || got.Attempt != plain.Attempt || !slices.Equal(journal, plainJournal) {
						t.Fatalf("expected %s with %v (%q), got %s with %v (%q)", tc.want, plainJournal, plain.Error, got.Status, journal, got.Error)
					}
				})
			})
		}
	}
}

func TestDeferredStepRunsOnceWhenTheWorkflowReallyEnds(t *testing.T) {
	for ending, tc := range map[string]struct {
		finish func() (string, error)
		status storage.ExecutionStatus
		error  string
	}{
		"Return": {func() (string, error) { return "done", nil }, storage.StatusCompleted, ""},
		"Error":  {func() (string, error) { return "", errors.New("declined") }, storage.StatusFailed, "declined"},
		"Panic":  {func() (string, error) { panic("bug") }, storage.StatusFailed, "workflow panic: bug"},
	} {
		for kind, opts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}} {
			t.Run(ending+"/"+kind, func(t *testing.T) {
				h := durabletest.New(t)
				cleanups := 0
				wf := sdk.NewWorkflow("cleaned", func(ctx *sdk.Context, _ struct{}) (string, error) {
					defer func() {
						_, _ = sdk.Step(ctx, "cleanup", func(context.Context) (int, error) { cleanups++; return 1, nil }, opts...)
						sdk.Sleep(ctx, time.Minute)
					}()
					sdk.Sleep(ctx, time.Minute)
					return tc.finish()
				})
				durabletest.Register(h, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				h.Drain()
				h.Advance(time.Minute)
				expectStatus(t, h, handle.ID, storage.StatusWaiting)
				h.Advance(time.Minute)
				exec := expectStatus(t, h, handle.ID, tc.status)
				if exec.Error != tc.error || cleanups != 1 {
					t.Fatalf("expected one cleanup and error %q, got %d and %q", tc.error, cleanups, exec.Error)
				}
				want := []storage.EventType{storage.EventSleepScheduled, storage.EventSleepCompleted, storage.EventStepCompleted, storage.EventSleepScheduled, storage.EventSleepCompleted}
				if opts != nil {
					want = slices.Insert(want, 2, storage.EventStepStarted)
				}
				expectEvents(t, h, handle.ID, want...)
				res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(handle.ID))
				if ending == "Panic" {
					if err == nil || res.Completed {
						t.Fatalf("expected JSON replay to report the panic, got %+v", res)
					}
				} else {
					expectSameReplay(t, h, wf, handle.ID)
				}
				if tc.status == storage.StatusFailed {
					mustRetry(t, h, handle.ID)
					expectStatus(t, h, handle.ID, tc.status)
				}
				if cleanups != 1 {
					t.Fatalf("the cleanup ran %d times", cleanups)
				}
			})
		}
	}
}

func TestLostChargeWithADeferredStepStillNeedsConfirmation(t *testing.T) {
	h := durabletest.New(t)
	charges, releases := 0, 0
	wf := sdk.NewWorkflow("charged", func(ctx *sdk.Context, _ struct{}) (string, error) {
		defer func() {
			_, _ = sdk.Step(ctx, "release", func(context.Context) (int, error) { releases++; return 1, nil })
		}()
		_, err := sdk.Step(ctx, "charge", func(context.Context) (float64, error) {
			charges++
			return []float64{math.NaN(), 1}[charges-1], nil
		}, sdk.WithAtMostOnce())
		return "done", err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	unconfirmed := expectNeedsConfirmation(t, h, handle.ID)
	mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(unconfirmed.StartSeq))
	expectStatus(t, h, handle.ID, storage.StatusCompleted)
	if charges != 2 || releases != 1 {
		t.Fatalf("expected a confirmed second charge and one release, got %d and %d", charges, releases)
	}
}

type panickingHook struct{ engine.NopHooks }

func (panickingHook) OnStepEnd(_ context.Context, _ string, stepKey string, _ int, _ time.Duration, _ error) {
	if stepKey == "charge" {
		panic("bug in hook")
	}
}

func TestDeferredStepDoesNotRunAfterAStepThatNeverReported(t *testing.T) {
	for name, tc := range map[string]struct {
		hooks  engine.Hooks
		charge func()
		status storage.ExecutionStatus
	}{
		"GoroutineExit": {engine.NopHooks{}, runtime.Goexit, storage.StatusRunning},
		"HookPanic":     {panickingHook{}, func() {}, storage.StatusFailed},
	} {
		for kind, opts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				h := durabletest.New(t)
				eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Hooks: tc.hooks, Logger: slog.New(slog.DiscardHandler)})
				cleanups := 0
				wf := sdk.NewWorkflow("silent", func(ctx *sdk.Context, _ struct{}) (string, error) {
					defer func() {
						_, _ = sdk.Step(ctx, "cleanup", func(context.Context) (int, error) { cleanups++; return 1, nil })
					}()
					return sdk.Step(ctx, "charge", func(context.Context) (string, error) { tc.charge(); return "charged", nil }, opts...)
				})
				sdk.Register(eng, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				if n, err := eng.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
					t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
				}
				expectStatus(t, h, handle.ID, tc.status)
				var want []storage.EventType
				if opts != nil {
					want = append(want, storage.EventStepStarted)
				}
				expectEvents(t, h, handle.ID, want...)
				if cleanups != 0 {
					t.Fatalf("the cleanup ran %d times", cleanups)
				}
			})
		}
	}
}

func TestPrimitivesAreRefusedOutsideTheWorkflowGoroutine(t *testing.T) {
	onOtherGoroutine := func(call func()) (finished <-chan struct{}) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			call()
		}()
		return done
	}
	for name, call := range map[string]func(ctx *sdk.Context, effect func()){
		"Step": func(ctx *sdk.Context, effect func()) {
			_, _ = sdk.Step(ctx, "stray", func(context.Context) (int, error) { effect(); return 1, nil })
		},
		"AtMostOnceStep": func(ctx *sdk.Context, effect func()) {
			_, _ = sdk.Step(ctx, "stray", func(context.Context) (int, error) { effect(); return 1, nil }, sdk.WithAtMostOnce())
		},
		"Sleep":   func(ctx *sdk.Context, effect func()) { sdk.Sleep(ctx, 0); effect() },
		"Wait":    func(ctx *sdk.Context, effect func()) { _, _ = sdk.WaitForEvent[string](ctx, "stray"); effect() },
		"Version": func(ctx *sdk.Context, effect func()) { sdk.Version(ctx, "stray", 1, 1); effect() },
	} {
		for _, during := range []string{"WhileIdle", "DuringAStep", "AfterTheEnd"} {
			t.Run(name+"/"+during, func(t *testing.T) {
				h := durabletest.New(t)
				charges, strays := 0, 0
				end := make(chan struct{})
				var late <-chan struct{}
				wf := sdk.NewWorkflow("concurrent", func(ctx *sdk.Context, _ struct{}) (string, error) {
					stray := func() { call(ctx, func() { strays++ }) }
					if during == "WhileIdle" {
						<-onOtherGoroutine(stray)
					}
					_, err := sdk.Step(ctx, "charge", func(context.Context) (int, error) {
						charges++
						if during == "DuringAStep" {
							<-onOtherGoroutine(stray)
						}
						return 1, nil
					})
					if during == "AfterTheEnd" {
						late = onOtherGoroutine(func() { <-end; stray() })
					}
					return "done", err
				})
				durabletest.Register(h, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				h.Drain()
				close(end)
				if late != nil {
					<-late
				}
				want := map[string]storage.ExecutionStatus{"WhileIdle": storage.StatusPending, "DuringAStep": storage.StatusFailed, "AfterTheEnd": storage.StatusCompleted}[during]
				expectStatus(t, h, handle.ID, want)
				h.Advance(time.Hour)
				switch during {
				case "DuringAStep":
					expectStatus(t, h, handle.ID, storage.StatusFailed)
					expectEvents(t, h, handle.ID, storage.EventStepMisused)
				case "AfterTheEnd":
					expectStatus(t, h, handle.ID, storage.StatusCompleted)
					expectEvents(t, h, handle.ID, storage.EventStepCompleted)
				}
				if strays != 0 || charges > 1 {
					t.Fatalf("expected no stray effect and no repeated charge, got %d and %d", strays, charges)
				}
			})
		}
	}
}

func TestNestedStepIsRefusedWithoutRepeatingTheOuterStep(t *testing.T) {
	for kind, opts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}} {
		t.Run(kind, func(t *testing.T) {
			h := durabletest.New(t)
			outer, inner := 0, 0
			wf := sdk.NewWorkflow("nested", func(ctx *sdk.Context, _ struct{}) (string, error) {
				return sdk.Step(ctx, "outer", func(context.Context) (string, error) {
					outer++
					return sdk.Step(ctx, "inner", func(context.Context) (string, error) { inner++; return "inner", nil })
				}, opts...)
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			h.Advance(time.Hour)
			expectStatus(t, h, handle.ID, storage.StatusFailed)
			if outer != 1 || inner != 0 {
				t.Fatalf("expected one outer run and no inner run, got %d and %d", outer, inner)
			}
		})
	}
}
