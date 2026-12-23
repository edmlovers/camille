package durabletest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func mustResult(t *testing.T, handle sdk.ExecutionHandle[string], want string) {
	t.Helper()
	if out, err := handle.Result(context.Background()); err != nil || out != want {
		t.Fatalf("expected %q, got %q err=%v", want, out, err)
	}
}

func TestStepThatHadAPrimitiveRefusedIsNeverRecordedAsCompleted(t *testing.T) {
	for misuse, body := range map[string]func(ctx *sdk.Context, pay func(context.Context) (int, error)){
		"Goroutines": func(ctx *sdk.Context, pay func(context.Context) (int, error)) {
			var group sync.WaitGroup
			for i := range 3 {
				group.Go(func() { _, _ = sdk.Step(ctx, fmt.Sprint("pay-", i), pay) })
			}
			group.Wait()
		},
		"RecoveredNestedCall": func(ctx *sdk.Context, pay func(context.Context) (int, error)) {
			defer func() { _ = recover() }()
			_, _ = sdk.Step(ctx, "pay-0", pay)
		},
	} {
		for ending, result := range map[string]error{"Success": nil, "Error": errors.New("busy"), "NonRetryable": sdk.NonRetryable(errors.New("declined"))} {
			for _, atMostOnce := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/AtMostOnce=%t", misuse, ending, atMostOnce), func(t *testing.T) {
					h := durabletest.New(t)
					batches, paid, fixed := 0, 0, false
					pay := func(context.Context) (int, error) { paid++; return 1, nil }
					opts := []sdk.StepOption{sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Second})}
					if atMostOnce {
						opts = append(opts, sdk.WithAtMostOnce())
					}
					wf := sdk.NewWorkflow("payout", func(ctx *sdk.Context, _ struct{}) (out string, _ error) {
						defer func() {
							if recover() != nil {
								out = "swallowed"
							}
						}()
						_, err := sdk.Step(ctx, "batch", func(stepCtx context.Context) (int, error) {
							batches++
							if fixed {
								return pay(stepCtx)
							}
							body(ctx, pay)
							return 3, result
						}, opts...)
						if errors.Is(err, sdk.ErrOutcomeUnknown) {
							return "", err
						}
						return "all paid", nil
					})
					durabletest.Register(h, wf)
					handle := durabletest.Start(h, wf, struct{}{})
					h.Drain()
					h.Advance(time.Hour)

					exec := expectStatus(t, h, handle.ID, storage.StatusFailed)
					if batches != 1 || paid != 0 || !strings.Contains(exec.Error, `Step "pay-`) {
						t.Fatalf("expected one batch and an error naming the refused call, got %d batches, %d payments and %q", batches, paid, exec.Error)
					}
					expectSameReplay(t, h, wf, handle.ID)
					fixed = true
					if atMostOnce {
						expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
						unconfirmed := expectNeedsConfirmation(t, h, handle.ID)
						mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(unconfirmed.StartSeq))
					} else {
						expectEvents(t, h, handle.ID, storage.EventStepMisused)
						mustRetry(t, h, handle.ID)
					}
					mustResult(t, handle, "all paid")
					if batches != 2 || paid != 1 {
						t.Fatalf("expected the retry to run the fixed step, got %d batches and %d payments", batches, paid)
					}
					expectSameReplay(t, h, wf, handle.ID)
				})
			}
		}
	}
}

type storeWithReadHook struct {
	storage.Store
	beforeSignalRead func()
}

func (s storeWithReadHook) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	s.beforeSignalRead()
	return s.Store.ListUnconsumedSignals(ctx, execID, name)
}

func TestPrimitiveRefusedAfterItsStepReturnedInTheSameTurnFailsTheExecution(t *testing.T) {
	for name, afterCharge := range map[string]func(callNow func(), ctx *sdk.Context){
		"BeforeTheNextStep": func(callNow func(), _ *sdk.Context) { callNow() },
		"WhileWaitingForASignal": func(_ func(), ctx *sdk.Context) {
			_, _ = sdk.WaitForEvent[int](ctx, "go", sdk.WithWaitTimeout(time.Second))
		},
		"WhileARetryIsScheduled": func(callNow func(), ctx *sdk.Context) {
			defer callNow()
			_, _ = sdk.Step(ctx, "flaky", func(context.Context) (int, error) { return 0, errors.New("busy") }, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			charges, receipts, ships := 0, 0, 0
			var once sync.Once
			release, refused := make(chan struct{}), make(chan struct{})
			callNow := func() { once.Do(func() { close(release); <-refused }) }
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, _ = sdk.Step(ctx, "charge", func(context.Context) (int, error) {
					charges++
					go func() {
						defer close(refused)
						<-release
						_, _ = sdk.Step(ctx, "receipt", func(context.Context) (int, error) { receipts++; return 1, nil })
					}()
					return 1, nil
				})
				afterCharge(callNow, ctx)
				_, err := sdk.Step(ctx, "ship", func(context.Context) (int, error) { ships++; return 1, nil })
				return "shipped", err
			})
			var store storage.Store = h.Store
			if name == "WhileWaitingForASignal" {
				store = storeWithReadHook{Store: h.Store, beforeSignalRead: callNow}
			}
			first := engine.NewEmbedded(store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.DiscardHandler)})
			sdk.Register(first, wf)
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			if n, err := first.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			h.Drain()
			h.Advance(time.Hour)
			exec := expectStatus(t, h, handle.ID, storage.StatusFailed)
			if charges != 1 || receipts != 0 || !strings.Contains(exec.Error, `Step "receipt"`) {
				t.Fatalf("expected one charge and an error naming the refused receipt, got %d, %d and %q", charges, receipts, exec.Error)
			}

			mustRetry(t, h, handle.ID)
			h.Advance(time.Hour)
			mustResult(t, handle, "shipped")
			if charges != 1 || ships != 1 {
				t.Fatalf("the retry repeated a finished step: %d charges, %d shipments", charges, ships)
			}
		})
	}
}

func lateEmail(refused chan struct{}, release <-chan struct{}, turns *int, whileParking func()) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		*turns++
		if *turns == 1 {
			go func() {
				defer close(refused)
				<-release
				_, _ = sdk.Step(ctx, "email", func(context.Context) (int, error) { return 1, nil })
			}()
			defer whileParking()
		}
		sdk.Sleep(ctx, time.Minute)
		return "done", nil
	})
}

func TestPrimitiveRefusedInAWorkflowGoroutineWhileParkingFailsTheExecution(t *testing.T) {
	h := durabletest.New(t)
	turns := 0
	release, refused := make(chan struct{}), make(chan struct{})
	wf := lateEmail(refused, release, &turns, func() { close(release); <-refused })
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if exec := expectStatus(t, h, handle.ID, storage.StatusFailed); !strings.Contains(exec.Error, `Step "email"`) {
		t.Fatalf("expected a failure naming the refused email, got %q", exec.Error)
	}
	mustRetry(t, h, handle.ID)
	h.Advance(time.Hour)
	mustResult(t, handle, "done")
}

func TestPrimitiveRefusedAfterItsTurnHasEndedIsOnlyLogged(t *testing.T) {
	h := durabletest.New(t)
	var logs bytes.Buffer
	eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	turns := 0
	release, refused := make(chan struct{}), make(chan struct{})
	wf := lateEmail(refused, release, &turns, func() {})
	sdk.Register(eng, wf)
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	if n, err := eng.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
		t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
	}
	close(release)
	<-refused
	if !strings.Contains(logs.String(), "refused a workflow primitive") || !strings.Contains(logs.String(), "email") || !strings.Contains(logs.String(), handle.ID) {
		t.Fatalf("expected the refused call in the log, got %s", logs.String())
	}
	if signals, err := h.Store.ListUnconsumedSignals(context.Background(), handle.ID, ""); err != nil || len(signals) != 0 {
		t.Fatalf("the refused call left %+v err=%v", signals, err)
	}
	h.Advance(time.Hour)
	mustResult(t, handle, "done")
}

func TestNoSignalFromAClientCanFailAnExecution(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		sdk.Sleep(ctx, time.Minute)
		return "done", nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	durabletest.Signal(h, handle.ID, "s1", "camille.refused-primitive", "x")
	h.Advance(time.Hour)
	mustResult(t, handle, "done")
}
