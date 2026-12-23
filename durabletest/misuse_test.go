package durabletest_test

import (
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

func TestPrimitiveRefusedAfterItsStepReturnedNeverLetsTheExecutionComplete(t *testing.T) {
	type late struct {
		h    *durabletest.Harness
		call func()
	}
	for name, tc := range map[string]struct {
		afterCharge func(l late, ctx *sdk.Context)
		afterTurn   func(l late)
	}{
		"BeforeTheNextStep": {afterCharge: func(l late, _ *sdk.Context) { l.call() }},
		"WhileWaitingForASignal": {afterCharge: func(_ late, ctx *sdk.Context) {
			_, _ = sdk.WaitForEvent[int](ctx, "go", sdk.WithWaitTimeout(time.Second))
		}},
		"WhileARetryIsScheduled": {afterCharge: func(l late, ctx *sdk.Context) {
			defer l.call()
			_, _ = sdk.Step(ctx, "flaky", func(context.Context) (int, error) { return 0, errors.New("busy") }, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2}))
		}},
		"WhileParked": {
			afterCharge: func(_ late, ctx *sdk.Context) { sdk.Sleep(ctx, time.Second) },
			afterTurn:   func(l late) { l.call() },
		},
		"BeforeTheLeaseIsLost": {afterCharge: func(l late, ctx *sdk.Context) {
			_, _ = sdk.Step(ctx, "slow", func(context.Context) (int, error) {
				if l.h.Clock.Now().Year() == 2026 {
					l.call()
					l.h.Clock.Advance(366 * 24 * time.Hour)
					_, err := l.h.Store.RecoverExpired(context.Background(), storage.DefaultQueue, 1)
					return 1, err
				}
				return 1, nil
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			charges, receipts, ships := 0, 0, 0
			var once sync.Once
			release, refused := make(chan struct{}), make(chan struct{})
			l := late{h: h, call: func() { once.Do(func() { close(release); <-refused }) }}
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
				tc.afterCharge(l, ctx)
				_, err := sdk.Step(ctx, "ship", func(context.Context) (int, error) { ships++; return 1, nil })
				return "shipped", err
			})
			var store storage.Store = h.Store
			if name == "WhileWaitingForASignal" {
				store = storeWithReadHook{Store: h.Store, beforeSignalRead: l.call}
			}
			first := engine.NewEmbedded(store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.DiscardHandler)})
			sdk.Register(first, wf)
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			if n, err := first.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			if tc.afterTurn != nil {
				tc.afterTurn(l)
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

func TestPrimitiveRefusedInAWorkflowGoroutineWhileParkedFailsTheExecution(t *testing.T) {
	for name, duringTurn := range map[string]bool{"BeforeTheTurnEnds": true, "AfterTheTurnEnded": false} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			emails, turns := 0, 0
			release, refused := make(chan struct{}), make(chan struct{})
			callNow := func() { close(release); <-refused }
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				turns++
				if turns == 1 {
					go func() {
						defer close(refused)
						<-release
						_, _ = sdk.Step(ctx, "email", func(context.Context) (int, error) { emails++; return 1, nil })
					}()
				}
				if duringTurn && turns == 1 {
					defer callNow()
				}
				sdk.Sleep(ctx, time.Minute)
				return "done", nil
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			if !duringTurn {
				callNow()
			}
			h.Advance(time.Hour)
			exec := expectStatus(t, h, handle.ID, storage.StatusFailed)
			if emails != 0 || !strings.Contains(exec.Error, `Step "email"`) {
				t.Fatalf("expected a failure naming the refused email, got %d emails and %q", emails, exec.Error)
			}
			mustRetry(t, h, handle.ID)
			h.Advance(time.Hour)
			mustResult(t, handle, "done")
		})
	}
}
