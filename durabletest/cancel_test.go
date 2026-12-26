package durabletest_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type commitHook struct {
	storage.Store
	before func(req storage.CommitTurnRequest)
	after  func(req storage.CommitTurnRequest) error
}

func (s *commitHook) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	if s.before != nil {
		s.before(req)
	}
	result, err := s.Store.CommitTurn(ctx, req)
	if err == nil && s.after != nil {
		if err := s.after(req); err != nil {
			return storage.CommitTurnResult{}, err
		}
	}
	return result, err
}

func recordsStart(req storage.CommitTurnRequest) bool {
	return len(req.Events) == 1 && req.Events[0].Type == storage.EventStepStarted
}

func processOnce(t *testing.T, ctx context.Context, eng *engine.Engine) {
	t.Helper()
	if n, err := eng.ProcessOnce(ctx, 1); n != 1 || err != nil {
		t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
	}
}

func TestNoStepStartsAfterACheckpointThatSawTheCancellation(t *testing.T) {
	succeed := func() error { return nil }
	fail := func() error { return errors.New("carrier down") }
	for name, tc := range map[string]struct {
		reserve  func() error
		next     []sdk.StepOption
		recorded storage.EventType
		reserved int
	}{
		"OrdinaryStep":   {succeed, nil, storage.EventStepCompleted, 1},
		"AtMostOnceStep": {succeed, []sdk.StepOption{sdk.WithAtMostOnce()}, storage.EventStepCompleted, 1},
		"Compensation":   {fail, nil, storage.EventStepFailed, 2},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			reserved, later := 0, 0
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, _ = sdk.Step(ctx, "reserve", func(context.Context) (int, error) {
					reserved++
					if reserved == 1 {
						mustCancel(t, h, ctx.ExecutionID())
					}
					return 1, tc.reserve()
				})
				for _, key := range []string{"charge", "ship"} {
					if _, err := sdk.Step(ctx, key, func(context.Context) (int, error) { later++; return 1, nil }, tc.next...); err != nil {
						return "", err
					}
				}
				return "shipped", nil
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			expectStatus(t, h, handle.ID, storage.StatusCanceled)
			expectEvents(t, h, handle.ID, tc.recorded)
			if later != 0 {
				t.Fatalf("%d steps ran after Cancel had returned", later)
			}
			expectSameReplay(t, h, wf, handle.ID)
			mustRetry(t, h, handle.ID)
			mustResult(t, handle, "shipped")
			if reserved != tc.reserved || later != 2 {
				t.Fatalf("expected the retry to continue, got %d reservations and %d later steps", reserved, later)
			}
		})
	}
}

func TestAtMostOnceStepCanceledAtItsStartDoesNotRunAndNeedsNoConfirmation(t *testing.T) {
	errLost := errors.New("response lost")
	for name, arm := range map[string]func(store *commitHook, cancel, shutdown func()){
		"BeforeTheStartIsRecorded": func(store *commitHook, cancel, _ func()) {
			store.before = func(req storage.CommitTurnRequest) {
				if recordsStart(req) {
					cancel()
				}
			}
		},
		"BeforeTheStartIsResent": func(store *commitHook, cancel, _ func()) {
			lost := false
			store.after = func(req storage.CommitTurnRequest) error {
				if lost || !recordsStart(req) {
					return nil
				}
				lost = true
				cancel()
				return errLost
			}
		},
		"DuringShutdown": func(store *commitHook, cancel, shutdown func()) {
			store.before = func(req storage.CommitTurnRequest) {
				if recordsStart(req) {
					shutdown()
					synctest.Wait()
					cancel()
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := durabletest.New(t)
				ctx, shutdown := context.WithCancel(context.Background())
				defer shutdown()
				store := &commitHook{Store: h.Store}
				var attempts []int
				eng := engine.NewEmbedded(store, engine.Config{Clock: h.Clock, Hooks: recordAttempts(&attempts), Logger: slog.New(slog.DiscardHandler)})
				calls := 0
				wf := payOnce(func(context.Context) (string, error) {
					calls++
					if calls == 1 {
						return "", errors.New("busy")
					}
					return "paid", nil
				}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Second}))
				sdk.Register(eng, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				arm(store, func() { mustCancel(t, h, handle.ID) }, shutdown)
				processOnce(t, ctx, eng)
				expectStatus(t, h, handle.ID, storage.StatusCanceled)
				if len(attempts) != 0 {
					t.Fatalf("the step ran in attempts %v after Cancel had returned", attempts)
				}
				expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepRetryScheduled)
				expectSameReplay(t, h, wf, handle.ID)

				store.before, store.after = nil, nil
				if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
					t.Fatalf("expected a plain retry to be accepted for a step that never ran, got %v", err)
				}
				processOnce(t, context.Background(), eng)
				h.Clock.Advance(time.Second)
				processOnce(t, context.Background(), eng)
				mustResult(t, handle, "paid")
				if want := []int{1, 2}; !reflect.DeepEqual(attempts, want) {
					t.Fatalf("expected the full retry policy %v, got %v", want, attempts)
				}
				expectSameReplay(t, h, wf, handle.ID)
			})
		})
	}
}

func TestCancellationAroundTheEndOfAWorkflow(t *testing.T) {
	for name, tc := range map[string]struct {
		duringTheLastStep bool
		want              storage.ExecutionStatus
	}{
		"DuringTheLastStep":    {true, storage.StatusCanceled},
		"AfterTheLastRecorded": {false, storage.StatusCompleted},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			store := &commitHook{Store: h.Store}
			eng := engine.NewEmbedded(store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.DiscardHandler)})
			ships := 0
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				return sdk.Step(ctx, "ship", func(context.Context) (string, error) {
					ships++
					if tc.duringTheLastStep {
						mustCancel(t, h, ctx.ExecutionID())
					}
					return "shipped", nil
				})
			})
			sdk.Register(eng, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			store.before = func(req storage.CommitTurnRequest) {
				if req.NewStatus == storage.StatusCompleted {
					mustCancel(t, h, handle.ID)
				}
			}
			processOnce(t, context.Background(), eng)
			expectStatus(t, h, handle.ID, tc.want)
			expectEvents(t, h, handle.ID, storage.EventStepCompleted)
			if tc.want == storage.StatusCanceled {
				if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
					t.Fatal(err)
				}
				store.before = nil
				processOnce(t, context.Background(), eng)
			}
			mustResult(t, handle, "shipped")
			if ships != 1 {
				t.Fatalf("the finished step ran %d times", ships)
			}
		})
	}
}
