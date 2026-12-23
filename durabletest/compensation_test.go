package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type refundedOrder struct {
	h                      *durabletest.Harness
	charges, ships, refund int
	carrierDown            bool
	interrupt              func(ctx context.Context) error
}

func (o *refundedOrder) workflow(shipOpts ...sdk.StepOption) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		if _, err := sdk.Step(ctx, "charge", func(context.Context) (int, error) { o.charges++; return 1, nil }); err != nil {
			return "", err
		}
		_, shipErr := sdk.Step(ctx, "ship", func(context.Context) (int, error) {
			o.ships++
			if o.carrierDown {
				return 0, errors.Join(errors.New("carrier down"), o.shipDoubt(shipOpts))
			}
			return 1, nil
		}, shipOpts...)
		if shipErr == nil {
			return "shipped", nil
		}
		if _, err := sdk.Step(ctx, "refund", func(stepCtx context.Context) (int, error) {
			o.refund++
			if o.interrupt != nil {
				return 1, o.interrupt(stepCtx)
			}
			return 1, nil
		}); err != nil {
			return "", err
		}
		return "refunded", nil
	})
}

func (o *refundedOrder) shipDoubt(opts []sdk.StepOption) error {
	if len(opts) > 1 {
		return sdk.ErrOutcomeUnknown
	}
	return nil
}

func TestRetryNeverRepeatsAFailedStepWhoseCompensationMayHaveRun(t *testing.T) {
	doubtful := func(o *engine.StepOptions) {}
	for kind, shipOpts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}, "OutcomeUnknown": {sdk.WithAtMostOnce(), doubtful}} {
		for cause, tc := range map[string]struct {
			interrupt func(h *durabletest.Harness, shutdown func(), stepCtx context.Context) error
			ends      storage.ExecutionStatus
		}{
			"Panic": {func(*durabletest.Harness, func(), context.Context) error { panic("nil receipt") }, storage.StatusFailed},
			"Crash": {func(*durabletest.Harness, func(), context.Context) error { runtime.Goexit(); return nil }, storage.StatusRunning},
			"Cancellation": {func(h *durabletest.Harness, _ func(), stepCtx context.Context) error {
				_ = h.Client.Cancel(context.Background(), "order-1")
				<-stepCtx.Done()
				return stepCtx.Err()
			}, storage.StatusCanceled},
			"Shutdown": {func(_ *durabletest.Harness, shutdown func(), stepCtx context.Context) error {
				shutdown()
				<-stepCtx.Done()
				return stepCtx.Err()
			}, storage.StatusPending},
			"LeaseLost": {func(h *durabletest.Harness, _ func(), _ context.Context) error {
				h.Clock.Advance(crashRecovery)
				_, err := h.Store.RecoverExpired(context.Background(), storage.DefaultQueue, 1)
				return err
			}, storage.StatusPending},
		} {
			t.Run(kind+"/"+cause, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := durabletest.New(t)
					ctx, shutdown := context.WithCancel(context.Background())
					defer shutdown()
					order := &refundedOrder{h: h, carrierDown: true}
					order.interrupt = func(stepCtx context.Context) error { return tc.interrupt(h, shutdown, stepCtx) }
					wf := order.workflow(shipOpts...)
					durabletest.Register(h, wf)
					handle := durabletest.Start(h, wf, struct{}{}, sdk.WithExecutionID("order-1"))
					if n, err := h.Engine.ProcessOnce(ctx, 1); n != 1 || err != nil {
						t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
					}
					expectStatus(t, h, handle.ID, tc.ends)

					order.carrierDown = false
					order.interrupt = func(context.Context) error { panic("still broken") }
					if tc.ends == storage.StatusFailed || tc.ends == storage.StatusCanceled {
						mustRetry(t, h, handle.ID)
					}
					h.Advance(crashRecovery)
					for range 2 {
						expectStatus(t, h, handle.ID, storage.StatusFailed)
						expectNotShippedAfterReplay(t, h, wf, handle.ID)
						mustRetry(t, h, handle.ID)
					}
					order.interrupt = nil
					mustRetry(t, h, handle.ID)
					mustResult(t, handle, "refunded")
					if order.charges != 1 || order.ships != 1 {
						t.Fatalf("expected one charge and one attempt to ship, got %d and %d", order.charges, order.ships)
					}
					expectSameReplay(t, h, wf, handle.ID)
				})
			})
		}
	}
}

func expectNotShippedAfterReplay(t *testing.T, h *durabletest.Harness, wf sdk.WorkflowDef[struct{}, string], execID string) {
	t.Helper()
	if res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(execID)); err != nil || res.Completed {
		t.Fatalf("expected JSON replay to stop at the unfinished refund, got %+v err=%v", res, err)
	}
}

func TestMovingPastAFailureCostsOneWriteOnlyBeforeAnOrdinaryStep(t *testing.T) {
	failing := func(ctx *sdk.Context) error {
		_, err := sdk.Step(ctx, "ship", func(context.Context) (int, error) { return 0, errors.New("carrier down") })
		return err
	}
	work := func(context.Context) (int, error) { return 1, nil }
	for name, tc := range map[string]struct {
		next    func(ctx *sdk.Context)
		commits int
	}{
		"OrdinaryStep":   {func(ctx *sdk.Context) { _, _ = sdk.Step(ctx, "refund", work) }, 4},
		"TwoSteps":       {func(ctx *sdk.Context) { _, _ = sdk.Step(ctx, "refund", work); _, _ = sdk.Step(ctx, "email", work) }, 5},
		"AtMostOnceStep": {func(ctx *sdk.Context) { _, _ = sdk.Step(ctx, "refund", work, sdk.WithAtMostOnce()) }, 4},
		"Sleep":          {func(ctx *sdk.Context) { sdk.Sleep(ctx, 0) }, 3},
		"Version":        {func(ctx *sdk.Context) { sdk.Version(ctx, "change", 1, 1) }, 3},
		"Nothing":        {func(*sdk.Context) {}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			recorder := &commitRecorder{Store: h.Store}
			eng := engine.NewEmbedded(recorder, engine.Config{Clock: h.Clock, Logger: slog.New(slog.DiscardHandler)})
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_ = failing(ctx)
				tc.next(ctx)
				return "done", nil
			})
			sdk.Register(eng, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			if n, err := eng.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			mustResult(t, handle, "done")
			if len(recorder.ids) != tc.commits {
				t.Fatalf("expected %d commits, got %d", tc.commits, len(recorder.ids))
			}
			expectSameReplay(t, h, wf, handle.ID)
		})
	}
}

func TestJournalWithoutRoomForTheCompensationStillRerunsTheFailedStep(t *testing.T) {
	for limit, want := range map[int]struct{ refunds, ships int }{2: {0, 2}, 3: {0, 2}, 4: {1, 1}} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			h := durabletest.New(t)
			order := &refundedOrder{h: h, carrierDown: true, interrupt: func(context.Context) error { panic("nil receipt") }}
			wf := order.workflow()
			limited := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.DiscardHandler), Limits: engine.Limits{MaxJournalEvents: limit}})
			sdk.Register(limited, wf)
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			if n, err := limited.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			exec := expectStatus(t, h, handle.ID, storage.StatusFailed)
			if order.refund != want.refunds || strings.Contains(exec.Error, "limit of") != (want.refunds == 0) {
				t.Fatalf("expected %d refunds, got %d (%s)", want.refunds, order.refund, exec.Error)
			}
			order.carrierDown, order.interrupt = false, nil
			mustRetry(t, h, handle.ID)
			expectStatus(t, h, handle.ID, storage.StatusCompleted)
			if order.ships != want.ships {
				t.Fatalf("expected %d attempts to ship, got %d", want.ships, order.ships)
			}
			expectSameReplay(t, h, wf, handle.ID)
		})
	}
}

func TestEndingAfterAHandledFailureWithoutTheRecordedStepIsAMismatch(t *testing.T) {
	journal := []storage.JournalEvent{
		{Seq: 1, Type: storage.EventStepFailed, StepKey: "ship", Error: "carrier down"},
		{Seq: 2, Type: storage.EventFailureHandled, StepKey: "ship"},
	}
	for name, next := range map[string]func(ctx *sdk.Context){
		"Return": func(*sdk.Context) {},
		"Sleep":  func(ctx *sdk.Context) { sdk.Sleep(ctx, 0) },
		"AtMostOnceStep": func(ctx *sdk.Context) {
			_, _ = sdk.Step(ctx, "refund", func(context.Context) (int, error) { return 1, nil }, sdk.WithAtMostOnce())
		},
	} {
		t.Run(name, func(t *testing.T) {
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, _ = sdk.Step(ctx, "ship", func(context.Context) (int, error) { return 1, nil })
				next(ctx)
				return "done", nil
			})
			_, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, journal, nil, nil)
			var mismatch *sdk.DeterminismError
			if !errors.As(err, &mismatch) || mismatch.Seq != 2 {
				t.Fatalf("expected a mismatch at seq 2, got %v", err)
			}
		})
	}
}
