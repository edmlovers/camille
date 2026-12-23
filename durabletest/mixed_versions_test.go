package durabletest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type (
	order      struct{ Amount string }
	oldOrder   struct{ Amount int }
	receipt    struct{ Total string }
	oldReceipt struct{ Total int }
)

func charge[Receipt any](ctx *sdk.Context, result Receipt) (Receipt, error) {
	return sdk.Step(ctx, "charge", func(context.Context) (Receipt, error) { return result, nil })
}

func registerOrder[In any](body func(ctx *sdk.Context, input In) (string, error)) func(*engine.Engine) {
	return func(eng *engine.Engine) { sdk.Register(eng, sdk.NewWorkflow("order", body)) }
}

func TestOldCodeThatCannotReplayTheJournalReleasesTheExecution(t *testing.T) {
	for name, tc := range map[string]struct {
		register func(*engine.Engine)
		want     string
	}{
		"Panic": {registerOrder(func(ctx *sdk.Context, _ order) (string, error) {
			_, _ = charge(ctx, receipt{})
			panic("no carrier for this order")
		}), "no carrier for this order"},
		"ReturnedError": {registerOrder(func(ctx *sdk.Context, _ order) (string, error) {
			_, _ = charge(ctx, receipt{})
			return "", errors.New("unsupported order")
		}), "unsupported order"},
		"UndecodableInput": {registerOrder(func(*sdk.Context, oldOrder) (string, error) { return "", nil }), "cannot unmarshal string into Go struct field"},
		"UndecodableStepResult": {registerOrder(func(ctx *sdk.Context, _ order) (string, error) {
			_, _ = charge(ctx, oldReceipt{})
			_, _ = sdk.Step(ctx, "ship", func(context.Context) (string, error) { return "shipped", nil })
			return "", errors.New("unreadable receipt")
		}), "cannot unmarshal string into Go struct field"},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			current := sdk.NewWorkflow("order", func(ctx *sdk.Context, input order) (string, error) {
				if _, err := sdk.Step(ctx, "charge", func(context.Context) (receipt, error) { calls++; return receipt{Total: input.Amount}, nil }); err != nil {
					return "", err
				}
				if _, err := sdk.Step(ctx, "ship", func(context.Context) (string, error) { return "shipped", nil }); err != nil {
					return "", err
				}
				if approval, err := sdk.WaitForEvent[string](ctx, "approval"); err != nil {
					return approval, err
				}
				return "delivered", nil
			})
			h := durabletest.New(t)
			durabletest.Register(h, current)
			var logs bytes.Buffer
			old := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			tc.register(old)
			handle := durabletest.Start(h, current, order{Amount: "5"})
			lastAttempt := durabletest.Start(h, current, order{Amount: "5"}, sdk.WithMaxAttempts(1))
			h.Drain()
			for _, id := range []string{handle.ID, lastAttempt.ID} {
				durabletest.Signal(h, id, "sig", "approval", "alice")
			}
			if n, err := old.ProcessOnce(context.Background(), 2); n != 2 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}

			if released := expectStatus(t, h, handle.ID, storage.StatusPending); released.Attempt != 1 || released.WakeupAt == nil {
				t.Fatalf("expected a counted release with a delay, got %+v", released)
			}
			if !strings.Contains(logs.String(), tc.want) || !strings.Contains(logs.String(), "does not match") {
				t.Fatalf("expected the mismatch to be logged with %q, got %s", tc.want, logs.String())
			}
			failed := expectStatus(t, h, lastAttempt.ID, storage.StatusFailed)
			if !strings.Contains(failed.Error, tc.want) || !strings.Contains(failed.Error, "determinism violation") {
				t.Fatalf("expected a mismatch that keeps %q, got %q", tc.want, failed.Error)
			}

			h.Advance(time.Hour)
			if out, err := handle.Result(context.Background()); err != nil || out != "delivered" || calls != 2 {
				t.Fatalf("expected the current code to finish without repeating a step, got %q after %d calls err=%v", out, calls, err)
			}
		})
	}
}

func TestUndecodableDataAtTheEndOfTheJournalReleasesTheExecution(t *testing.T) {
	for name, tc := range map[string]struct {
		recorded []storage.EventType
		register func(*engine.Engine)
	}{
		"Input": {nil, registerOrder(func(*sdk.Context, oldOrder) (string, error) { return "", nil })},
		"StepResult": {[]storage.EventType{storage.EventStepCompleted}, registerOrder(func(ctx *sdk.Context, _ order) (string, error) {
			_, err := charge(ctx, oldReceipt{})
			return "", err
		})},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls, crashes := 0, len(tc.recorded)
			current := sdk.NewWorkflow("order", func(ctx *sdk.Context, input order) (string, error) {
				paid, err := sdk.Step(ctx, "charge", func(context.Context) (receipt, error) { calls++; return receipt{Total: input.Amount}, nil })
				if crashes > 0 {
					crashes--
					runtime.Goexit()
				}
				return paid.Total, err
			})
			handle := durabletest.Start(h, current, order{Amount: "5"})
			if len(tc.recorded) > 0 {
				durabletest.Register(h, current)
				h.Drain()
				h.Clock.Advance(crashRecovery)
			}
			expectEvents(t, h, handle.ID, tc.recorded...)

			tc.register(h.Engine)
			h.Drain()
			expectStatus(t, h, handle.ID, storage.StatusPending)
			_, err := durabletest.ReplayFromJSON(context.Background(), sdk.NewWorkflow("order", func(ctx *sdk.Context, _ oldOrder) (string, error) { return "", nil }), h.ExportJSON(handle.ID))
			var mismatch *sdk.DeterminismError
			if !errors.As(err, &mismatch) {
				t.Fatalf("expected JSON replay to report a mismatch, got %v", err)
			}
			durabletest.Register(h, current)
			h.Advance(time.Hour)
			if out, err := handle.Result(context.Background()); err != nil || out != "5" || calls != 1 {
				t.Fatalf("expected the current code to finish after one charge, got %q after %d calls err=%v", out, calls, err)
			}
		})
	}
}

func TestPanicAfterTheWholeJournalWasReplayedFailsTheExecution(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ order) (string, error) {
		_, _ = charge(ctx, receipt{})
		panic("genuine bug")
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, order{})
	h.Drain()
	if exec := expectStatus(t, h, handle.ID, storage.StatusFailed); exec.Error != "workflow panic: genuine bug" {
		t.Fatalf("unexpected failure %q", exec.Error)
	}
}

func TestResultLossBeforeTheEndOfTheJournalIsAMismatch(t *testing.T) {
	journal := []storage.JournalEvent{
		{Seq: 1, Type: storage.EventStepResultLost, StepKey: "charge", Error: "unsupported value"},
		{Seq: 2, Type: storage.EventStepCompleted, StepKey: "ship"},
	}
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ order) (string, error) {
		_, err := charge(ctx, receipt{})
		return "", err
	})
	_, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, journal, nil, nil)
	var mismatch *sdk.DeterminismError
	if !errors.As(err, &mismatch) || mismatch.Seq != 2 || !strings.Contains(err.Error(), "unsupported value") {
		t.Fatalf("expected a mismatch at seq 2 that keeps the failure, got %v", err)
	}
}

func TestReplayReportsAPanicBeforeTheEndOfTheJournalAsAMismatch(t *testing.T) {
	journal := []storage.JournalEvent{
		{Seq: 1, Type: storage.EventStepCompleted, StepKey: "charge", Payload: []byte(`{"Total":"5"}`)},
		{Seq: 2, Type: storage.EventStepCompleted, StepKey: "ship"},
	}
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ order) (string, error) {
		_, _ = charge(ctx, receipt{})
		panic("no carrier for this order")
	})
	_, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, journal, nil, nil)
	var mismatch *sdk.DeterminismError
	if !errors.As(err, &mismatch) || mismatch.Seq != 2 || !strings.Contains(err.Error(), "no carrier for this order") {
		t.Fatalf("expected a mismatch at seq 2 that keeps the panic, got %v", err)
	}
}

func TestUndecodableSignalIsReturnedToTheWorkflow(t *testing.T) {
	h := durabletest.New(t)
	rejected := 0
	wf := sdk.NewWorkflow("approval", func(ctx *sdk.Context, _ struct{}) (string, error) {
		for {
			approval, err := sdk.WaitForEvent[receipt](ctx, "approve")
			if err == nil {
				return approval.Total, nil
			}
			rejected++
		}
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	durabletest.Signal(h, handle.ID, "malformed", "approve", 5)
	h.Drain()
	expectStatus(t, h, handle.ID, storage.StatusWaiting)
	durabletest.Signal(h, handle.ID, "valid", "approve", receipt{Total: "5"})
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "5" || rejected == 0 {
		t.Fatalf("expected the workflow to skip the malformed signal, got %q rejected=%d err=%v", out, rejected, err)
	}
}
