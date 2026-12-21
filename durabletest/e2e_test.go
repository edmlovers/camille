package durabletest_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
)

func TestMultiStepAndMultiDaySleep(t *testing.T) {
	h := durabletest.New(t)

	var step1Calls, step2Calls atomic.Int32
	wf := sdk.NewWorkflow("order-flow", func(ctx *sdk.Context, orderID string) (string, error) {
		chargeID, err := sdk.Step(ctx, "charge-card", func(context.Context) (string, error) {
			step1Calls.Add(1)
			return "ch_" + orderID, nil
		})
		if err != nil {
			return "", err
		}

		sdk.Sleep(ctx, 7*24*time.Hour)

		receipt, err := sdk.Step(ctx, "send-receipt", func(context.Context) (string, error) {
			step2Calls.Add(1)
			return "receipt:" + chargeID, nil
		})
		if err != nil {
			return "", err
		}
		return receipt, nil
	})
	durabletest.Register(h, wf)

	handle := durabletest.Start(h, wf, "ord-42")
	h.Drain()

	ex, err := handle.Get(context.Background())
	if err != nil || ex.Status != storage.StatusWaiting {
		t.Fatalf("expected waiting on sleep, got status=%s err=%v", ex.Status, err)
	}
	if step1Calls.Load() != 1 || step2Calls.Load() != 0 {
		t.Fatalf("unexpected step counts: step1=%d step2=%d", step1Calls.Load(), step2Calls.Load())
	}

	h.Advance(6 * 24 * time.Hour)
	ex, _ = handle.Get(context.Background())
	if ex.Status != storage.StatusWaiting {
		t.Fatalf("expected still waiting after 6 days, got %s", ex.Status)
	}

	h.Advance(24 * time.Hour)
	out, err := handle.Result(context.Background())
	if err != nil {
		t.Fatalf("Result: %v", err)
	}
	if out != "receipt:ch_ord-42" {
		t.Fatalf("unexpected output: %q", out)
	}
	if step1Calls.Load() != 1 || step2Calls.Load() != 1 {
		t.Fatalf("expected step1=1 step2=1, got %d, %d", step1Calls.Load(), step2Calls.Load())
	}
}

func TestWaitForEventBufferedFIFOAndTimeout(t *testing.T) {
	t.Run("BufferedAndFIFO", func(t *testing.T) {
		h := durabletest.New(t)
		wf := sdk.NewWorkflow("signal-fifo", func(ctx *sdk.Context, _ struct{}) ([]string, error) {
			first, err := sdk.WaitForEvent[string](ctx, "approval")
			if err != nil {
				return nil, err
			}
			second, err := sdk.WaitForEvent[string](ctx, "approval")
			if err != nil {
				return nil, err
			}
			return []string{first, second}, nil
		})
		durabletest.Register(h, wf)

		handle := durabletest.Start(h, wf, struct{}{})

		durabletest.Signal(h, handle.ID, "sig-1", "approval", "alice")
		h.Drain()

		ex, _ := handle.Get(context.Background())
		if ex.Status != storage.StatusWaiting {
			t.Fatalf("expected waiting for second signal, got %s", ex.Status)
		}

		durabletest.Signal(h, handle.ID, "sig-2", "approval", "bob")
		h.Drain()

		out, err := handle.Result(context.Background())
		if err != nil {
			t.Fatalf("Result: %v", err)
		}
		if len(out) != 2 || out[0] != "alice" || out[1] != "bob" {
			t.Fatalf("expected [alice bob], got %v", out)
		}
	})

	t.Run("Timeout", func(t *testing.T) {
		h := durabletest.New(t)
		wf := sdk.NewWorkflow("signal-timeout", func(ctx *sdk.Context, _ struct{}) (string, error) {
			_, err := sdk.WaitForEvent[string](ctx, "otp", sdk.WithWaitTimeout(5*time.Minute))
			if errors.Is(err, sdk.ErrTimeout) {
				return "timed-out", nil
			}
			return "got-it", err
		})
		durabletest.Register(h, wf)

		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()

		h.Advance(5 * time.Minute)
		out, err := handle.Result(context.Background())
		if err != nil || out != "timed-out" {
			t.Fatalf("expected timed-out, got out=%q err=%v", out, err)
		}
	})
}

func TestStepRetryDurableBackoffAndNonRetryable(t *testing.T) {
	t.Run("RetrySucceedsOnThirdAttempt", func(t *testing.T) {
		h := durabletest.New(t)
		var attempts atomic.Int32

		wf := sdk.NewWorkflow("flaky-flow", func(ctx *sdk.Context, _ struct{}) (int, error) {
			return sdk.Step(ctx, "flaky-api", func(context.Context) (int, error) {
				n := attempts.Add(1)
				if n < 3 {
					return 0, errors.New("503 service unavailable")
				}
				return 200, nil
			}, sdk.WithRetry(sdk.RetryPolicy{
				MaxAttempts:        3,
				InitialInterval:    10 * time.Second,
				BackoffCoefficient: 2.0,
			}))
		})
		durabletest.Register(h, wf)

		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt, got %d", attempts.Load())
		}

		h.Advance(9 * time.Second)
		if attempts.Load() != 1 {
			t.Fatalf("expected still 1 attempt before 10s, got %d", attempts.Load())
		}

		h.Advance(1 * time.Second)
		if attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", attempts.Load())
		}

		h.Advance(20 * time.Second)
		out, err := handle.Result(context.Background())
		if err != nil || out != 200 {
			t.Fatalf("expected 200, got out=%d err=%v", out, err)
		}
	})

	t.Run("NonRetryableStopsImmediately", func(t *testing.T) {
		h := durabletest.New(t)
		var attempts atomic.Int32

		wf := sdk.NewWorkflow("non-retryable-flow", func(ctx *sdk.Context, _ struct{}) (string, error) {
			_, err := sdk.Step(ctx, "validate-card", func(context.Context) (string, error) {
				attempts.Add(1)
				return "", sdk.NonRetryable(errors.New("card declined"))
			}, sdk.WithRetry(sdk.RetryPolicy{
				MaxAttempts:     5,
				InitialInterval: time.Second,
			}))
			if err != nil {
				return "handled:" + err.Error(), nil
			}
			return "ok", nil
		})
		durabletest.Register(h, wf)

		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()

		out, err := handle.Result(context.Background())
		if err != nil || out != "handled:card declined" {
			t.Fatalf("unexpected result: out=%q err=%v", out, err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected exactly 1 attempt for NonRetryable, got %d", attempts.Load())
		}
	})
}

func TestVersionPrimitiveAndDeterminismReplay(t *testing.T) {
	h := durabletest.New(t)

	wfV1 := sdk.NewWorkflow("evolving-wf", func(ctx *sdk.Context, _ struct{}) (string, error) {
		v := sdk.Version(ctx, "tax-calc", 1, 1)
		if v != 1 {
			t.Errorf("expected version 1, got %d", v)
		}
		a, err := sdk.Step(ctx, "step-a", func(context.Context) (string, error) { return "a1", nil })
		if err != nil {
			return "", err
		}
		sdk.Sleep(ctx, time.Hour)
		b, err := sdk.Step(ctx, "step-b", func(context.Context) (string, error) { return a + "+b1", nil })
		return b, err
	})
	durabletest.Register(h, wfV1)

	handle := durabletest.Start(h, wfV1, struct{}{})
	h.Drain()

	wfV2 := sdk.NewWorkflow("evolving-wf", func(ctx *sdk.Context, _ struct{}) (string, error) {
		v := sdk.Version(ctx, "tax-calc", 1, 2)
		var a string
		var err error
		if v == 1 {
			a, err = sdk.Step(ctx, "step-a", func(context.Context) (string, error) { return "a1", nil })
		} else {
			a, err = sdk.Step(ctx, "step-a-v2", func(context.Context) (string, error) { return "a2", nil })
		}
		if err != nil {
			return "", err
		}
		sdk.Sleep(ctx, time.Hour)
		return sdk.Step(ctx, "step-b", func(context.Context) (string, error) { return a + "+b2", nil })
	})
	durabletest.Register(h, wfV2)

	h.Advance(time.Hour)
	out, err := handle.Result(context.Background())
	if err != nil || out != "a1+b2" {
		t.Fatalf("expected a1+b2, got out=%q err=%v", out, err)
	}

	exported := h.ExportJSON(handle.ID)
	res, err := durabletest.ReplayFromJSON(context.Background(), wfV2, exported)
	if err != nil || !res.Completed {
		t.Fatalf("expected clean ReplayFromJSON with wfV2, got completed=%v err=%v", res.Completed, err)
	}

	wfBroken := sdk.NewWorkflow("evolving-wf", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_ = sdk.Version(ctx, "tax-calc", 2, 2)
		return "", nil
	})
	_, err = durabletest.ReplayFromJSON(context.Background(), wfBroken, exported)
	var detErr *sdk.DeterminismError
	if !errors.As(err, &detErr) {
		t.Fatalf("expected *sdk.DeterminismError, got %v", err)
	}
}

func TestCooperativeCancellationViaHeartbeat(t *testing.T) {
	store := memory.New(storage.RealClock{})
	eng := engine.NewEmbedded(store, engine.Config{
		WorkerID:     "cancel-worker",
		LeaseTTL:     90 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	client := sdk.NewClientFromEngine(eng)

	stepStarted := make(chan struct{})
	stepCanceled := make(chan struct{})

	wf := sdk.NewWorkflow("long-step", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "blocking-work", func(stepCtx context.Context) (string, error) {
			close(stepStarted)
			<-stepCtx.Done()
			close(stepCanceled)
			return "", stepCtx.Err()
		})
	})
	sdk.Register(eng, wf)

	runCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		_ = eng.Run(runCtx)
	}()

	handle, err := sdk.Start(context.Background(), client, wf, struct{}{})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case <-stepStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for step to start")
	}

	if err := client.Cancel(context.Background(), handle.ID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	select {
	case <-stepCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cooperative step cancellation")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ex, _ := handle.Get(context.Background())
		if ex.Status == storage.StatusCanceled {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ex, _ := handle.Get(context.Background())
	if ex.Status != storage.StatusCanceled {
		t.Fatalf("expected StatusCanceled, got %s", ex.Status)
	}

	stopWorker()
	<-workerDone
}
