package durabletest_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type commitRecorder struct {
	storage.Store
	mu  sync.Mutex
	ids []string
}

func (r *commitRecorder) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	r.mu.Lock()
	r.ids = append(r.ids, req.CommitID)
	r.mu.Unlock()
	return r.Store.CommitTurn(ctx, req)
}

func TestEveryCommitGetsFreshCommitID(t *testing.T) {
	h := durabletest.New(t)
	recorder := &commitRecorder{Store: h.Store}
	eng := engine.NewEmbedded(recorder, engine.Config{Clock: h.Clock})
	wf := sdk.NewWorkflow("two-steps", func(ctx *sdk.Context, _ struct{}) (int, error) {
		for _, key := range []string{"a", "b"} {
			if _, err := sdk.Step(ctx, key, func(context.Context) (int, error) { return 1, nil }); err != nil {
				return 0, err
			}
		}
		sdk.Sleep(ctx, time.Minute)
		return 2, nil
	})
	sdk.Register(eng, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	for range 2 {
		if n, err := eng.ProcessOnce(context.Background(), 1); err != nil || n != 1 {
			t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
		}
		h.Clock.Advance(time.Minute)
	}
	if out, err := handle.Result(context.Background()); err != nil || out != 2 {
		t.Fatalf("expected 2, got %d err=%v", out, err)
	}

	seen := map[string]bool{}
	for _, id := range recorder.ids {
		if id == "" || seen[id] {
			t.Fatalf("expected unique non-empty commit IDs, got %q", recorder.ids)
		}
		seen[id] = true
	}
	if len(seen) != 5 {
		t.Fatalf("expected 5 commits, got %d", len(seen))
	}
}

func TestCrashedWorkerExecutionIsRecovered(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("crashy", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", func(context.Context) (string, error) { return "done", nil })
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})

	claimed, err := h.Store.ClaimExecutions(context.Background(), "dead-worker", storage.DefaultQueue, []string{"crashy"}, time.Minute, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("dead worker claim: got %d err=%v", len(claimed), err)
	}
	if n := h.Advance(59 * time.Second); n != 0 {
		t.Fatalf("expected held lease to be respected, processed %d", n)
	}
	h.Advance(time.Second)
	if out, err := handle.Result(context.Background()); err != nil || out != "done" {
		t.Fatalf("expected recovered execution to complete, got %q err=%v", out, err)
	}
}

func TestUnregisteredWorkflowStaysPendingForAnotherWorker(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("new-in-this-deploy", func(*sdk.Context, struct{}) (string, error) { return "ok", nil })
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if ex, err := handle.Get(context.Background()); err != nil || ex.Status != storage.StatusPending {
		t.Fatalf("expected pending, got %s err=%v", ex.Status, err)
	}

	durabletest.Register(h, wf)
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "ok" {
		t.Fatalf("expected ok, got %q err=%v", out, err)
	}
}

func TestStartWithIdempotencyKey(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("order", func(*sdk.Context, struct{}) (string, error) { return "ok", nil })
	durabletest.Register(h, wf)

	first := durabletest.Start(h, wf, struct{}{}, sdk.WithIdempotencyKey("order-1"))
	h.Drain()
	second := durabletest.Start(h, wf, struct{}{}, sdk.WithIdempotencyKey("order-1"))
	if !first.Created || second.Created || first.ID != second.ID {
		t.Fatalf("expected one execution, got first=%+v second=%+v", first, second)
	}
	_, err := sdk.Start(context.Background(), h.Client, wf, struct{}{}, sdk.WithExecutionID("mine"), sdk.WithIdempotencyKey("order-2"))
	if !errors.Is(err, storage.ErrPermanent) {
		t.Fatalf("expected ID plus key to be rejected, got %v", err)
	}
	if err := sdk.Signal(context.Background(), h.Client, first.ID, "late", "go", 1); !errors.Is(err, storage.ErrExecutionFinished) {
		t.Fatalf("expected ErrExecutionFinished, got %v", err)
	}
}

func TestReplaySkipsRetryMarkers(t *testing.T) {
	cancelAndRetry := func(t *testing.T, h *durabletest.Harness, execID string) {
		t.Helper()
		if err := h.Client.Cancel(context.Background(), execID); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := h.Client.Retry(context.Background(), execID); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		h.Drain()
	}

	t.Run("BetweenEveryPrimitive", func(t *testing.T) {
		h := durabletest.New(t)
		flakyCalls := 0
		wf := sdk.NewWorkflow("retried", func(ctx *sdk.Context, _ struct{}) (string, error) {
			sdk.Sleep(ctx, time.Hour)
			version := sdk.Version(ctx, "change", 1, 1)
			if _, err := sdk.Step(ctx, "flaky", func(context.Context) (int, error) {
				flakyCalls++
				if flakyCalls == 1 {
					return 0, errors.New("unavailable")
				}
				return version, nil
			}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Hour})); err != nil {
				return "", err
			}
			return sdk.WaitForEvent[string](ctx, "approval")
		})
		durabletest.Register(h, wf)
		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()

		cancelAndRetry(t, h, handle.ID)
		cancelAndRetry(t, h, handle.ID)
		if ex, _ := handle.Get(context.Background()); ex.Status != storage.StatusWaiting {
			t.Fatalf("expected retry to resume the sleep, got %s (%s)", ex.Status, ex.Error)
		}
		h.Advance(time.Hour)
		cancelAndRetry(t, h, handle.ID)
		cancelAndRetry(t, h, handle.ID)
		durabletest.Signal(h, handle.ID, "sig", "approval", "alice")
		h.Drain()

		if out, err := handle.Result(context.Background()); err != nil || out != "alice" {
			t.Fatalf("expected alice, got %q err=%v", out, err)
		}
		if flakyCalls != 2 {
			t.Fatalf("expected 2 step calls, got %d", flakyCalls)
		}
		expectMarkers(t, h, handle.ID, 4)
		res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(handle.ID))
		if err != nil || !res.Completed || string(res.Output) != `"alice"` {
			t.Fatalf("expected clean JSON replay, got %+v err=%v", res, err)
		}
	})

	t.Run("AfterFailedStep", func(t *testing.T) {
		h := durabletest.New(t)
		calls := 0
		wf := sdk.NewWorkflow("failing", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "charge", func(context.Context) (string, error) { calls++; return "", errors.New("declined") })
		})
		durabletest.Register(h, wf)
		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()
		if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		h.Drain()

		ex, err := handle.Get(context.Background())
		if err != nil || ex.Status != storage.StatusFailed || ex.Error != "declined" || calls != 2 {
			t.Fatalf("expected the step to run and fail again, got status=%s error=%q err=%v", ex.Status, ex.Error, err)
		}
		expectMarkers(t, h, handle.ID, 1)
		res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(handle.ID))
		if err != nil || !res.Completed || res.WorkflowErr == nil || res.WorkflowErr.Error() != "declined" {
			t.Fatalf("expected JSON replay of the failure, got %+v err=%v", res, err)
		}
	})
}

func expectMarkers(t *testing.T, h *durabletest.Harness, execID string, want int) {
	t.Helper()
	journal, err := h.Client.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatalf("LoadJournal: %v", err)
	}
	markers := 0
	for _, ev := range journal {
		if ev.Type == storage.EventRetryMarker {
			markers++
		}
	}
	if markers != want {
		t.Fatalf("expected %d retry markers, got %d in %+v", want, markers, journal)
	}
}
