package durabletest_test

import (
	"context"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func convert(calls *int, results []float64, opts ...sdk.StepOption) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("convert", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(context.Context) (float64, error) {
			*calls++
			return results[*calls-1], nil
		}, append(opts, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 5, InitialInterval: time.Second}))...)
		if err != nil {
			return "swallowed", nil
		}
		return "charged", nil
	})
}

func expectUnencodableResult(t *testing.T, h *durabletest.Harness, wf sdk.WorkflowDef[struct{}, string], execID string) {
	t.Helper()
	exec := expectStatus(t, h, execID, storage.StatusFailed)
	if !strings.Contains(exec.Error, `"charge"`) || !strings.Contains(exec.Error, "NaN") {
		t.Fatalf("expected the failure to name the step and the encoding error, got %q", exec.Error)
	}
	expectSameReplay(t, h, wf, execID)
}

func TestUnencodableAtMostOnceResultIsRepeatedOnlyWithConfirmation(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := convert(&calls, []float64{math.NaN(), 1}, sdk.WithAtMostOnce())
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	h.Advance(time.Hour)
	expectUnencodableResult(t, h, wf, handle.ID)

	unconfirmed := expectNeedsConfirmation(t, h, handle.ID)
	h.Drain()
	if !unconfirmed.ResultLost || calls != 1 {
		t.Fatalf("expected one known side effect without confirmation, got %d and %+v", calls, unconfirmed)
	}
	mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(unconfirmed.StartSeq))
	if out, err := handle.Result(context.Background()); err != nil || out != "charged" || calls != 2 {
		t.Fatalf("expected the confirmed repeat to complete, got %q after %d calls err=%v", out, calls, err)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestUnencodableAtMostOnceResultIsKnownEvenAfterItsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := durabletest.New(t)
		wf := sdk.NewWorkflow("slow", func(ctx *sdk.Context, _ struct{}) (string, error) {
			_, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (float64, error) {
				<-stepCtx.Done()
				return math.NaN(), nil
			}, sdk.WithAtMostOnce(), sdk.WithStepTimeout(time.Second))
			return "", err
		})
		durabletest.Register(h, wf)
		handle := durabletest.Start(h, wf, struct{}{})
		h.Drain()
		expectUnencodableResult(t, h, wf, handle.ID)
		if unconfirmed := expectNeedsConfirmation(t, h, handle.ID); !unconfirmed.ResultLost {
			t.Fatalf("expected the outcome to be known, got %+v", unconfirmed)
		}
	})
}

func TestUnencodableOrdinaryResultFailsTheExecutionUntilRetried(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := convert(&calls, []float64{math.NaN(), 1})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	h.Advance(time.Hour)
	expectUnencodableResult(t, h, wf, handle.ID)
	if calls != 1 {
		t.Fatalf("the retry policy repeated a step that succeeded: %d calls", calls)
	}
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != "charged" || calls != 2 {
		t.Fatalf("expected a plain retry to repeat an ordinary step, got %q after %d calls err=%v", out, calls, err)
	}
}
