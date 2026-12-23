package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func mustRetry(t *testing.T, h *durabletest.Harness, execID string, opts ...sdk.RetryOption) {
	t.Helper()
	if err := h.Client.Retry(context.Background(), execID, opts...); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	h.Drain()
}

func expectStatus(t *testing.T, h *durabletest.Harness, execID string, want storage.ExecutionStatus) storage.Execution {
	t.Helper()
	exec, err := h.Client.GetExecution(context.Background(), execID)
	if err != nil || exec.Status != want {
		t.Fatalf("expected %s, got %s (%s) err=%v", want, exec.Status, exec.Error, err)
	}
	return exec
}

func expectSameReplay[Out any](t *testing.T, h *durabletest.Harness, wf sdk.WorkflowDef[struct{}, Out], execID string) {
	t.Helper()
	exec, err := h.Client.GetExecution(context.Background(), execID)
	if err != nil {
		t.Fatal(err)
	}
	res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(execID))
	if err != nil {
		t.Fatalf("ReplayFromJSON: %v", err)
	}
	replayedError := ""
	if res.WorkflowErr != nil {
		replayedError = res.WorkflowErr.Error()
	}
	finished := exec.Status == storage.StatusCompleted || exec.Status == storage.StatusFailed
	if res.Completed != finished || string(res.Output) != string(exec.Output) || replayedError != exec.Error {
		t.Fatalf("JSON replay disagrees with the %s execution (output %s, error %q): %+v", exec.Status, exec.Output, exec.Error, res)
	}
}

func expectNeedsConfirmation(t *testing.T, h *durabletest.Harness, execID string, opts ...sdk.RetryOption) *sdk.RepeatNotConfirmedError {
	t.Helper()
	before := h.ExportJSON(execID)
	err := h.Client.Retry(context.Background(), execID, opts...)
	var unconfirmed *sdk.RepeatNotConfirmedError
	if !errors.As(err, &unconfirmed) {
		t.Fatalf("expected the retry to need confirmation, got %v", err)
	}
	if h.Drain() != 0 || string(h.ExportJSON(execID)) != string(before) {
		t.Fatal("the rejected retry changed the execution")
	}
	return unconfirmed
}

func TestRetryRerunsOnlyTheFailedStep(t *testing.T) {
	h := durabletest.New(t)
	reserved, charged, fixed := 0, 0, false
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		reservation, err := sdk.Step(ctx, "reserve", func(context.Context) (string, error) {
			reserved++
			return fmt.Sprint("reservation-", reserved), nil
		})
		if err != nil {
			return "", err
		}
		receipt, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			charged++
			if !fixed {
				return "", sdk.NonRetryable(errors.New("card expired"))
			}
			return "receipt", nil
		})
		return reservation + "/" + receipt, err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	expectSameReplay(t, h, wf, handle.ID)

	fixed = true
	if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
		t.Fatal(err)
	}
	expectSameReplay(t, h, wf, handle.ID)
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "reservation-1/receipt" || reserved != 1 || charged != 2 {
		t.Fatalf("expected only the failed step to run again, got %q reserved=%d charged=%d err=%v", out, reserved, charged, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepCompleted, storage.EventStepFailed, storage.EventRetryMarker, storage.EventStepCompleted)
	expectSameReplay(t, h, wf, handle.ID)
}

type attemptRecorder struct {
	engine.NopHooks
	attempts *[]int
}

func (r attemptRecorder) OnStepStart(_ context.Context, _ string, _ string, attempt int) {
	*r.attempts = append(*r.attempts, attempt)
}

func TestEveryManualRetryGetsTheFullRetryPolicy(t *testing.T) {
	for name, opts := range map[string][]sdk.StepOption{"Ordinary": nil, "AtMostOnce": {sdk.WithAtMostOnce()}} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			var attempts []int
			h.Engine = engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Hooks: attemptRecorder{attempts: &attempts}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			healthy := false
			wf := sdk.NewWorkflow("flaky", func(ctx *sdk.Context, _ struct{}) (string, error) {
				out, err := sdk.Step(ctx, "call", func(context.Context) (string, error) {
					if healthy && attempts[len(attempts)-1] == 3 {
						return "ok", nil
					}
					return "", errors.New("unavailable")
				}, append(opts, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Second, BackoffCoefficient: 4}))...)
				if err != nil {
					return "", err
				}
				sdk.Sleep(ctx, time.Minute)
				return out, nil
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()

			var want []int
			finishPolicy := func() {
				t.Helper()
				for attempt, backoff := range []time.Duration{time.Second, 4 * time.Second} {
					want = append(want, attempt+1)
					expectStatus(t, h, handle.ID, storage.StatusPending)
					expectSameReplay(t, h, wf, handle.ID)
					if h.Advance(backoff-time.Millisecond) != 0 {
						t.Fatalf("attempt %d ran before its backoff of %s", attempt+2, backoff)
					}
					h.Advance(time.Millisecond)
				}
				want = append(want, 3)
				if !reflect.DeepEqual(attempts, want) {
					t.Fatalf("expected attempts %v, got %v", want, attempts)
				}
			}
			finishPolicy()
			for range 3 {
				expectStatus(t, h, handle.ID, storage.StatusFailed)
				expectSameReplay(t, h, wf, handle.ID)
				mustRetry(t, h, handle.ID)
				healthy = len(want) == 9
				finishPolicy()
			}
			h.Advance(time.Minute)
			expectStatus(t, h, handle.ID, storage.StatusCompleted)
			expectSameReplay(t, h, wf, handle.ID)
			if !reflect.DeepEqual(attempts, want) {
				t.Fatalf("a finished step ran again: expected attempts %v, got %v", want, attempts)
			}
		})
	}
}

func TestRetryBetweenAttemptsKeepsTheRunningPolicy(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := sdk.NewWorkflow("flaky", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "call", func(context.Context) (string, error) {
			calls++
			return "", errors.New("unavailable")
		}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Hour}))
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	mustCancel(t, h, handle.ID)
	mustRetry(t, h, handle.ID)
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	if calls != 2 {
		t.Fatalf("expected the interrupted policy to continue with its last attempt, got %d calls", calls)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func mustCancel(t *testing.T, h *durabletest.Harness, execID string) {
	t.Helper()
	if err := h.Client.Cancel(context.Background(), execID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
}

func TestHandledFailureIsReplayedOnceLaterEventsDependOnIt(t *testing.T) {
	h := durabletest.New(t)
	charges, refunds, fixed := 0, 0, false
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, chargeErr := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			charges++
			return "", errors.New("declined")
		})
		sdk.Sleep(ctx, 0)
		refund, err := sdk.Step(ctx, "refund", func(context.Context) (string, error) {
			refunds++
			if !fixed {
				return "", errors.New("unavailable")
			}
			return "refunded", nil
		})
		return fmt.Sprintf("%v, %s", chargeErr, refund), err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	mustRetry(t, h, handle.ID)
	fixed = true
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != "declined, refunded" || charges != 1 || refunds != 3 {
		t.Fatalf("expected the handled failure to be replayed, got %q charges=%d refunds=%d err=%v", out, charges, refunds, err)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestOnlyTheLastOfRepeatedFailuresIsRerun(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := sdk.NewWorkflow("loop", func(ctx *sdk.Context, _ struct{}) (int, error) {
		var err error
		for range 3 {
			var call int
			call, err = sdk.Step(ctx, "poll", func(context.Context) (int, error) {
				calls++
				if calls <= 3 {
					return 0, errors.New("not ready")
				}
				return calls, nil
			})
			if err == nil {
				return call, nil
			}
		}
		return 0, err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != 4 || calls != 4 {
		t.Fatalf("expected one more call, got %d after %d calls err=%v", out, calls, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepFailed, storage.EventFailureHandled, storage.EventStepFailed, storage.EventFailureHandled, storage.EventStepFailed,
		storage.EventRetryMarker, storage.EventStepCompleted)
	expectSameReplay(t, h, wf, handle.ID)
}

func TestSeveralMarkersInARowRerunTheFailedStepOnce(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (int, error) {
		return sdk.Step(ctx, "charge", func(context.Context) (int, error) {
			calls++
			if calls == 1 {
				return 0, errors.New("declined")
			}
			return calls, nil
		})
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	for range 3 {
		if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
			t.Fatal(err)
		}
		mustCancel(t, h, handle.ID)
	}
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != 2 || calls != 2 {
		t.Fatalf("expected one more run, got %d after %d calls err=%v", out, calls, err)
	}
	expectMarkers(t, h, handle.ID, 4)
	expectSameReplay(t, h, wf, handle.ID)
}

func TestRetryAfterFailureOutsideAStepKeepsStepResults(t *testing.T) {
	const crashAttempts = 2
	for name, tc := range map[string]struct {
		fail   func(ctx *sdk.Context) error
		settle func(h *durabletest.Harness, execID string)
		status storage.ExecutionStatus
	}{
		"WorkflowError": {fail: func(*sdk.Context) error { return errors.New("rejected") }, status: storage.StatusFailed},
		"Panic":         {fail: func(*sdk.Context) error { panic("nil order") }, status: storage.StatusFailed},
		"PoisonPill": {fail: func(*sdk.Context) error { runtime.Goexit(); return nil }, status: storage.StatusFailed, settle: func(h *durabletest.Harness, _ string) {
			for range crashAttempts {
				h.Advance(crashRecovery)
			}
		}},
		"Mismatch": {fail: func(ctx *sdk.Context) error { sdk.Version(ctx, "", 1, 1); return nil }, status: storage.StatusFailed, settle: func(h *durabletest.Harness, _ string) {
			for range crashAttempts {
				h.Advance(time.Hour)
			}
		}},
		"Canceled": {fail: func(ctx *sdk.Context) error { sdk.Sleep(ctx, time.Hour); return nil }, status: storage.StatusCanceled, settle: func(h *durabletest.Harness, execID string) {
			_ = h.Client.Cancel(context.Background(), execID)
			h.Advance(time.Hour)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls, broken := 0, true
			wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (int, error) {
				call, err := sdk.Step(ctx, "reserve", func(context.Context) (int, error) { calls++; return calls, nil })
				if err != nil {
					return 0, err
				}
				if broken || name == "Canceled" {
					if err := tc.fail(ctx); err != nil {
						return 0, err
					}
				}
				return call, nil
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(crashAttempts))
			h.Drain()
			if tc.settle != nil {
				tc.settle(h, handle.ID)
			}
			expectStatus(t, h, handle.ID, tc.status)
			broken = false
			mustRetry(t, h, handle.ID)
			if out, err := handle.Result(context.Background()); err != nil || out != 1 || calls != 1 {
				t.Fatalf("expected the retry to resume after the finished step, got %d after %d calls err=%v", out, calls, err)
			}
			expectSameReplay(t, h, wf, handle.ID)
		})
	}
}

func TestUnknownOutcomeIsRepeatedOnlyWithConfirmation(t *testing.T) {
	for name, tc := range map[string]struct {
		charge      func() (string, error)
		maxAttempts int
		settled     []storage.EventType
	}{
		"Recorded":  {func() (string, error) { return "", sdk.ErrOutcomeUnknown }, 5, []storage.EventType{storage.EventStepStarted, storage.EventStepOutcomeUnknown}},
		"StartOnly": {func() (string, error) { runtime.Goexit(); return "", nil }, 1, []storage.EventType{storage.EventStepStarted}},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls, healthy := 0, false
			wf := payOnce(func(context.Context) (string, error) {
				calls++
				if healthy {
					return "paid", nil
				}
				return tc.charge()
			}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3}))
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(tc.maxAttempts))
			h.Drain()
			h.Advance(crashRecovery)
			expectStatus(t, h, handle.ID, storage.StatusFailed)
			journal := append([]storage.EventType(nil), tc.settled...)
			expectEvents(t, h, handle.ID, journal...)

			first := expectNeedsConfirmation(t, h, handle.ID)
			if first.StepKey != "charge" || first.StartSeq != 1 || first.Attempt != 1 || first.ResultLost {
				t.Fatalf("the rejection does not identify the step: %+v", first)
			}
			mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(first.StartSeq))
			h.Advance(crashRecovery)
			if calls != 2 {
				t.Fatalf("expected the confirmed retry to run the step once more, got %d calls", calls)
			}
			journal = append(append(journal, storage.EventRetryMarker), tc.settled...)
			expectEvents(t, h, handle.ID, journal...)
			expectStatus(t, h, handle.ID, storage.StatusFailed)

			second := expectNeedsConfirmation(t, h, handle.ID)
			if second.StartSeq != int64(len(tc.settled)+2) {
				t.Fatalf("expected the second start to need its own confirmation, got %+v", second)
			}
			expectNeedsConfirmation(t, h, handle.ID, sdk.WithConfirmedRepeat(first.StartSeq))
			healthy = true
			mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(second.StartSeq))
			if out, err := handle.Result(context.Background()); err != nil || out != "paid" || calls != 3 {
				t.Fatalf("expected the second confirmation to finish the payment, got %q after %d calls err=%v", out, calls, err)
			}
			expectSameReplay(t, h, wf, handle.ID)
		})
	}
}

func TestConfirmedRepeatOfAStartWithoutOutcomeGetsTheFullRetryPolicy(t *testing.T) {
	h := durabletest.New(t)
	var attempts []int
	h.Engine = engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Hooks: attemptRecorder{attempts: &attempts}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	wf := payOnce(func(context.Context) (string, error) {
		if len(attempts) == 2 {
			runtime.Goexit()
		}
		return "", errors.New("busy")
	}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Second}))
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(1))
	h.Drain()
	h.Advance(time.Second)
	h.Advance(crashRecovery)
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepRetryScheduled, storage.EventStepStarted)
	mustRetry(t, h, handle.ID, sdk.WithConfirmedRepeat(3))
	h.Advance(time.Minute)
	h.Advance(time.Minute)
	if want := []int{1, 2, 1, 2, 3}; !reflect.DeepEqual(attempts, want) {
		t.Fatalf("expected attempts %v, got %v", want, attempts)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestConfirmationSurvivesCancellationBeforeTheRepeat(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := payOnce(func(context.Context) (string, error) {
		calls++
		if calls == 1 {
			return "", sdk.ErrOutcomeUnknown
		}
		return "paid", nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if err := h.Client.Retry(context.Background(), handle.ID, sdk.WithConfirmedRepeat(1)); err != nil {
		t.Fatal(err)
	}
	mustCancel(t, h, handle.ID)
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != "paid" || calls != 2 {
		t.Fatalf("expected the confirmed step to run once more, got %q after %d calls err=%v", out, calls, err)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestHandledUnknownOutcomeDoesNotBlockRetry(t *testing.T) {
	h := durabletest.New(t)
	calls, broken := 0, true
	wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			calls++
			return "", sdk.ErrOutcomeUnknown
		}, sdk.WithAtMostOnce())
		sdk.Sleep(ctx, 0)
		if broken {
			return "", errors.New("ledger offline")
		}
		return fmt.Sprint(errors.Is(err, sdk.ErrOutcomeUnknown)), nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	broken = false
	mustRetry(t, h, handle.ID)
	if out, err := handle.Result(context.Background()); err != nil || out != "true" || calls != 1 {
		t.Fatalf("expected the handled unknown outcome to be replayed, got %q after %d calls err=%v", out, calls, err)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestReplayOfRetryMarkers(t *testing.T) {
	event := func(kind storage.EventType) storage.JournalEvent {
		return storage.JournalEvent{Type: kind, StepKey: "charge", Attempt: 1, Payload: []byte(`"paid"`), Error: "recorded"}
	}
	marker := func(payload string) storage.JournalEvent {
		return storage.JournalEvent{Type: storage.EventRetryMarker, StepKey: "retry", Payload: []byte(payload)}
	}
	started, unknown, completed := event(storage.EventStepStarted), event(storage.EventStepOutcomeUnknown), event(storage.EventStepCompleted)
	confirming, plain := marker(`{"confirmed_start":1}`), marker("")
	for name, tc := range map[string]struct {
		journal []storage.JournalEvent
		want    string
	}{
		"ConfirmedStartIsRepeated":       {[]storage.JournalEvent{started, confirming}, "unfinished"},
		"ConfirmedUnknownIsRepeated":     {[]storage.JournalEvent{started, unknown, confirming}, "unfinished"},
		"ConfirmedRepeatCompleted":       {[]storage.JournalEvent{started, unknown, confirming, plain, started, completed}, "completed"},
		"RepeatHasItsOwnUnknownOutcome":  {[]storage.JournalEvent{started, unknown, confirming, started, unknown}, "unknown"},
		"UnconfirmedUnknownStaysUnknown": {[]storage.JournalEvent{started, unknown, plain}, "unknown"},
		"OtherStartConfirmed":            {[]storage.JournalEvent{started, unknown, marker(`{"confirmed_start":2}`)}, "unknown"},
		"CorruptConfirmation":            {[]storage.JournalEvent{started, unknown, marker(`{`)}, "unknown"},
		"OldConfirmationOfALaterStart":   {[]storage.JournalEvent{started, unknown, confirming, started, unknown, confirming}, "unknown"},
		"UnrecognizedEvent":              {[]storage.JournalEvent{started, unknown, {Type: "from_a_newer_version"}}, "mismatch"},
	} {
		t.Run(name, func(t *testing.T) {
			journal := append([]storage.JournalEvent(nil), tc.journal...)
			for i := range journal {
				journal[i].Seq = int64(i + 1)
			}
			wf := payOnce(func(context.Context) (string, error) {
				t.Error("replay ran the step")
				return "", nil
			})
			res, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, journal, nil, nil)
			got := "unfinished"
			var mismatch *sdk.DeterminismError
			switch {
			case errors.As(err, &mismatch):
				got = "mismatch"
			case err != nil:
				t.Fatal(err)
			case errors.Is(res.WorkflowErr, sdk.ErrOutcomeUnknown):
				got = "unknown"
			case res.Completed:
				got = "completed"
			}
			if got != tc.want {
				t.Fatalf("expected %s, got %s: %+v err=%v", tc.want, got, res, err)
			}
		})
	}
}
