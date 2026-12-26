package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func expectJournalTypes(t *testing.T, h *durabletest.Harness, id string, want ...storage.EventType) {
	t.Helper()
	journal, err := h.Client.LoadJournal(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var got []storage.EventType
	for _, ev := range journal {
		got = append(got, ev.Type)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("expected journal %v, got %v", want, got)
	}
}

func handlesUnknown(calls *int, charge func(context.Context) (string, error), opts ...sdk.StepOption) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (string, error) {
			*calls++
			return charge(stepCtx)
		}, append(opts, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 5}))...)
		if errors.Is(err, sdk.ErrOutcomeUnknown) {
			return "handled", nil
		}
		return "swallowed", nil
	})
}

func crashInStep(context.Context) (string, error) {
	runtime.Goexit()
	return "", nil
}

func TestOversizedAtMostOnceResultIsAKnownFailure(t *testing.T) {
	const limit = 10
	for name, tc := range map[string]struct {
		opts      []sdk.StepOption
		interrupt func(h *durabletest.Harness, id string, shutdown func())
		status    storage.ExecutionStatus
	}{
		"Uninterrupted":  {status: storage.StatusFailed},
		"AfterTimeout":   {opts: []sdk.StepOption{sdk.WithStepTimeout(time.Second)}, interrupt: func(*durabletest.Harness, string, func()) {}, status: storage.StatusFailed},
		"WhileCanceled":  {interrupt: func(h *durabletest.Harness, id string, _ func()) { _ = h.Client.Cancel(context.Background(), id) }, status: storage.StatusCanceled},
		"DuringShutdown": {interrupt: func(_ *durabletest.Harness, _ string, shutdown func()) { shutdown() }, status: storage.StatusPending},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := durabletest.New(t)
				eng := limitedEngine(h, engine.Limits{MaxPayloadBytes: limit})
				ctx, shutdown := context.WithCancel(context.Background())
				defer shutdown()
				calls := 0
				wf := handlesUnknown(&calls, func(stepCtx context.Context) (string, error) {
					if tc.interrupt != nil {
						tc.interrupt(h, "pay-1", shutdown)
						<-stepCtx.Done()
					}
					return jsonOfSize(limit + 1), nil
				}, tc.opts...)
				sdk.Register(eng, wf)
				handle := mustStart(t, eng, wf, "pay-1")
				if n, err := eng.ProcessOnce(ctx, 1); n != 1 || err != nil {
					t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
				}
				expectJournalTypes(t, h, handle.ID, storage.EventStepStarted, storage.EventStepResultLost)
				live := mustGet(t, handle)
				if live.Status != tc.status {
					t.Fatalf("expected %s, got %s (%s)", tc.status, live.Status, live.Error)
				}
				if live.Status.IsTerminal() {
					expectLostResult(t, h, handle.ID)
				}
				h.Clock.Advance(time.Hour)
				processAll(t, eng)

				settled := mustGet(t, handle)
				if live.Status.IsTerminal() && !reflect.DeepEqual(settled, live) {
					t.Fatalf("the rejected retry changed the execution from %+v to %+v", live, settled)
				}
				var tooLarge *sdk.PayloadTooLargeError
				res := mustReplay(t, h, wf, handle.ID)
				if settled.Status == storage.StatusFailed {
					expectFailure(t, settled, `step "charge"`, "11", "10", res.WorkflowErr.Error())
				}
				if !res.Completed || !errors.As(res.WorkflowErr, &tooLarge) || errors.Is(res.WorkflowErr, sdk.ErrOutcomeUnknown) {
					t.Fatalf("expected JSON replay of the oversized failure, got %+v", res)
				}
				if calls != 1 {
					t.Fatalf("the step ran %d times", calls)
				}
			})
		})
	}
}

func expectLostResult(t *testing.T, h *durabletest.Harness, id string) {
	t.Helper()
	var unconfirmed *sdk.RepeatNotConfirmedError
	if err := h.Client.Retry(context.Background(), id); !errors.As(err, &unconfirmed) || !unconfirmed.ResultLost || unconfirmed.StartSeq != 1 {
		t.Fatalf("expected a plain retry to be rejected because the step succeeded, got %v", err)
	}
}

func TestOversizedAtMostOnceResultIsRepeatedOnlyWithConfirmation(t *testing.T) {
	h := durabletest.New(t)
	eng := limitedEngine(h, engine.Limits{MaxPayloadBytes: 20})
	calls := 0
	wf := handlesUnknown(&calls, func(context.Context) (string, error) {
		if calls == 1 {
			return jsonOfSize(21), nil
		}
		return "small", nil
	})
	sdk.Register(eng, wf)
	handle := mustStart(t, eng, wf, "pay-1")
	processAll(t, eng)
	expectLostResult(t, h, handle.ID)
	if err := h.Client.Retry(context.Background(), handle.ID, sdk.WithConfirmedRepeat(1)); err != nil {
		t.Fatal(err)
	}
	processAll(t, eng)
	if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted || calls != 2 {
		t.Fatalf("expected the confirmed repeat to complete, got %s (%s) after %d calls", exec.Status, exec.Error, calls)
	}
	expectJournalTypes(t, h, handle.ID, storage.EventStepStarted, storage.EventStepResultLost, storage.EventRetryMarker, storage.EventStepStarted, storage.EventStepCompleted)
	if res := mustReplay(t, h, wf, handle.ID); !res.Completed || res.WorkflowErr != nil {
		t.Fatalf("expected JSON replay to complete, got %+v", res)
	}
}

func TestOversizedAtMostOnceResultAfterLeaseLossIsUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := durabletest.New(t)
		eng := limitedEngine(h, engine.Limits{MaxPayloadBytes: 10})
		calls := 0
		wf := handlesUnknown(&calls, func(stepCtx context.Context) (string, error) {
			h.Clock.Advance(leaseTTL)
			if recovered, err := h.Store.RecoverExpired(context.Background(), storage.DefaultQueue, 1); len(recovered) != 1 || err != nil {
				t.Errorf("RecoverExpired: recovered %+v err=%v", recovered, err)
			}
			<-stepCtx.Done()
			return jsonOfSize(11), nil
		})
		sdk.Register(eng, wf)
		handle := mustStart(t, eng, wf, "pay-1")
		processAll(t, eng)
		if out, err := handle.Result(context.Background()); err != nil || out != "handled" || calls != 1 {
			t.Fatalf("expected an unknown outcome after one run, got %q calls=%d err=%v", out, calls, err)
		}
		expectJournalTypes(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
	})
}

func TestResumedAtMostOnceStepHasRoomForItsOutcome(t *testing.T) {
	h := durabletest.New(t)
	eng := limitedEngine(h, engine.Limits{MaxJournalEvents: 2})
	calls := 0
	wf := handlesUnknown(&calls, crashInStep)
	sdk.Register(eng, wf)
	handle := mustStart(t, eng, wf, "pay-1")
	processAll(t, eng)
	h.Clock.Advance(leaseTTL)
	processAll(t, eng)
	if out, err := handle.Result(context.Background()); err != nil || out != "handled" || calls != 1 {
		t.Fatalf("expected the outcome to fit, got %q calls=%d err=%v", out, calls, err)
	}
	expectJournalTypes(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
}

func TestConfirmedRepeatWaitsForJournalRoom(t *testing.T) {
	h := durabletest.New(t)
	limited := limitedEngine(h, engine.Limits{MaxJournalEvents: 3})
	calls := 0
	wf := handlesUnknown(&calls, func(ctx context.Context) (string, error) {
		if calls == 1 {
			return crashInStep(ctx)
		}
		return "paid", nil
	})
	sdk.Register(limited, wf)
	handle := mustStart(t, limited, wf, "pay-1", sdk.WithMaxAttempts(1))
	processAll(t, limited)
	h.Clock.Advance(leaseTTL)
	processAll(t, limited)
	retry := func(eng *engine.Engine, opts ...sdk.RetryOption) {
		t.Helper()
		if err := h.Client.Retry(context.Background(), handle.ID, opts...); err != nil {
			t.Fatal(err)
		}
		processAll(t, eng)
	}
	retry(limited, sdk.WithConfirmedRepeat(1))
	expectJournalTypes(t, h, handle.ID, storage.EventStepStarted, storage.EventRetryMarker)
	expectFailure(t, mustGet(t, handle), "limit of 3 events", "needs 2 more", `step "charge"`)
	if calls != 1 {
		t.Fatalf("the step ran %d times without room for its events", calls)
	}

	raised := limitedEngine(h, engine.Limits{MaxJournalEvents: 5})
	sdk.Register(raised, wf)
	retry(raised)
	if out, err := handle.Result(context.Background()); err != nil || out != "swallowed" || calls != 2 {
		t.Fatalf("expected the confirmation to hold until a higher limit has room for the repeat, got %q calls=%d err=%v", out, calls, err)
	}
}

func TestUnknownOutcomeWithoutJournalRoomFailsWithoutRunningTheStep(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := handlesUnknown(&calls, crashInStep)
	first, lowered := limitedEngine(h, engine.Limits{MaxJournalEvents: 2}), limitedEngine(h, engine.Limits{MaxJournalEvents: 1})
	sdk.Register(first, wf)
	sdk.Register(lowered, wf)
	handle := mustStart(t, first, wf, "pay-1")
	processAll(t, first)
	h.Clock.Advance(leaseTTL)
	processAll(t, lowered)
	expectFailure(t, mustGet(t, handle), "limit of 1 events", `the unknown outcome of step "charge"`)
	expectJournalTypes(t, h, handle.ID, storage.EventStepStarted)
	if calls != 1 {
		t.Fatalf("the step ran %d times", calls)
	}
}

func TestUnknownOutcomeReasonIsBounded(t *testing.T) {
	const limit = 16384
	huge := "bad\x00\xff" + strings.Repeat("é", 1<<20)
	for name, charge := range map[string]func(context.Context) (string, error){
		"Declared": func(context.Context) (string, error) { return "", fmt.Errorf("%s: %w", huge, sdk.ErrOutcomeUnknown) },
		"Panic":    func(context.Context) (string, error) { panic(huge) },
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			var seen []*sdk.OutcomeUnknownError
			wf := sdk.NewWorkflow("noisy", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, err := sdk.Step(ctx, "charge", charge, sdk.WithAtMostOnce())
				var unknown *sdk.OutcomeUnknownError
				if !errors.As(err, &unknown) {
					t.Errorf("expected an unknown outcome, got %v", err)
					return "", err
				}
				seen = append(seen, unknown)
				sdk.Sleep(ctx, time.Minute)
				return "", err
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			h.Advance(time.Minute)
			mustReplay(t, h, wf, handle.ID)
			exec := mustGet(t, handle)
			expectFailure(t, exec, "unknown", "[truncated from ")
			if len(seen) != 3 || *seen[0] != *seen[1] || *seen[0] != *seen[2] {
				t.Fatal("the unknown outcome differs between live run, replay, and JSON replay")
			}
			if len(seen[0].Reason) > limit || len(exec.Error) > limit || !utf8.ValidString(seen[0].Reason) || strings.Contains(seen[0].Reason, "\x00") {
				t.Fatalf("unbounded or unstorable text: reason of %d bytes, error of %d bytes", len(seen[0].Reason), len(exec.Error))
			}
		})
	}
}
