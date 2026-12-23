package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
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

const crashRecovery = 30 * time.Second

func expectEvents(t *testing.T, h *durabletest.Harness, execID string, want ...storage.EventType) []storage.JournalEvent {
	t.Helper()
	journal, err := h.Client.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatalf("LoadJournal: %v", err)
	}
	matches := len(journal) == len(want)
	for i := range min(len(journal), len(want)) {
		matches = matches && journal[i].Type == want[i]
	}
	if !matches {
		t.Fatalf("expected journal %v, got %+v", want, journal)
	}
	return journal
}

func TestAtMostOnceStepIsNotRepeatedAfterCrash(t *testing.T) {
	h := durabletest.New(t)
	charges := 0
	var seen []error
	wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			charges++
			runtime.Goexit()
			return "", nil
		}, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 5}))
		seen = append(seen, err)
		sdk.Sleep(ctx, time.Minute)
		if errors.Is(err, sdk.ErrOutcomeUnknown) {
			return "check with the provider", nil
		}
		return "", err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectEvents(t, h, handle.ID, storage.EventStepStarted)

	h.Advance(crashRecovery)
	h.Advance(time.Minute)
	if out, err := handle.Result(context.Background()); err != nil || out != "check with the provider" {
		t.Fatalf("expected the workflow to handle the unknown outcome, got %q err=%v", out, err)
	}
	if charges != 1 {
		t.Fatalf("the card was charged %d times", charges)
	}
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown, storage.EventSleepScheduled, storage.EventSleepCompleted)
	if len(seen) != 2 {
		t.Fatalf("expected the error live and on replay, got %v", seen)
	}
	for _, err := range seen {
		var unknown *sdk.OutcomeUnknownError
		if !errors.As(err, &unknown) || unknown.StepKey != "charge" || unknown.Attempt != 1 || err.Error() != seen[0].Error() {
			t.Fatalf("expected the same typed error live and on replay, got %v", seen)
		}
	}
}

func expectUnknownReplay(t *testing.T, h *durabletest.Harness, wf sdk.WorkflowDef[struct{}, string], execID string) {
	t.Helper()
	res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(execID))
	if err != nil || !res.Completed || !errors.Is(res.WorkflowErr, sdk.ErrOutcomeUnknown) {
		t.Fatalf("expected JSON replay to end with the unknown outcome, got %+v err=%v", res, err)
	}
}

func payOnce(charge func(context.Context) (string, error), opts ...sdk.StepOption) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "charge", charge, append(opts, sdk.WithAtMostOnce())...)
	})
}

func TestAtMostOnceStepRetriesErrorsItReturned(t *testing.T) {
	policy := sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Second, BackoffCoefficient: 1})
	started, scheduled := storage.EventStepStarted, storage.EventStepRetryScheduled
	for name, tc := range map[string]struct {
		failures int
		err      error
		calls    int
		status   storage.ExecutionStatus
		journal  []storage.EventType
	}{
		"SucceedsOnThirdAttempt": {2, errors.New("busy"), 3, storage.StatusCompleted, []storage.EventType{started, scheduled, started, scheduled, started, storage.EventStepCompleted}},
		"ExhaustsAttempts":       {9, errors.New("busy"), 3, storage.StatusFailed, []storage.EventType{started, scheduled, started, scheduled, started, storage.EventStepFailed}},
		"NonRetryable":           {9, sdk.NonRetryable(errors.New("declined")), 1, storage.StatusFailed, []storage.EventType{started, storage.EventStepFailed}},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls := 0
			wf := payOnce(func(context.Context) (string, error) {
				calls++
				if calls <= tc.failures {
					return "", tc.err
				}
				return "paid", nil
			}, policy)
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			h.Advance(time.Second)
			h.Advance(time.Second)

			exec, err := handle.Get(context.Background())
			if err != nil || exec.Status != tc.status || calls != tc.calls {
				t.Fatalf("expected %s after %d calls, got %s (%s) after %d err=%v", tc.status, tc.calls, exec.Status, exec.Error, calls, err)
			}
			journal := expectEvents(t, h, handle.ID, tc.journal...)
			for i, ev := range journal {
				if ev.Attempt != i/2+1 {
					t.Fatalf("event %d belongs to attempt %d: %+v", i, ev.Attempt, journal)
				}
			}
			res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(handle.ID))
			if err != nil || !res.Completed || string(res.Output) != string(exec.Output) || calls != tc.calls {
				t.Fatalf("expected a clean JSON replay without calls, got %+v err=%v", res, err)
			}
			var failed *sdk.StepError
			if tc.status == storage.StatusFailed && (!errors.As(res.WorkflowErr, &failed) || errors.Is(res.WorkflowErr, sdk.ErrOutcomeUnknown)) {
				t.Fatalf("expected a known step failure, got %v", res.WorkflowErr)
			}
		})
	}
}

func TestAtMostOnceStepStopsWhenItsSideEffectMayHaveHappened(t *testing.T) {
	waitForTimeout := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", errors.New("connection closed")
	}
	for name, tc := range map[string]struct {
		charge func(context.Context) (string, error)
		reason string
		opts   []sdk.StepOption
	}{
		"Panic":           {func(context.Context) (string, error) { panic("nil receipt") }, "the step panicked: nil receipt", nil},
		"StepTimeout":     {waitForTimeout, "connection closed", []sdk.StepOption{sdk.WithStepTimeout(time.Millisecond)}},
		"OwnDeadline":     {func(context.Context) (string, error) { return "", fmt.Errorf("post: %w", context.DeadlineExceeded) }, "deadline exceeded", nil},
		"OwnCancellation": {func(context.Context) (string, error) { return "", fmt.Errorf("post: %w", context.Canceled) }, "context canceled", nil},
		"DeclaredByStep": {func(context.Context) (string, error) {
			return "", fmt.Errorf("reset by peer: %w", sdk.ErrOutcomeUnknown)
		}, "reset by peer", nil},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls := 0
			var live error
			wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (string, error) {
					calls++
					return tc.charge(stepCtx)
				}, append(tc.opts, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3}))...)
				live = err
				return "", err
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			h.Advance(time.Hour)

			exec, err := handle.Get(context.Background())
			if err != nil || exec.Status != storage.StatusFailed || calls != 1 || !errors.Is(live, sdk.ErrOutcomeUnknown) || !strings.Contains(exec.Error, tc.reason) {
				t.Fatalf("expected one call and an unknown outcome, got %d calls, %s (%s), %v err=%v", calls, exec.Status, exec.Error, live, err)
			}
			expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown)
			recorded := live.Error()
			expectUnknownReplay(t, h, wf, handle.ID)
			if live.Error() != recorded {
				t.Fatalf("replay changed the error from %q to %q", recorded, live)
			}
		})
	}
}

func TestAtMostOnceStepKeepsSuccessAfterItsTimeout(t *testing.T) {
	h := durabletest.New(t)
	wf := payOnce(func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "paid", nil
	}, sdk.WithStepTimeout(time.Millisecond))
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "paid" {
		t.Fatalf("expected the known success to be kept, got %q err=%v", out, err)
	}
}

func TestUnhandledUnknownOutcomeFailsExecutionAndSurvivesOperatorRetry(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := payOnce(func(context.Context) (string, error) {
		calls++
		runtime.Goexit()
		return "", nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	h.Advance(crashRecovery)
	for range 2 {
		exec, err := handle.Get(context.Background())
		if err != nil || exec.Status != storage.StatusFailed || !strings.Contains(exec.Error, "unknown") {
			t.Fatalf("expected a failure naming the unknown outcome, got %s (%s) err=%v", exec.Status, exec.Error, err)
		}
		expectUnknownReplay(t, h, wf, handle.ID)
		if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		h.Drain()
	}
	if calls != 1 {
		t.Fatalf("the step ran %d times", calls)
	}
}

type crashBeforeStep struct {
	engine.NopHooks
}

func (crashBeforeStep) OnStepStart(context.Context, string, string, int) { runtime.Goexit() }

func TestCrashBetweenStartRecordAndStepCountsAsUnknown(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := payOnce(func(context.Context) (string, error) {
		calls++
		return "paid", nil
	})
	crashing := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Hooks: crashBeforeStep{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	sdk.Register(crashing, wf)
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	if n, err := crashing.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
		t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepStarted)
	h.Advance(crashRecovery)
	expectUnknownReplay(t, h, wf, handle.ID)
	if calls != 0 {
		t.Fatalf("the step ran %d times", calls)
	}
}

func TestOrdinaryStepRunsAgainAfterCrashWithoutStartRecord(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	recorder := &commitRecorder{Store: h.Store}
	eng := engine.NewEmbedded(recorder, engine.Config{Clock: h.Clock, LeaseTTL: crashRecovery, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	wf := sdk.NewWorkflow("ordinary", func(ctx *sdk.Context, _ struct{}) (int, error) {
		return sdk.Step(ctx, "work", func(context.Context) (int, error) {
			calls++
			if calls == 1 {
				runtime.Goexit()
			}
			return calls, nil
		})
	})
	sdk.Register(eng, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	for range 2 {
		if n, err := eng.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
			t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
		}
		h.Clock.Advance(crashRecovery)
	}
	if out, err := handle.Result(context.Background()); err != nil || out != 2 || len(recorder.ids) != 2 {
		t.Fatalf("expected a second run and 2 commits, got %d after %d commits err=%v", out, len(recorder.ids), err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepCompleted)
}

func TestChangingAtMostOnceInFlightIsAMismatch(t *testing.T) {
	behaviours := map[string]func(int) (string, error){
		"Crashed": func(int) (string, error) {
			runtime.Goexit()
			return "", nil
		},
		"Completed":       func(int) (string, error) { return "paid", nil },
		"Failed":          func(int) (string, error) { return "", sdk.NonRetryable(errors.New("declined")) },
		"RetryScheduled":  func(int) (string, error) { return "", errors.New("busy") },
		"UnknownRecorded": func(int) (string, error) { return "", context.DeadlineExceeded },
	}
	for name, behave := range behaviours {
		for _, atMostOnceFirst := range []bool{true, false} {
			if !atMostOnceFirst && (name == "Crashed" || name == "UnknownRecorded") {
				continue
			}
			t.Run(fmt.Sprintf("%s/AtMostOnceFirst=%t", name, atMostOnceFirst), func(t *testing.T) {
				h := durabletest.New(t)
				calls := 0
				define := func(atMostOnce bool) sdk.WorkflowDef[struct{}, string] {
					opts := []sdk.StepOption{sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 9, InitialInterval: time.Second})}
					if atMostOnce {
						opts = append(opts, sdk.WithAtMostOnce())
					}
					return sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
						_, _ = sdk.Step(ctx, "charge", func(context.Context) (string, error) {
							calls++
							return behave(calls)
						}, opts...)
						sdk.Sleep(ctx, time.Second)
						return "done", nil
					})
				}
				durabletest.Register(h, define(atMostOnceFirst))
				handle := durabletest.Start(h, define(atMostOnceFirst), struct{}{})
				h.Drain()

				changed := define(!atMostOnceFirst)
				_, err := durabletest.ReplayFromJSON(context.Background(), changed, h.ExportJSON(handle.ID))
				var mismatch *sdk.DeterminismError
				if !errors.As(err, &mismatch) || !strings.Contains(err.Error(), "at-most-once") {
					t.Fatalf("expected JSON replay to name the changed step, got %v", err)
				}
				durabletest.Register(h, changed)
				for range 10 {
					h.Advance(10 * time.Minute)
				}
				if exec, err := handle.Get(context.Background()); err != nil || exec.Status != storage.StatusFailed || !strings.Contains(exec.Error, "determinism violation") || calls != 1 {
					t.Fatalf("expected a mismatch and no second run, got %s (%s) after %d runs err=%v", exec.Status, exec.Error, calls, err)
				}
			})
		}
	}
}

func TestReplayOfStepStarts(t *testing.T) {
	event := func(seq int64, kind storage.EventType, key string) storage.JournalEvent {
		return storage.JournalEvent{Seq: seq, Type: kind, StepKey: key, Attempt: 1, Payload: []byte(`"paid"`)}
	}
	started := event(1, storage.EventStepStarted, "charge")
	for name, tc := range map[string]struct {
		journal   []storage.JournalEvent
		completed bool
		mismatch  bool
	}{
		"StillRunning":            {[]storage.JournalEvent{started}, false, false},
		"RetriedByOperator":       {[]storage.JournalEvent{started, event(2, storage.EventRetryMarker, "")}, false, false},
		"MarkerBeforeOutcome":     {[]storage.JournalEvent{started, event(2, storage.EventRetryMarker, ""), event(3, storage.EventStepCompleted, "charge")}, true, false},
		"AnotherStepStarted":      {[]storage.JournalEvent{event(1, storage.EventStepStarted, "refund")}, false, true},
		"OutcomeOfAnotherStep":    {[]storage.JournalEvent{started, event(2, storage.EventStepCompleted, "refund")}, false, true},
		"UnknownForAnotherStep":   {[]storage.JournalEvent{started, event(2, storage.EventStepOutcomeUnknown, "refund")}, false, true},
		"StartWithoutOutcome":     {[]storage.JournalEvent{started, event(2, storage.EventSleepScheduled, "charge")}, false, true},
		"StartedTwice":            {[]storage.JournalEvent{started, event(2, storage.EventStepStarted, "charge")}, false, true},
		"UnreachedStartAfterStep": {[]storage.JournalEvent{started, event(2, storage.EventStepCompleted, "charge"), event(3, storage.EventStepStarted, "refund")}, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			wf := payOnce(func(context.Context) (string, error) {
				t.Error("replay ran the step")
				return "", nil
			})
			res, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, tc.journal, nil, nil)
			var mismatch *sdk.DeterminismError
			if res.Completed != tc.completed || errors.As(err, &mismatch) != tc.mismatch || err != nil && !tc.mismatch {
				t.Fatalf("expected completed=%t mismatch=%t, got %+v err=%v", tc.completed, tc.mismatch, res, err)
			}
		})
	}
}

func TestCrashOnLastExecutionAttemptFailsBeforeWorkflowSeesUnknownOutcome(t *testing.T) {
	h := durabletest.New(t)
	calls, handled := 0, 0
	wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			calls++
			runtime.Goexit()
			return "", nil
		}, sdk.WithAtMostOnce())
		if errors.Is(err, sdk.ErrOutcomeUnknown) {
			handled++
			return "handled", nil
		}
		return "", err
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(1))
	h.Drain()
	h.Advance(crashRecovery)
	exec, err := handle.Get(context.Background())
	if err != nil || exec.Status != storage.StatusFailed || !strings.Contains(exec.Error, "max execution attempts (1)") || handled != 0 {
		t.Fatalf("expected the crash to exhaust the only attempt, got %s (%s) handled=%d err=%v", exec.Status, exec.Error, handled, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepStarted)

	if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "handled" || handled != 1 || calls != 1 {
		t.Fatalf("expected the retry to surface the unknown outcome without a second run, got %q handled=%d calls=%d err=%v", out, handled, calls, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventRetryMarker, storage.EventStepOutcomeUnknown)
}
