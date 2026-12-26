package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

func jsonOfSize(encodedBytes int) string {
	return strings.Repeat("x", encodedBytes-len(`""`))
}

func limitedEngine(h *durabletest.Harness, limits engine.Limits) *engine.Engine {
	cfg := quietConfig(h.Clock)
	cfg.Limits = limits
	return engine.NewEmbedded(h.Store, cfg)
}

func processAll(t *testing.T, eng *engine.Engine) {
	t.Helper()
	for {
		n, err := eng.ProcessOnce(context.Background(), 1)
		if err != nil {
			t.Fatalf("ProcessOnce: %v", err)
		}
		if n == 0 {
			return
		}
	}
}

func expectFailure(t *testing.T, exec storage.Execution, wantText ...string) {
	t.Helper()
	if exec.Status != storage.StatusFailed {
		t.Fatalf("expected failed, got %s (%s)", exec.Status, exec.Error)
	}
	for _, text := range wantText {
		if !strings.Contains(exec.Error, text) {
			t.Fatalf("expected %q in %q", text, exec.Error)
		}
	}
}

func mustReplay(t *testing.T, h *durabletest.Harness, wf sdk.WorkflowDef[struct{}, string], id string) engine.ReplayResult {
	t.Helper()
	res, err := durabletest.ReplayFromJSON(context.Background(), wf, h.ExportJSON(id))
	if err != nil {
		t.Fatalf("Replay(%s): %v", id, err)
	}
	return res
}

func TestStepResultLimit(t *testing.T) {
	const limit = 262144
	for name, size := range map[string]int{"AtLimit": limit, "OverLimit": limit + 1} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			calls, swallowed := 0, false
			wf := sdk.NewWorkflow("export", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, err := sdk.Step(ctx, "render", func(context.Context) (string, error) {
					calls++
					return jsonOfSize(size), nil
				}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 5}))
				swallowed = err != nil
				return "done", nil
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()

			if size == limit {
				if out, err := handle.Result(context.Background()); err != nil || out != "done" {
					t.Fatalf("a result at the limit must be accepted, got %q err=%v", out, err)
				}
				return
			}
			failed := mustGet(t, handle)
			expectFailure(t, failed, `step "render"`, "262145", "262144")
			res := mustReplay(t, h, wf, handle.ID)
			var tooLarge *engine.PayloadTooLargeError
			if !res.Completed || !errors.As(res.WorkflowErr, &tooLarge) || res.WorkflowErr.Error() != failed.Error {
				t.Fatalf("expected the replay to fail like the live run, got %+v", res)
			}

			if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
				t.Fatal(err)
			}
			h.Advance(time.Hour)
			if retried := mustGet(t, handle); retried.Status != storage.StatusFailed || retried.Error != failed.Error {
				t.Fatalf("expected the same failure after a retry, got %s: %s", retried.Status, retried.Error)
			}
			if calls != 2 || swallowed {
				t.Fatalf("expected one run per retry whose failure the workflow cannot swallow, got calls=%d swallowed=%v", calls, swallowed)
			}

			raised := limitedEngine(h, engine.Limits{MaxPayloadBytes: limit + 1})
			sdk.Register(raised, wf)
			if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
				t.Fatal(err)
			}
			processAll(t, raised)
			if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted || calls != 3 {
				t.Fatalf("expected a retry under a higher limit to complete, got %s calls=%d", exec.Status, calls)
			}
		})
	}
}

func TestOversizedStepResultIsNotRerunAfterACrashBeforeTheFailureIsRecorded(t *testing.T) {
	h := durabletest.New(t)
	faults := storagetest.NewFaultyStore(h.Store)
	cfg := quietConfig(h.Clock)
	cfg.Limits.MaxPayloadBytes = 10
	cfg.ShutdownCancelTimeout = time.Millisecond
	eng := engine.NewEmbedded(faults, cfg)
	calls := 0
	wf := sdk.NewWorkflow("crashing", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "render", func(context.Context) (string, error) {
			calls++
			return jsonOfSize(11), nil
		})
	})
	sdk.Register(eng, wf)
	handle := mustStart(t, eng, wf, "crashing-1")
	ctx, crash := context.WithCancel(context.Background())
	defer crash()
	held := faults.Hold(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: 1})
	go func() {
		_ = held.Wait(context.Background(), 1)
		crash()
	}()
	if _, err := eng.ProcessOnce(ctx, 1); err == nil {
		t.Fatal("expected the worker to abandon the execution")
	}
	if exec := mustGet(t, handle); exec.Status != storage.StatusRunning {
		t.Fatalf("expected an abandoned lease, got %s", exec.Status)
	}

	h.Clock.Advance(leaseTTL)
	other := limitedEngine(h, engine.Limits{})
	sdk.Register(other, wf)
	processAll(t, other)
	expectFailure(t, mustGet(t, handle), `step "render"`, "11", "10")
	if calls != 1 {
		t.Fatalf("the step ran %d times", calls)
	}
}

func TestOutputLimit(t *testing.T) {
	const limit = 262144
	h := durabletest.New(t)
	size := limit
	calls := 0
	wf := sdk.NewWorkflow("report", func(ctx *sdk.Context, _ struct{}) (string, error) {
		if _, err := sdk.Step(ctx, "work", func(context.Context) (int, error) { calls++; return 1, nil }); err != nil {
			return "", err
		}
		return jsonOfSize(size), nil
	})
	durabletest.Register(h, wf)
	atLimit := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if exec := mustGet(t, atLimit); exec.Status != storage.StatusCompleted || len(exec.Output) != limit {
		t.Fatalf("an output at the limit must be accepted, got %s: %s", exec.Status, exec.Error)
	}

	size++
	over := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	failed := mustGet(t, over)
	expectFailure(t, failed, `output of workflow "report"`, "262145", "262144")
	if len(failed.Output) != 0 {
		t.Fatalf("stored %d bytes of an oversized output", len(failed.Output))
	}

	raised := limitedEngine(h, engine.Limits{MaxPayloadBytes: limit + 1})
	sdk.Register(raised, wf)
	if err := h.Client.Retry(context.Background(), over.ID); err != nil {
		t.Fatal(err)
	}
	processAll(t, raised)
	if exec := mustGet(t, over); exec.Status != storage.StatusCompleted || calls != 2 {
		t.Fatalf("expected a retry under a higher limit to finish without re-running steps, got %s calls=%d", exec.Status, calls)
	}
}

func TestLoweredPayloadLimitAcceptsRecordedData(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("long-lived", func(ctx *sdk.Context, _ struct{}) (string, error) {
		big, err := sdk.Step(ctx, "big", func(context.Context) (string, error) { return jsonOfSize(1000), nil })
		if err != nil {
			return "", err
		}
		first, err := sdk.WaitForEvent[string](ctx, "part")
		if err != nil {
			return "", err
		}
		sdk.Sleep(ctx, time.Hour)
		second, err := sdk.WaitForEvent[string](ctx, "part")
		if err != nil || len(big)+len(first)+len(second) != 3*998 {
			return "", errors.Join(err, errors.New("recorded data changed"))
		}
		return "ok", nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	durabletest.Signal(h, handle.ID, "1", "part", jsonOfSize(1000))
	durabletest.Signal(h, handle.ID, "2", "part", jsonOfSize(1000))
	h.Drain()

	h.Clock.Advance(time.Hour)
	lowered := limitedEngine(h, engine.Limits{MaxPayloadBytes: 10})
	sdk.Register(lowered, wf)
	processAll(t, lowered)
	if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted {
		t.Fatalf("expected recorded data to stay usable, got %s: %s", exec.Status, exec.Error)
	}
}

func TestErrorTextIsBounded(t *testing.T) {
	const limit = 16384
	texts := map[string]struct {
		text      string
		truncated bool
	}{
		"AtLimit":     {strings.Repeat("x", limit), false},
		"OverLimit":   {strings.Repeat("x", limit+1), true},
		"MultiByte":   {"x" + strings.Repeat("\u00e9", limit), true},
		"FourBytes":   {"xyz" + strings.Repeat("\U0001F600", limit), true},
		"InvalidUTF8": {"bad: " + strings.Repeat("\xff", 5*limit), true},
		"NULs":        {strings.Repeat("\x00", limit), true},
		"Huge":        {strings.Repeat("y", 8<<20), true},
	}
	for name, tc := range texts {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			var seen []string
			wf := sdk.NewWorkflow("noisy", func(ctx *sdk.Context, _ struct{}) (string, error) {
				_, err := sdk.Step(ctx, "call", func(context.Context) (string, error) { return "", errors.New(tc.text) },
					sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Second}))
				seen = append(seen, err.Error())
				sdk.Sleep(ctx, time.Minute)
				return "", err
			})
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			h.Drain()
			h.Advance(time.Second)
			h.Advance(time.Minute)

			exec := mustGet(t, handle)
			expectFailure(t, exec)
			if len(seen) != 2 || seen[0] != seen[1] || exec.Error != seen[0] {
				t.Fatal("live, replayed, and recorded error text differ")
			}
			if len(exec.Error) > limit || !utf8.ValidString(exec.Error) {
				t.Fatalf("error text of %d bytes is unbounded or not UTF-8", len(exec.Error))
			}
			if strings.Contains(exec.Error, "[truncated from ") != tc.truncated {
				t.Fatalf("expected truncated=%v, got ending %q", tc.truncated, exec.Error[max(0, len(exec.Error)-60):])
			}
			if !tc.truncated && exec.Error != tc.text {
				t.Fatal("text within the limit was changed")
			}
			journal, err := h.Client.LoadJournal(context.Background(), handle.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, ev := range journal {
				if len(ev.Error) > limit {
					t.Fatalf("%s recorded %d bytes of error text", ev.Type, len(ev.Error))
				}
			}
			if res := mustReplay(t, h, wf, handle.ID); res.WorkflowErr == nil || res.WorkflowErr.Error() != exec.Error {
				t.Fatal("exported replay produced different error text")
			}
		})
	}
}

type journalWatcher struct {
	storage.Store
	longest int64
}

func (w *journalWatcher) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	for _, ev := range req.Events {
		w.longest = max(w.longest, ev.Seq)
	}
	return w.Store.CommitTurn(ctx, req)
}

type logRecords struct {
	slog.Handler
	records *[]map[string]any
	attrs   []slog.Attr
}

func newLogRecords() logRecords {
	return logRecords{Handler: slog.DiscardHandler, records: new([]map[string]any)}
}

func (l logRecords) Enabled(context.Context, slog.Level) bool { return true }

func (l logRecords) WithAttrs(attrs []slog.Attr) slog.Handler {
	l.attrs = append(slices.Clone(l.attrs), attrs...)
	return l
}

func (l logRecords) Handle(_ context.Context, r slog.Record) error {
	record := map[string]any{"level": r.Level, "msg": r.Message}
	for _, attr := range l.attrs {
		record[attr.Key] = attr.Value.Any()
	}
	r.Attrs(func(attr slog.Attr) bool {
		record[attr.Key] = attr.Value.Any()
		return true
	})
	*l.records = append(*l.records, record)
	return nil
}

func (l logRecords) warnings(message string) []map[string]any {
	var found []map[string]any
	for _, record := range *l.records {
		if record["level"] == slog.LevelWarn && strings.Contains(record["msg"].(string), message) {
			found = append(found, record)
		}
	}
	return found
}

func countingWorkflow(steps *int, calls *int) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("counting", func(ctx *sdk.Context, _ struct{}) (string, error) {
		for i := range *steps {
			if _, err := sdk.Step(ctx, fmt.Sprintf("item-%d", i+1), func(context.Context) (int, error) { *calls++; return 1, nil }); err != nil {
				return "", err
			}
		}
		return "done", nil
	})
}

func TestDefaultJournalLimit(t *testing.T) {
	for name, steps := range map[string]int{"AtLimit": 10000, "OverLimit": 10001} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			logs := newLogRecords()
			eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(logs)})
			calls := 0
			wf := countingWorkflow(&steps, &calls)
			sdk.Register(eng, wf)
			handle := mustStart(t, eng, wf, "counting-1")
			processAll(t, eng)

			journal, err := h.Client.LoadJournal(context.Background(), handle.ID)
			if err != nil || len(journal) != 10000 || calls != 10000 {
				t.Fatalf("expected 10000 events and step runs, got %d and %d err=%v", len(journal), calls, err)
			}
			exec := mustGet(t, handle)
			if steps == 10000 {
				if exec.Status != storage.StatusCompleted {
					t.Fatalf("a journal at the limit must be accepted, got %s: %s", exec.Status, exec.Error)
				}
			} else {
				expectFailure(t, exec, "limit of 10000 events", "holds 10000", `step "item-10001"`)
			}

			warnings := logs.warnings("journal")
			var lengths []int64
			for _, warning := range warnings {
				lengths = append(lengths, warning["events"].(int64))
			}
			if !slices.Equal(lengths, []int64{5000, 6000, 7000, 8000, 9000, 10000}) {
				t.Fatalf("unexpected journal warnings at %v", lengths)
			}
			if first := warnings[0]; first["execution_id"] != handle.ID || first["limit"] != int64(10000) {
				t.Fatalf("the warning does not identify the execution and limit: %v", first)
			}
		})
	}
}

func TestJournalWarningThreshold(t *testing.T) {
	for warnAt, want := range map[int]int{3: 1, 4: 0} {
		h := durabletest.New(t)
		logs := newLogRecords()
		eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(logs), Limits: engine.Limits{WarnJournalEvents: warnAt}})
		steps, calls := 3, 0
		wf := countingWorkflow(&steps, &calls)
		sdk.Register(eng, wf)
		mustStart(t, eng, wf, "warned")
		processAll(t, eng)
		if got := len(logs.warnings("journal")); got != want {
			t.Fatalf("3 events with a warning from %d: expected %d warnings, got %d", warnAt, want, got)
		}
	}
}

func TestNoCommitExceedsTheJournalLimit(t *testing.T) {
	const eventsNeeded = 19
	failures := map[int]string{
		1: `sleep "sleep:0s"`, 2: `sleep "sleep:0s"`, 3: `sleep "sleep:1m0s"`, 4: `sleep "sleep:1m0s"`,
		5: `wait for signal "ready"`, 6: `wait for signal "ready"`, 7: `wait for signal "ready"`, 8: `wait for signal "ready"`,
		9: `wait for signal "never"`, 10: `wait for signal "never"`, 11: `step "flaky"`, 12: `step "flaky"`,
		13: `step "charge"`, 14: `step "charge"`, 15: `step "charge"`, 16: `step "charge"`, 17: `step "refund"`, 18: `step "refund"`,
	}
	for limit := 1; limit <= eventsNeeded+1; limit++ {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			h := durabletest.New(t)
			watcher := &journalWatcher{Store: h.Store}
			cfg := quietConfig(h.Clock)
			cfg.Limits.MaxJournalEvents = limit
			eng := engine.NewEmbedded(watcher, cfg)
			flakyCalls, chargeCalls, refundCalls := 0, 0, 0
			wf := sdk.NewWorkflow("everything", func(ctx *sdk.Context, _ struct{}) (string, error) {
				sdk.Version(ctx, "change", 1, 1)
				sdk.Sleep(ctx, 0)
				sdk.Sleep(ctx, time.Minute)
				for range 2 {
					if _, err := sdk.WaitForEvent[int](ctx, "ready"); err != nil {
						return "", err
					}
				}
				if _, err := sdk.WaitForEvent[int](ctx, "never", sdk.WithWaitTimeout(time.Minute)); !errors.Is(err, sdk.ErrTimeout) {
					return "", err
				}
				if _, err := sdk.Step(ctx, "flaky", func(context.Context) (string, error) {
					flakyCalls++
					if flakyCalls == 1 {
						return "", errors.New("unavailable")
					}
					return "ok", nil
				}, sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2})); err != nil {
					return "", err
				}
				if _, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
					chargeCalls++
					if chargeCalls == 1 {
						return "", errors.New("busy")
					}
					return "paid", nil
				}, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2})); err != nil {
					return "", err
				}
				if _, err := sdk.Step(ctx, "refund", func(context.Context) (string, error) {
					refundCalls++
					runtime.Goexit()
					return "", nil
				}, sdk.WithAtMostOnce()); !errors.Is(err, sdk.ErrOutcomeUnknown) {
					return "", err
				}
				return "ok", nil
			})
			sdk.Register(eng, wf)
			handle := mustStart(t, eng, wf, "everything-1")
			client := sdk.NewClientFromEngine(eng)
			if err := sdk.Signal(context.Background(), client, handle.ID, "1", "ready", 1); err != nil {
				t.Fatal(err)
			}
			processAll(t, eng)
			h.Clock.Advance(time.Minute)
			processAll(t, eng)
			if err := sdk.Signal(context.Background(), client, handle.ID, "2", "ready", 1); err != nil && !errors.Is(err, storage.ErrExecutionFinished) {
				t.Fatal(err)
			}
			for range 5 {
				processAll(t, eng)
				h.Clock.Advance(time.Minute)
			}

			wantCharges, wantRefunds := min(max(0, (limit-13)/2), 2), min(max(0, (limit-17)/2), 1)
			if chargeCalls != wantCharges || refundCalls != wantRefunds {
				t.Fatalf("expected %d charges and %d refunds, got %d and %d", wantCharges, wantRefunds, chargeCalls, refundCalls)
			}
			exec := mustGet(t, handle)
			if limit >= eventsNeeded {
				if exec.Status != storage.StatusCompleted || watcher.longest != eventsNeeded {
					t.Fatalf("expected completion with %d events, got %s with %d: %s", eventsNeeded, exec.Status, watcher.longest, exec.Error)
				}
				return
			}
			expectFailure(t, exec, fmt.Sprintf("limit of %d events", limit), failures[limit])
			if watcher.longest > int64(limit) {
				t.Fatalf("a commit reached %d events over a limit of %d", watcher.longest, limit)
			}
		})
	}
}

func TestLoweredJournalLimit(t *testing.T) {
	h := durabletest.New(t)
	steps, calls := 5, 0
	extraStep := false
	wf := sdk.NewWorkflow("shrunk", func(ctx *sdk.Context, _ struct{}) (string, error) {
		for i := range steps {
			if _, err := sdk.Step(ctx, fmt.Sprint(i), func(context.Context) (int, error) { calls++; return 1, nil }); err != nil {
				return "", err
			}
		}
		if h.Clock.Now().Year() == 2026 && !extraStep {
			return "", errors.New("not yet")
		}
		if extraStep {
			return sdk.Step(ctx, "extra", func(context.Context) (string, error) { calls++; return "extra", nil })
		}
		return "done", nil
	})
	durabletest.Register(h, wf)
	finishes, continues := durabletest.Start(h, wf, struct{}{}), durabletest.Start(h, wf, struct{}{})
	h.Drain()
	h.Clock.Advance(366 * 24 * time.Hour)

	lowered := limitedEngine(h, engine.Limits{MaxJournalEvents: 3})
	sdk.Register(lowered, wf)
	retry := func(id string, eng *engine.Engine) {
		t.Helper()
		if err := h.Client.Retry(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		processAll(t, eng)
	}
	retry(finishes.ID, lowered)
	if exec := mustGet(t, finishes); exec.Status != storage.StatusCompleted {
		t.Fatalf("a recorded journal over a lowered limit must replay, got %s: %s", exec.Status, exec.Error)
	}
	extraStep = true
	retry(continues.ID, lowered)
	expectFailure(t, mustGet(t, continues), "limit of 3 events", "holds 6", `step "extra"`)
	if calls != 10 {
		t.Fatalf("a step without room for its result must not run, got %d calls", calls)
	}

	raised := limitedEngine(h, engine.Limits{MaxJournalEvents: 100})
	sdk.Register(raised, wf)
	retry(continues.ID, raised)
	if out, err := continues.Result(context.Background()); err != nil || out != "extra" || calls != 11 {
		t.Fatalf("expected a retry under a higher limit to continue, got %q calls=%d err=%v", out, calls, err)
	}
}

func TestDurationWarning(t *testing.T) {
	const day = 24 * time.Hour
	cases := map[string]struct {
		limit time.Duration
		naps  []time.Duration
		want  int
	}{
		"AtDefaultLimit":       {0, []time.Duration{day}, 0},
		"JustOverDefaultLimit": {0, []time.Duration{day + time.Nanosecond}, 1},
		"NegativeIsDefault":    {-1, []time.Duration{day + time.Nanosecond}, 1},
		"ManyTurnsInOneDay":    {0, []time.Duration{day + time.Hour, time.Hour, time.Hour, time.Hour}, 1},
		"EachFurtherDay":       {0, []time.Duration{day + time.Hour, day, day}, 3},
		"Custom":               {time.Minute, []time.Duration{time.Minute + 1}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			logs := newLogRecords()
			eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(logs), Limits: engine.Limits{WarnDuration: tc.limit}})
			wf := sdk.NewWorkflow("old", func(ctx *sdk.Context, _ struct{}) (string, error) {
				for i, nap := range tc.naps {
					sdk.Sleep(ctx, nap)
					for j := range 3 {
						if _, err := sdk.Step(ctx, fmt.Sprintf("%d-%d", i, j), func(context.Context) (int, error) { return 1, nil }); err != nil {
							return "", err
						}
					}
				}
				return "done", nil
			})
			sdk.Register(eng, wf)
			handle := mustStart(t, eng, wf, "old-1")
			processAll(t, eng)
			for _, nap := range tc.naps {
				h.Clock.Advance(nap)
				processAll(t, eng)
			}
			if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted {
				t.Fatalf("age must never stop an execution, got %s: %s", exec.Status, exec.Error)
			}
			warnings := logs.warnings("older than")
			if len(warnings) != tc.want {
				t.Fatalf("expected %d warnings, got %v", tc.want, warnings)
			}
			for _, warning := range warnings {
				if warning["execution_id"] != handle.ID || warning["age"] == nil || warning["limit"] == nil {
					t.Fatalf("the warning lacks context: %v", warning)
				}
			}
		})
	}
}

func TestDurationWarningDuringAStepAndAfterALateRetry(t *testing.T) {
	h := durabletest.New(t)
	logs := newLogRecords()
	eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(logs)})
	wf := sdk.NewWorkflow("slow", func(ctx *sdk.Context, _ struct{}) (string, error) {
		if _, err := sdk.Step(ctx, "slow", func(context.Context) (int, error) {
			h.Clock.Advance(25 * time.Hour)
			return 1, nil
		}); err != nil {
			return "", err
		}
		return "", errors.New("rejected")
	})
	sdk.Register(eng, wf)
	handle := mustStart(t, eng, wf, "slow-1")
	processAll(t, eng)
	if got := len(logs.warnings("older than")); got != 1 {
		t.Fatalf("expected a warning once the slow step finished, got %d", got)
	}
	h.Clock.Advance(48 * time.Hour)
	if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
		t.Fatal(err)
	}
	processAll(t, eng)
	if got := len(logs.warnings("older than")); got != 2 {
		t.Fatalf("expected a warning after a late retry, got %d", got)
	}
}

func TestDurationWarningAfterALateResolution(t *testing.T) {
	h := durabletest.New(t)
	logs := newLogRecords()
	eng := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(logs)})
	wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "charge", func(context.Context) (string, error) { return "", sdk.ErrOutcomeUnknown }, sdk.WithAtMostOnce())
	})
	sdk.Register(eng, wf)
	handle := mustStart(t, eng, wf, "pay-1")
	processAll(t, eng)
	h.Clock.Advance(48 * time.Hour)
	if err := sdk.ResolveStep(context.Background(), h.Client, wf, handle.ID, 1, "paid"); err != nil {
		t.Fatal(err)
	}
	processAll(t, eng)
	if exec, got := mustGet(t, handle), len(logs.warnings("older than")); exec.Status != storage.StatusCompleted || got != 1 {
		t.Fatalf("expected a completed execution and one warning, got %s and %d", exec.Status, got)
	}
}
