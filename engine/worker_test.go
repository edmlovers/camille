package engine_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

const leaseTTL = 30 * time.Second

func quietConfig(clock storage.Clock) engine.Config {
	return engine.Config{
		LeaseTTL: leaseTTL,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func startRun(t *testing.T, eng *engine.Engine) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}
}

func mustStart(t *testing.T, eng *engine.Engine, wf sdk.WorkflowDef[struct{}, string], id string, opts ...sdk.StartOption) sdk.ExecutionHandle[string] {
	t.Helper()
	handle, err := sdk.Start(context.Background(), sdk.NewClientFromEngine(eng), wf, struct{}{}, append(opts, sdk.WithExecutionID(id))...)
	if err != nil {
		t.Fatalf("Start(%s): %v", id, err)
	}
	return handle
}

func mustGet(t *testing.T, handle sdk.ExecutionHandle[string]) storage.Execution {
	t.Helper()
	exec, err := handle.Get(context.Background())
	if err != nil {
		t.Fatalf("Get(%s): %v", handle.ID, err)
	}
	return exec
}

func TestProcessOnceSettlesClaimedTurnsThroughFaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := durabletest.NewVirtualClock(time.Time{})
		faults := storagetest.NewFaultyStore(memory.New(clock))
		eng := engine.NewEmbedded(faults, quietConfig(clock))
		calls := map[string]int{}
		wf := sdk.NewWorkflow("settled", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "work", func(context.Context) (string, error) {
				calls[ctx.ExecutionID()]++
				return "done", nil
			})
		})
		sdk.Register(eng, wf)
		handles := []sdk.ExecutionHandle[string]{mustStart(t, eng, wf, "a"), mustStart(t, eng, wf, "b")}
		faults.Fail(storagetest.Target{Method: storagetest.MethodLoadJournal, Times: 2})
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
		faults.Fail(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: 2, Times: 3})

		if n, err := eng.ProcessOnce(context.Background(), 2); n != 2 || err != nil {
			t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
		}
		for _, handle := range handles {
			if out, err := handle.Result(context.Background()); err != nil || out != "done" || calls[handle.ID] != 1 {
				t.Fatalf("%s was not settled: out=%q calls=%d err=%v", handle.ID, out, calls[handle.ID], err)
			}
		}
	})
}

func TestProcessOnceReleasesTurnsWhenItsContextEnds(t *testing.T) {
	for name, honoursCancellation := range map[string]bool{"HonouredCancellation": true, "IgnoredCancellation": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := durabletest.NewVirtualClock(time.Time{})
				eng := engine.NewEmbedded(memory.New(clock), quietConfig(clock))
				ctx, cancel := context.WithCancel(context.Background())
				proceed := make(chan struct{})
				wf := sdk.NewWorkflow("interrupted", func(wctx *sdk.Context, _ struct{}) (string, error) {
					return sdk.Step(wctx, "work", func(stepCtx context.Context) (string, error) {
						cancel()
						if !honoursCancellation {
							<-proceed
						}
						<-stepCtx.Done()
						return "", stepCtx.Err()
					})
				})
				sdk.Register(eng, wf)
				handles := []sdk.ExecutionHandle[string]{mustStart(t, eng, wf, "a"), mustStart(t, eng, wf, "b")}

				_, err := eng.ProcessOnce(ctx, 2)
				want := storage.StatusPending
				if !honoursCancellation {
					want = storage.StatusRunning
				}
				if honoursCancellation != (err == nil) {
					t.Fatalf("unexpected ProcessOnce error %v", err)
				}
				close(proceed)
				synctest.Wait()
				for _, handle := range handles {
					if exec := mustGet(t, handle); exec.Status != want || exec.Attempt != 0 || exec.LastCommitID == "" && honoursCancellation {
						t.Fatalf("expected %s without an attempt, got %+v", want, exec)
					}
				}
			})
		})
	}
}

func TestRecovererWaitsOneLeaseAfterStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := memory.New(storage.RealClock{})
		eng := engine.NewEmbedded(store, quietConfig(storage.RealClock{}))
		wf := sdk.NewWorkflow("abandoned", func(*sdk.Context, struct{}) (string, error) { return "done", nil })
		sdk.Register(eng, wf)
		handle := mustStart(t, eng, wf, "abandoned-1")
		if _, err := store.ClaimExecutions(context.Background(), "crashed", storage.DefaultQueue, []string{wf.Name()}, leaseTTL, 1); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * leaseTTL)

		defer startRun(t, eng)()
		time.Sleep(leaseTTL - time.Millisecond)
		if exec := mustGet(t, handle); exec.Status != storage.StatusRunning {
			t.Fatalf("recovered before the startup wait ended: %s", exec.Status)
		}
		time.Sleep(leaseTTL / 3)
		if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted {
			t.Fatalf("expected recovery after the startup wait, got %s", exec.Status)
		}
	})
}

func TestPollerClaimsOnlyWhatItCanRunAndBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		faults := storagetest.NewFaultyStore(memory.New(storage.RealClock{}))
		cfg := quietConfig(storage.RealClock{})
		cfg.MaxConcurrency = 1
		eng := engine.NewEmbedded(faults, cfg)
		proceed := make(chan struct{})
		wf := sdk.NewWorkflow("slow", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "work", func(context.Context) (string, error) {
				<-proceed
				return "done", nil
			})
		})
		sdk.Register(eng, wf)
		first, second := mustStart(t, eng, wf, "a"), mustStart(t, eng, wf, "b")
		defer startRun(t, eng)()
		time.Sleep(time.Minute)
		if a, b := mustGet(t, first), mustGet(t, second); a.Status != storage.StatusRunning || b.Status != storage.StatusPending || b.LeaseToken != 0 {
			t.Fatalf("expected only one claim for one slot, got %s and %s", a.Status, b.Status)
		}

		close(proceed)
		synctest.Wait()
		if exec := mustGet(t, second); exec.Status != storage.StatusCompleted {
			t.Fatalf("expected the freed slot to be used at once, got %s", exec.Status)
		}
		rejected := faults.Fail(storagetest.Target{Method: storagetest.MethodClaimExecutions})
		time.Sleep(time.Minute)
		ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
		defer cancel()
		if rejected.Wait(ctx, 40) == nil {
			t.Fatal("the poller did not back off during an outage")
		}
	})
}

func TestDefaultMismatchDelaysSpanARollingDeploy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		cfg := quietConfig(storage.RealClock{})
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		eng := engine.NewEmbedded(memory.New(storage.RealClock{}), cfg)
		sdk.Register(eng, sdk.NewWorkflow("deployed", func(ctx *sdk.Context, _ struct{}) (string, error) {
			if _, err := sdk.Step(ctx, "recorded", func(context.Context) (int, error) { return 1, nil }); err != nil {
				return "", err
			}
			sdk.Sleep(ctx, time.Second)
			return "", nil
		}))
		shorter := sdk.NewWorkflow("deployed", func(ctx *sdk.Context, _ struct{}) (string, error) { return "too early", nil })
		handle := mustStart(t, eng, shorter, "deployed-1")
		stop := startRun(t, eng)
		synctest.Wait()
		sdk.Register(eng, shorter)

		time.Sleep(3 * time.Minute)
		if exec := mustGet(t, handle); exec.Status != storage.StatusPending || exec.Attempt == 0 {
			t.Fatalf("expected the execution to wait for matching code, got %s after %d attempts", exec.Status, exec.Attempt)
		}
		time.Sleep(10 * time.Minute)
		exec := mustGet(t, handle)
		stop()
		if exec.Status != storage.StatusFailed || !strings.Contains(exec.Error, `"recorded"`) {
			t.Fatalf("expected a mismatch failure naming the unreached event, got %s: %s", exec.Status, exec.Error)
		}
		if got := strings.Count(logs.String(), "determinism violation"); got != 5 {
			t.Fatalf("expected each of 5 mismatches to be logged with its diff, got %d", got)
		}
	})
}

func TestRecordedStepErrorIsNotAnInfrastructureError(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("business", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "query", func(context.Context) (string, error) {
			return "", errors.Join(errors.New("lookup"), storage.ErrStaleLease)
		})
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	if exec, err := handle.Get(context.Background()); err != nil || exec.Status != storage.StatusFailed {
		t.Fatalf("expected the step's own error to fail the execution, got %s err=%v", exec.Status, err)
	}
}

func TestProcessOnceBoundsItsDiscoveryCalls(t *testing.T) {
	for _, method := range []storagetest.Method{storagetest.MethodRecoverExpired, storagetest.MethodClaimExecutions} {
		t.Run(string(method), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				faults := storagetest.NewFaultyStore(memory.New(storage.RealClock{}))
				eng := engine.NewEmbedded(faults, quietConfig(storage.RealClock{}))
				wf := sdk.NewWorkflow("stuck", func(*sdk.Context, struct{}) (string, error) { return "done", nil })
				sdk.Register(eng, wf)
				handle := mustStart(t, eng, wf, "stuck-1")
				stuck := faults.Hold(storagetest.Target{Method: method})
				ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
				defer cancel()
				if n, err := eng.ProcessOnce(ctx, 1); n != 0 || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					t.Fatalf("expected the call to time out by itself, got n=%d err=%v", n, err)
				}
				stuck.Release()
				if n, err := eng.ProcessOnce(ctx, 1); n != 1 || err != nil {
					t.Fatalf("ProcessOnce after the store answered: n=%d err=%v", n, err)
				}
				if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted {
					t.Fatalf("expected completed, got %s", exec.Status)
				}
			})
		})
	}
}

func TestEveryProcessOnceClaimsUnderItsOwnLeaseOwner(t *testing.T) {
	h := durabletest.New(t)
	var owners []string
	wf := sdk.NewWorkflow("owned", func(ctx *sdk.Context, _ struct{}) (string, error) {
		exec, err := h.Client.GetExecution(context.Background(), ctx.ExecutionID())
		owners = append(owners, exec.LeaseOwner)
		return "done", err
	})
	durabletest.Register(h, wf)
	for range 2 {
		durabletest.Start(h, wf, struct{}{})
		h.Drain()
	}
	if len(owners) != 2 || owners[0] == owners[1] || !strings.HasPrefix(owners[0], "test-worker-") {
		t.Fatalf("expected two distinct owners derived from the worker ID, got %q", owners)
	}
}
