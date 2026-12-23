package durabletest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func TestNamesThatStorageCannotKeepFailBeforeAnySideEffect(t *testing.T) {
	effects := 0
	effect := func(context.Context) (int, error) { effects++; return 1, nil }
	for primitive, call := range map[string]func(ctx *sdk.Context, name string){
		"Step":           func(ctx *sdk.Context, name string) { _, _ = sdk.Step(ctx, name, effect) },
		"AtMostOnceStep": func(ctx *sdk.Context, name string) { _, _ = sdk.Step(ctx, name, effect, sdk.WithAtMostOnce()) },
		"WaitForEvent":   func(ctx *sdk.Context, name string) { _, _ = sdk.WaitForEvent[int](ctx, name) },
		"Version":        func(ctx *sdk.Context, name string) { sdk.Version(ctx, name, 1, 1) },
	} {
		for defect, name := range map[string]string{"InvalidUTF8": "Nguy\xe1\xbb", "NUL": "a\x00b", "TooLong": strings.Repeat("n", storage.MaxNameBytes+1)} {
			t.Run(primitive+"/"+defect, func(t *testing.T) {
				h := durabletest.New(t)
				effects = 0
				reserved, used := 0, name
				wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
					if _, err := sdk.Step(ctx, "reserve", func(context.Context) (int, error) { reserved++; return 1, nil }); err != nil {
						return "", err
					}
					sdk.Sleep(ctx, time.Minute)
					if used != "" {
						call(ctx, used)
					}
					return "done", nil
				})
				durabletest.Register(h, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				h.Drain()
				h.Advance(time.Minute)
				for range 2 {
					exec := expectStatus(t, h, handle.ID, storage.StatusFailed)
					if effects != 0 || !strings.Contains(exec.Error, "invalid") || len(exec.Error) > 1000 {
						t.Fatalf("expected a clear failure without a side effect, got %d effects and %q", effects, exec.Error)
					}
					expectSameReplay(t, h, wf, handle.ID)
					mustRetry(t, h, handle.ID)
				}
				used = ""
				mustRetry(t, h, handle.ID)
				mustResult(t, handle, "done")
				if reserved != 1 {
					t.Fatalf("the finished step ran %d times", reserved)
				}
			})
		}
	}
}

func TestWorkerRefusesToRunWithInvalidNames(t *testing.T) {
	noop := func(*engine.WorkflowContext, []byte) ([]byte, error) { return nil, nil }
	for name, tc := range map[string]struct {
		cfg      engine.Config
		workflow string
	}{
		"Queue":    {engine.Config{Queue: "a\x00b"}, "order"},
		"WorkerID": {engine.Config{WorkerID: strings.Repeat("w", storage.MaxNameBytes)}, "order"},
		"Workflow": {engine.Config{}, "\xff"},
	} {
		t.Run(name, func(t *testing.T) {
			h := durabletest.New(t)
			eng := engine.NewEmbedded(h.Store, tc.cfg)
			eng.Register(tc.workflow, noop)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var invalid *sdk.InvalidNameError
			if _, err := eng.ProcessOnce(ctx, 1); !errors.As(err, &invalid) {
				t.Fatalf("ProcessOnce: expected an InvalidNameError, got %v", err)
			}
			if err := eng.Run(ctx); !errors.As(err, &invalid) || ctx.Err() != nil {
				t.Fatalf("Run: expected an InvalidNameError at once, got %v", err)
			}
		})
	}
}
