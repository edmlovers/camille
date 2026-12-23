package postgres_test

import (
	"context"
	"errors"
	"testing"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func TestStepKeyCutInsideACharacterNeverRunsTheStep(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := postgrestest.NewStore(t, fixedClock(baseTime))
	eng := engine.NewEmbedded(store, engine.Config{Clock: fixedClock(baseTime)})
	client := sdk.NewClientFromEngine(eng)
	charges := 0
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, customer string) (int, error) {
		return sdk.Step(ctx, "charge-"+customer[:5], func(context.Context) (int, error) { charges++; return 1, nil })
	})
	sdk.Register(eng, wf)
	handle, err := sdk.Start(ctx, client, wf, "Nguyễn")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if n, err := eng.ProcessOnce(ctx, 1); n != 1 || err != nil {
			t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
		}
		if exec := mustGet(t, store, handle.ID); exec.Status != storage.StatusFailed || charges != 0 {
			t.Fatalf("expected a failure before the charge, got %s (%s) after %d charges", exec.Status, exec.Error, charges)
		}
		if err := client.Retry(ctx, handle.ID); err != nil && !errors.Is(err, storage.ErrInvalidTransition) {
			t.Fatal(err)
		}
	}
}
