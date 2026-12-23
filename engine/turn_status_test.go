package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

type turnEndRecorder struct {
	engine.NopHooks
	statuses []storage.ExecutionStatus
}

func (r *turnEndRecorder) OnTurnEnd(_ context.Context, _ storage.Execution, status storage.ExecutionStatus, _ time.Duration, _ error) {
	r.statuses = append(r.statuses, status)
}

type raceBeforeRelease struct {
	storage.Store
	once sync.Once
	race func(store storage.Store, execID string) error
}

func (s *raceBeforeRelease) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	var err error
	if !req.KeepLease {
		s.once.Do(func() { err = s.race(s.Store, req.ExecutionID) })
	}
	if err != nil {
		return storage.CommitTurnResult{}, err
	}
	return s.Store.CommitTurn(ctx, req)
}

func TestTurnEndReportsTheStatusTheStoreWrote(t *testing.T) {
	signal := func(store storage.Store, execID string) error {
		return store.DeliverSignal(context.Background(), execID, storage.Signal{ID: "s1", Name: "go", Payload: []byte(`"yes"`)})
	}
	cancel := func(store storage.Store, execID string) error {
		return store.CancelExecution(context.Background(), execID)
	}
	nothing := func(storage.Store, string) error { return nil }
	wait := func(ctx *sdk.Context) (string, error) { return sdk.WaitForEvent[string](ctx, "go") }
	backoff := func(ctx *sdk.Context) (string, error) {
		return sdk.Step(ctx, "flaky", func(context.Context) (string, error) { return "", errors.New("busy") },
			sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Hour}))
	}
	mismatch := func(ctx *sdk.Context) (string, error) {
		return fmt.Sprint(sdk.Version(ctx, "invalid", 2, 1)), nil
	}
	for name, tc := range map[string]struct {
		body        func(*sdk.Context) (string, error)
		race        func(storage.Store, string) error
		maxAttempts int
		want        storage.ExecutionStatus
	}{
		"Parked":                     {wait, nothing, 5, storage.StatusWaiting},
		"WokenWhileParking":          {wait, signal, 5, storage.StatusPending},
		"CanceledWhileParking":       {wait, cancel, 5, storage.StatusCanceled},
		"CanceledWhileBackingOff":    {backoff, cancel, 5, storage.StatusCanceled},
		"Mismatch":                   {mismatch, nothing, 2, storage.StatusPending},
		"LastMismatch":               {mismatch, nothing, 1, storage.StatusFailed},
		"CanceledDuringLastMismatch": {mismatch, cancel, 1, storage.StatusCanceled},
	} {
		for _, responseLost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ResponseLost=%t", name, responseLost), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					faults := storagetest.NewFaultyStore(&raceBeforeRelease{Store: memory.New(storage.RealClock{}), race: tc.race})
					if responseLost {
						faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Times: 1})
					}
					recorder := &turnEndRecorder{}
					cfg := quietConfig(storage.RealClock{})
					cfg.Hooks = recorder
					eng := engine.NewEmbedded(faults, cfg)
					wf := sdk.NewWorkflow("raced", func(ctx *sdk.Context, _ struct{}) (string, error) { return tc.body(ctx) })
					sdk.Register(eng, wf)
					handle := mustStart(t, eng, wf, "raced-1", sdk.WithMaxAttempts(tc.maxAttempts))
					if n, err := eng.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
						t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
					}
					if stored := mustGet(t, handle).Status; stored != tc.want || !slices.Equal(recorder.statuses, []storage.ExecutionStatus{tc.want}) {
						t.Fatalf("expected %s, got %s in the store and %v reported", tc.want, stored, recorder.statuses)
					}
				})
			})
		}
	}
}
