package engine_test

import (
	"context"
	"sync/atomic"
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

type leaseCalls struct {
	storage.Store
	firstClaimDelay time.Duration
	claims          atomic.Int32
	renewals        atomic.Int32
}

func (s *leaseCalls) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	claimed, err := s.Store.ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
	if len(claimed) > 0 && s.claims.Add(1) == 1 {
		time.Sleep(s.firstClaimDelay)
	}
	return claimed, err
}

func (s *leaseCalls) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	s.renewals.Add(1)
	return s.Store.RenewLease(ctx, execID, leaseToken, leaseTTL)
}

type agedClaim struct {
	store  *memory.Store
	calls  *leaseCalls
	faults *storagetest.FaultyStore
	handle sdk.ExecutionHandle[string]
	runs   atomic.Int32
}

func runWithClaimDelay(t *testing.T, delay time.Duration) *agedClaim {
	t.Helper()
	aged := &agedClaim{store: memory.New(storage.RealClock{})}
	aged.calls = &leaseCalls{Store: aged.store, firstClaimDelay: delay}
	aged.faults = storagetest.NewFaultyStore(aged.calls)
	eng := engine.NewEmbedded(aged.faults, quietConfig(storage.RealClock{}))
	wf := sdk.NewWorkflow("aged", func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			aged.runs.Add(1)
			return "charged", nil
		})
	})
	sdk.Register(eng, wf)
	t.Cleanup(startRun(t, eng))
	synctest.Wait()
	aged.handle = mustStart(t, eng, wf, "aged-1")
	synctest.Wait()
	return aged
}

func TestFastClaimCostsNoExtraWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		aged := runWithClaimDelay(t, leaseTTL/10)
		time.Sleep(leaseTTL / 5)
		if exec := mustGet(t, aged.handle); exec.Status != storage.StatusCompleted || aged.calls.renewals.Load() != 0 {
			t.Fatalf("expected completion without a renewal, got %s after %d", exec.Status, aged.calls.renewals.Load())
		}
	})
}

func TestOldClaimWaitsForTheStoreBeforeRunningAStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		aged := runWithClaimDelay(t, 2*leaseTTL/3)
		outage := aged.faults.Fail(storagetest.Target{Method: storagetest.MethodRenewLease})
		time.Sleep(3 * leaseTTL / 4)
		if aged.runs.Load() != 0 {
			t.Fatal("the step ran on an old lease that the store had not confirmed")
		}
		outage.Release()
		time.Sleep(leaseTTL)
		if exec := mustGet(t, aged.handle); exec.Status != storage.StatusCompleted || exec.LeaseToken != 1 || aged.runs.Load() != 1 {
			t.Fatalf("expected one run under the confirmed lease, got %s token %d after %d", exec.Status, exec.LeaseToken, aged.runs.Load())
		}
	})
}

func TestOldClaimThatWasRecoveredRunsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		aged := runWithClaimDelay(t, 2*leaseTTL/3)
		ahead := aged.store.WithClock(durabletest.NewVirtualClock(time.Now().Add(leaseTTL)))
		if recovered, err := ahead.RecoverExpired(context.Background(), storage.DefaultQueue, 1); len(recovered) != 1 || err != nil {
			t.Fatalf("RecoverExpired: recovered %+v err=%v", recovered, err)
		}
		time.Sleep(leaseTTL)
		if exec := mustGet(t, aged.handle); exec.Status != storage.StatusCompleted || exec.LeaseToken != 2 || aged.runs.Load() != 1 {
			t.Fatalf("expected only the second claim to run, got %s token %d after %d runs", exec.Status, exec.LeaseToken, aged.runs.Load())
		}
	})
}

func TestOldClaimThatWasCanceledRunsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		aged := runWithClaimDelay(t, 2*leaseTTL/3)
		if err := aged.store.CancelExecution(context.Background(), aged.handle.ID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(leaseTTL)
		if exec := mustGet(t, aged.handle); exec.Status != storage.StatusCanceled || aged.runs.Load() != 0 {
			t.Fatalf("expected cancellation without a run, got %s after %d", exec.Status, aged.runs.Load())
		}
	})
}
