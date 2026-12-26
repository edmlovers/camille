package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
)

type failingOverStore struct {
	storage.Store
	promoted    *memory.Store
	failedOver  atomic.Bool
	claimed     atomic.Bool
	beforeRenew bool
}

func (s *failingOverStore) current() storage.Store {
	if s.failedOver.Load() {
		return s.promoted
	}
	return s.Store
}

func (s *failingOverStore) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	claimed, err := s.current().ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
	if len(claimed) > 0 && s.claimed.CompareAndSwap(false, true) {
		return nil, errors.New("the claim was applied but never replicated or acknowledged")
	}
	return claimed, err
}

func (s *failingOverStore) ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error) {
	executions, err := s.current().ListExecutions(ctx, filter)
	if s.claimed.Load() && !s.beforeRenew {
		s.failedOver.Store(true)
	}
	return executions, err
}

func (s *failingOverStore) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	if s.beforeRenew {
		s.failedOver.Store(true)
	}
	return s.current().RenewLease(ctx, execID, leaseToken, leaseTTL)
}

func (s *failingOverStore) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	return s.current().GetExecution(ctx, execID)
}

func (s *failingOverStore) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	return s.current().LoadJournal(ctx, execID)
}

func (s *failingOverStore) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	return s.current().CommitTurn(ctx, req)
}

func (s *failingOverStore) RecoverExpired(ctx context.Context, queue string, limit int) ([]storage.RecoveredExecution, error) {
	return s.current().RecoverExpired(ctx, queue, limit)
}

func TestUnacknowledgedClaimLostInAFailoverRunsNothingUnderAnotherWorkersToken(t *testing.T) {
	for name, beforeRenew := range map[string]bool{
		"failover after the claim was listed": false,
		"failover before the lease renewal":   true,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				exec := storage.Execution{ID: "exec", WorkflowName: "order", MaxAttempts: 5}
				old, promoted := memory.New(storage.RealClock{}), memory.New(storage.RealClock{})
				for _, store := range []*memory.Store{old, promoted} {
					if _, _, err := store.CreateExecution(ctx, exec); err != nil {
						t.Fatal(err)
					}
				}
				other, err := promoted.ClaimExecutions(ctx, "other-worker", storage.DefaultQueue, []string{"order"}, leaseTTL, 1)
				if err != nil || len(other) != 1 {
					t.Fatalf("expected the other worker to hold the lease, got %v %v", other, err)
				}

				var runs atomic.Int32
				eng := engine.NewEmbedded(&failingOverStore{Store: old, promoted: promoted, beforeRenew: beforeRenew}, quietConfig(storage.RealClock{}))
				sdk.Register(eng, sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
					return sdk.Step(ctx, "charge", func(context.Context) (string, error) {
						runs.Add(1)
						return "charged", nil
					})
				}))
				stop := startRun(t, eng)
				time.Sleep(leaseTTL / 2)
				stop()
				if runs.Load() != 0 {
					t.Fatal("the worker ran a step under a Fencing Token that belongs to another worker")
				}
			})
		})
	}
}
