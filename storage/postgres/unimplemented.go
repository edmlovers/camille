package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/edmlovers/camille/storage"
)

var errNotImplemented = errors.New("not implemented yet")

func (s *Store) ClaimExecutions(ctx context.Context, workerID string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	return nil, describe("claim executions", errNotImplemented)
}

func (s *Store) RecoverExpired(ctx context.Context, queue string, limit int) (int, error) {
	return 0, describe("recover expired leases", errNotImplemented)
}

func (s *Store) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	return describe("renew lease", errNotImplemented)
}

func (s *Store) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	return storage.CommitTurnResult{}, describe("commit turn", errNotImplemented)
}

func (s *Store) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	return describe("deliver signal", errNotImplemented)
}

func (s *Store) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	return nil, describe("list unconsumed signals", errNotImplemented)
}
