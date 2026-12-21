package protocol

import (
	"context"
	"time"

	"github.com/edmlovers/camille/storage"
)

// EngineProtocol is the transport boundary between the SDK/Runner and the
// engine core + storage layer ("One Core, Two Transports").
// In v0.1 this is backed by InProcessTransport; in v0.2 a NetworkTransport
// (ConnectRPC/gRPC) implements the exact same interface.
type EngineProtocol interface {
	StartExecution(ctx context.Context, req StartExecutionRequest) (storage.Execution, bool, error)
	ClaimExecutions(ctx context.Context, workerID string, queue string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error)
	RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error
	CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error)
	DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error
	ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error)
	CancelExecution(ctx context.Context, execID string) error
	RetryExecution(ctx context.Context, execID string) error
	GetExecution(ctx context.Context, execID string) (storage.Execution, error)
	LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error)
	ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error)
}

// StartExecutionRequest describes a request to create/start a workflow execution.
type StartExecutionRequest struct {
	ID             string
	WorkflowName   string
	Queue          string
	IdempotencyKey string
	MaxAttempts    int
	Input          []byte
}
