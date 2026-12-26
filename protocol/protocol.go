package protocol

import (
	"context"
	"time"

	"github.com/edmlovers/camille/storage"
)

type EngineProtocol interface {
	Probe(ctx context.Context) error
	StartExecution(ctx context.Context, req StartExecutionRequest) (storage.Execution, bool, error)
	ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error)
	RecoverExpired(ctx context.Context, queue string, limit int) ([]storage.RecoveredExecution, error)
	RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error
	CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error)
	DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error
	ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error)
	CancelExecution(ctx context.Context, execID string) error
	RetryExecution(ctx context.Context, execID string, retry storage.RetryRequest) error
	GetExecution(ctx context.Context, execID string) (storage.Execution, error)
	LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error)
	ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error)
	MeasureBacklog(ctx context.Context, queue string, limit int) ([]storage.WorkflowBacklog, error)
}

type StartExecutionRequest struct {
	ID             string
	WorkflowName   string
	Queue          string
	IdempotencyKey string
	MaxAttempts    int
	Input          []byte
}
