package protocol

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/edmlovers/camille/storage"
)

// InProcessTransport implements EngineProtocol directly over a local storage.Store.
// An optional onWake callback notifies embedded workers immediately when work becomes
// runnable (e.g., new execution, delivered signal, or retry).
type InProcessTransport struct {
	store  storage.Store
	onWake func(queue string)
}

// NewInProcessTransport constructs an InProcessTransport backed by store.
func NewInProcessTransport(store storage.Store, onWake func(queue string)) *InProcessTransport {
	return &InProcessTransport{
		store:  store,
		onWake: onWake,
	}
}

func (t *InProcessTransport) wake(queue string) {
	if t.onWake != nil {
		if queue == "" {
			queue = storage.DefaultQueue
		}
		t.onWake(queue)
	}
}

func generateID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (t *InProcessTransport) StartExecution(ctx context.Context, req StartExecutionRequest) (storage.Execution, bool, error) {
	id := req.ID
	if id == "" {
		id = generateID()
	}
	queue := req.Queue
	if queue == "" {
		queue = storage.DefaultQueue
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	exec, created, err := t.store.CreateExecution(ctx, storage.Execution{
		ID:             id,
		WorkflowName:   req.WorkflowName,
		Queue:          queue,
		IdempotencyKey: req.IdempotencyKey,
		Status:         storage.StatusPending,
		MaxAttempts:    maxAttempts,
		Input:          req.Input,
	})
	if err != nil {
		return storage.Execution{}, false, err
	}
	if created {
		t.wake(queue)
	}
	return exec, created, nil
}

func (t *InProcessTransport) ClaimExecutions(ctx context.Context, workerID string, queue string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	return t.store.ClaimExecutions(ctx, workerID, queue, leaseTTL, limit)
}

func (t *InProcessTransport) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	return t.store.RenewLease(ctx, execID, leaseToken, leaseTTL)
}

func (t *InProcessTransport) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	res, err := t.store.CommitTurn(ctx, req)
	if err != nil {
		return storage.CommitTurnResult{}, err
	}
	if res.WokenBySignal {
		if exec, gerr := t.store.GetExecution(ctx, req.ExecutionID); gerr == nil {
			t.wake(exec.Queue)
		}
	}
	return res, nil
}

func (t *InProcessTransport) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	if sig.ID == "" {
		sig.ID = generateID()
	}
	if err := t.store.DeliverSignal(ctx, execID, sig); err != nil {
		return err
	}
	if exec, err := t.store.GetExecution(ctx, execID); err == nil {
		t.wake(exec.Queue)
	}
	return nil
}

func (t *InProcessTransport) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	return t.store.ListUnconsumedSignals(ctx, execID, name)
}

func (t *InProcessTransport) CancelExecution(ctx context.Context, execID string) error {
	return t.store.CancelExecution(ctx, execID)
}

func (t *InProcessTransport) RetryExecution(ctx context.Context, execID string) error {
	if err := t.store.RetryExecution(ctx, execID); err != nil {
		return err
	}
	if exec, err := t.store.GetExecution(ctx, execID); err == nil {
		t.wake(exec.Queue)
	}
	return nil
}

func (t *InProcessTransport) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	return t.store.GetExecution(ctx, execID)
}

func (t *InProcessTransport) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	return t.store.LoadJournal(ctx, execID)
}

func (t *InProcessTransport) ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error) {
	return t.store.ListExecutions(ctx, filter)
}
