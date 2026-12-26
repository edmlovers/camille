package protocol

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/edmlovers/camille/storage"
)

type InProcessTransport struct {
	store  storage.Store
	onWake func(queue string)
}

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

func (t *InProcessTransport) wakeByExecID(ctx context.Context, execID string) {
	if t.onWake == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, wakeLookupTimeout)
	defer cancel()
	if exec, err := t.store.GetExecution(ctx, execID); err == nil {
		t.wake(exec.Queue)
	}
}

func generateID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (t *InProcessTransport) StartExecution(ctx context.Context, req StartExecutionRequest) (storage.Execution, bool, error) {
	id := req.ID
	generated := id == "" && req.IdempotencyKey == ""
	if generated {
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

	requested := storage.Execution{
		ID:             id,
		WorkflowName:   req.WorkflowName,
		Queue:          queue,
		IdempotencyKey: req.IdempotencyKey,
		Status:         storage.StatusPending,
		MaxAttempts:    maxAttempts,
		Input:          req.Input,
	}
	if _, err := requested.WithResolvedIdentity(); err != nil {
		return storage.Execution{}, false, err
	}
	var exec storage.Execution
	var created bool
	err := retryBriefly(ctx, func(ctx context.Context) error {
		var err error
		exec, created, err = t.store.CreateExecution(ctx, requested)
		return err
	})
	if err != nil {
		return storage.Execution{}, false, err
	}
	created = created || generated
	if created || exec.Status == storage.StatusPending {
		t.wake(queue)
	}
	return exec, created, nil
}

func (t *InProcessTransport) Probe(ctx context.Context) error {
	return t.store.Probe(ctx)
}

func (t *InProcessTransport) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	return t.store.ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
}

func (t *InProcessTransport) RecoverExpired(ctx context.Context, queue string, limit int) ([]storage.RecoveredExecution, error) {
	return t.store.RecoverExpired(ctx, queue, limit)
}

func (t *InProcessTransport) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	return t.store.RenewLease(ctx, execID, leaseToken, leaseTTL)
}

func (t *InProcessTransport) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	return t.store.CommitTurn(ctx, req)
}

func (t *InProcessTransport) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	if sig.ID == "" {
		sig.ID = generateID()
	}
	if err := sig.Validate(execID); err != nil {
		return err
	}
	err := retryBriefly(ctx, func(ctx context.Context) error {
		return t.store.DeliverSignal(ctx, execID, sig)
	})
	if err != nil {
		return err
	}
	t.wakeByExecID(ctx, execID)
	return nil
}

func (t *InProcessTransport) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	return t.store.ListUnconsumedSignals(ctx, execID, name)
}

func (t *InProcessTransport) CancelExecution(ctx context.Context, execID string) error {
	return t.store.CancelExecution(ctx, execID)
}

func (t *InProcessTransport) RetryExecution(ctx context.Context, execID string, retry storage.RetryRequest) error {
	if retry.ID == "" {
		retry.ID = generateID()
	}
	if err := retry.Validate(execID); err != nil {
		return err
	}
	err := retryBriefly(ctx, func(ctx context.Context) error {
		return t.store.RetryExecution(ctx, execID, retry)
	})
	if err != nil {
		return err
	}
	t.wakeByExecID(ctx, execID)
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

func (t *InProcessTransport) MeasureBacklog(ctx context.Context, queue string, limit int) ([]storage.WorkflowBacklog, error) {
	return t.store.MeasureBacklog(ctx, queue, limit)
}
