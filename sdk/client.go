package sdk

import (
	"context"
	"fmt"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

// Client starts, signals, cancels, retries, and inspects workflow executions
// through an EngineProtocol.
type Client struct {
	proto protocol.EngineProtocol
	codec engine.Codec
}

// NewClient constructs a Client over proto using codec (default JSONCodec).
func NewClient(proto protocol.EngineProtocol, codec engine.Codec) *Client {
	if codec == nil {
		codec = engine.JSONCodec{}
	}
	return &Client{proto: proto, codec: codec}
}

// NewClientFromEngine creates a Client wired to an embedded Engine.
func NewClientFromEngine(eng *engine.Engine) *Client {
	return NewClient(eng.Protocol(), eng.Codec())
}

// StartOption configures a workflow execution start request.
type StartOption func(*protocol.StartExecutionRequest)

// WithExecutionID sets an explicit Execution ID instead of auto-generating one.
func WithExecutionID(id string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.ID = id }
}

// WithQueue routes the execution to a specific worker queue.
func WithQueue(queue string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.Queue = queue }
}

// WithIdempotencyKey deduplicates workflow starts on (Queue, IdempotencyKey).
func WithIdempotencyKey(key string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.IdempotencyKey = key }
}

// WithMaxAttempts sets the execution-level crash/poison-pill attempt limit.
func WithMaxAttempts(n int) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.MaxAttempts = n }
}

// ExecutionHandle provides typed access to a started workflow execution.
type ExecutionHandle[Out any] struct {
	ID      string
	Created bool
	client  *Client
}

// Get fetches the current storage.Execution snapshot.
func (h ExecutionHandle[Out]) Get(ctx context.Context) (storage.Execution, error) {
	return h.client.proto.GetExecution(ctx, h.ID)
}

// Result returns the typed output if completed, an error if failed/canceled,
// or ErrNotCompleted if still in progress.
func (h ExecutionHandle[Out]) Result(ctx context.Context) (Out, error) {
	var zero Out
	exec, err := h.client.proto.GetExecution(ctx, h.ID)
	if err != nil {
		return zero, err
	}
	switch exec.Status {
	case storage.StatusCompleted:
		var out Out
		if len(exec.Output) > 0 {
			if err := h.client.codec.Unmarshal(exec.Output, &out); err != nil {
				return zero, fmt.Errorf("camille: unmarshal execution output: %w", err)
			}
		}
		return out, nil
	case storage.StatusFailed:
		return zero, fmt.Errorf("execution %s failed: %s", exec.ID, exec.Error)
	case storage.StatusCanceled:
		return zero, fmt.Errorf("execution %s canceled", exec.ID)
	default:
		return zero, ErrNotCompleted
	}
}

// Start starts a typed workflow execution via client.
func Start[In any, Out any](ctx context.Context, client *Client, wf WorkflowDef[In, Out], input In, opts ...StartOption) (ExecutionHandle[Out], error) {
	rawIn, err := client.codec.Marshal(input)
	if err != nil {
		return ExecutionHandle[Out]{}, fmt.Errorf("camille: marshal workflow %q input: %w", wf.name, err)
	}
	req := protocol.StartExecutionRequest{
		WorkflowName: wf.name,
		Input:        rawIn,
	}
	for _, opt := range opts {
		opt(&req)
	}
	exec, created, err := client.proto.StartExecution(ctx, req)
	if err != nil {
		return ExecutionHandle[Out]{}, err
	}
	return ExecutionHandle[Out]{
		ID:      exec.ID,
		Created: created,
		client:  client,
	}, nil
}

// Signal delivers an idempotent typed external signal to execID.
func Signal[T any](ctx context.Context, client *Client, execID string, signalID string, name string, payload T) error {
	raw, err := client.codec.Marshal(payload)
	if err != nil {
		return fmt.Errorf("camille: marshal signal %q payload: %w", name, err)
	}
	return client.proto.DeliverSignal(ctx, execID, storage.Signal{
		ID:      signalID,
		Name:    name,
		Payload: raw,
	})
}

// Cancel requests cancellation of execID.
func (c *Client) Cancel(ctx context.Context, execID string) error {
	return c.proto.CancelExecution(ctx, execID)
}

// Retry resets a failed or canceled execution back to pending.
func (c *Client) Retry(ctx context.Context, execID string) error {
	return c.proto.RetryExecution(ctx, execID)
}

// GetExecution returns the raw execution record.
func (c *Client) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	return c.proto.GetExecution(ctx, execID)
}

// LoadJournal returns the journal events for execID.
func (c *Client) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	return c.proto.LoadJournal(ctx, execID)
}
