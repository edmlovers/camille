package sdk

import (
	"context"
	"fmt"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

type Client struct {
	proto  protocol.EngineProtocol
	codec  engine.Codec
	limits engine.Limits
}

type ClientOption func(*Client)

func WithMaxPayloadBytes(n int) ClientOption {
	return func(c *Client) { c.limits.MaxPayloadBytes = n }
}

func NewClient(proto protocol.EngineProtocol, codec engine.Codec, opts ...ClientOption) *Client {
	if codec == nil {
		codec = engine.JSONCodec{}
	}
	client := &Client{proto: proto, codec: codec}
	for _, opt := range opts {
		opt(client)
	}
	client.limits = client.limits.WithDefaults()
	return client
}

func NewClientFromEngine(eng *engine.Engine) *Client {
	return NewClient(eng.Protocol(), eng.Codec(), WithMaxPayloadBytes(eng.Limits().MaxPayloadBytes))
}

type StartOption func(*protocol.StartExecutionRequest)

func WithExecutionID(id string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.ID = id }
}

func WithQueue(queue string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.Queue = queue }
}

func WithIdempotencyKey(key string) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.IdempotencyKey = key }
}

func WithMaxAttempts(n int) StartOption {
	return func(r *protocol.StartExecutionRequest) { r.MaxAttempts = n }
}

type ExecutionHandle[Out any] struct {
	ID      string
	Created bool
	client  *Client
}

func (h ExecutionHandle[Out]) Get(ctx context.Context) (storage.Execution, error) {
	return h.client.proto.GetExecution(ctx, h.ID)
}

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
	if err := client.limits.CheckPayload(engine.PayloadInput, wf.name, req.Input); err != nil {
		return ExecutionHandle[Out]{}, err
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

func Signal[T any](ctx context.Context, client *Client, execID string, signalID string, name string, payload T) error {
	raw, err := client.codec.Marshal(payload)
	if err != nil {
		return fmt.Errorf("camille: marshal signal %q payload: %w", name, err)
	}
	if err := client.limits.CheckPayload(engine.PayloadSignal, name, raw); err != nil {
		return err
	}
	return client.proto.DeliverSignal(ctx, execID, storage.Signal{
		ID:      signalID,
		Name:    name,
		Payload: raw,
	})
}

func (c *Client) Cancel(ctx context.Context, execID string) error {
	return c.proto.CancelExecution(ctx, execID)
}

type RetryOption func(*storage.RetryRequest)

func WithRetryID(id string) RetryOption {
	return func(r *storage.RetryRequest) { r.ID = id }
}

func WithConfirmedRepeat(startSeq int64) RetryOption {
	return func(r *storage.RetryRequest) { r.ConfirmedStart = startSeq }
}

func (c *Client) Retry(ctx context.Context, execID string, opts ...RetryOption) error {
	var retry storage.RetryRequest
	for _, opt := range opts {
		opt(&retry)
	}
	return c.proto.RetryExecution(ctx, execID, retry)
}

func (c *Client) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	return c.proto.GetExecution(ctx, execID)
}

func (c *Client) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	return c.proto.LoadJournal(ctx, execID)
}
