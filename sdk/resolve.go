package sdk

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/storage"
)

const resolutionCheckBudget = 10 * time.Second

var errResultNotJSON = fmt.Errorf("%w: the encoded result is not valid JSON", storage.ErrPermanent)

type ResolveOption func(*storage.RetryRequest)

func WithResolveID(id string) ResolveOption {
	return func(r *storage.RetryRequest) { r.ID = id }
}

func WithResolveNote(note string) ResolveOption {
	return func(r *storage.RetryRequest) { r.Resolution.Note = note }
}

func WithReplacedResult(resolvedSeq int64) ResolveOption {
	return func(r *storage.RetryRequest) { r.Resolution.Replaces = resolvedSeq }
}

func ResolveStep[In any, Out any, T any](ctx context.Context, client *Client, wf WorkflowDef[In, Out], execID string, startSeq int64, result T, opts ...ResolveOption) error {
	encoded, err := client.codec.Marshal(result)
	if err != nil {
		return fmt.Errorf("camille: marshal the result for the step started at journal seq %d: %w", startSeq, err)
	}
	request, err := client.resolution(execID, startSeq, encoded, opts)
	if err != nil {
		return err
	}
	if err := checkAgainstWorkflow(ctx, client, wf, request, reflect.TypeFor[T](), execID); err != nil {
		return err
	}
	return client.proto.RetryExecution(ctx, execID, request)
}

func checkAgainstWorkflow[In any, Out any](ctx context.Context, client *Client, wf WorkflowDef[In, Out], request storage.RetryRequest, resultType reflect.Type, execID string) error {
	ctx, cancel := context.WithTimeout(ctx, resolutionCheckBudget)
	defer cancel()
	exec, err := client.proto.GetExecution(ctx, execID)
	if err != nil {
		return err
	}
	if exec.WorkflowName != wf.name {
		return fmt.Errorf("%w: execution %q runs workflow %q, not %q", storage.ErrInvalidTransition, execID, exec.WorkflowName, wf.name)
	}
	journal, err := client.proto.LoadJournal(ctx, execID)
	if err != nil {
		return err
	}
	return engine.CheckResolution(ctx, exec, wf.Wrap(), journal, client.codec, request, resultType)
}

func (c *Client) ResolveStepEncoded(ctx context.Context, execID string, startSeq int64, encoded []byte, opts ...ResolveOption) error {
	if _, usesJSON := c.codec.(engine.JSONCodec); usesJSON && !json.Valid(encoded) {
		return errResultNotJSON
	}
	request, err := c.resolution(execID, startSeq, encoded, opts)
	if err != nil {
		return err
	}
	return c.proto.RetryExecution(ctx, execID, request)
}

func (c *Client) resolution(execID string, startSeq int64, encoded []byte, opts []ResolveOption) (storage.RetryRequest, error) {
	request := storage.RetryRequest{ID: rand.Text(), Resolution: &storage.StepResolution{Start: startSeq, Result: encoded}}
	for _, opt := range opts {
		opt(&request)
	}
	if err := c.limits.CheckPayload(engine.PayloadResolution, strconv.FormatInt(startSeq, 10), encoded); err != nil {
		return storage.RetryRequest{}, err
	}
	return request, request.Validate(execID)
}
