package sdk

import (
	"context"
	"fmt"
	"time"

	"github.com/edmlovers/camille/engine"
)

// StepOption configures a Step invocation.
type StepOption func(*engine.StepOptions)

// WithRetry attaches a per-step RetryPolicy.
func WithRetry(policy RetryPolicy) StepOption {
	return func(o *engine.StepOptions) {
		o.Retry = policy
	}
}

// WithStepTimeout sets a per-attempt timeout on the Step's context.Context.
func WithStepTimeout(d time.Duration) StepOption {
	return func(o *engine.StepOptions) {
		o.Timeout = d
	}
}

// Step executes fn durably and memoizes its serialized result under stepKey.
// On replay, the cached result (or terminal error) is returned without re-running fn.
func Step[T any](ctx *Context, stepKey string, fn func(context.Context) (T, error), opts ...StepOption) (T, error) {
	var zero T
	cfg := engine.StepOptions{
		Retry: engine.DefaultRetryPolicy(),
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	raw, err := ctx.wctx.RunStep(stepKey, func(stepCtx context.Context) ([]byte, error) {
		val, fnErr := fn(stepCtx)
		if fnErr != nil {
			return nil, fnErr
		}
		data, merr := ctx.wctx.Codec().Marshal(val)
		if merr != nil {
			return nil, NonRetryable(fmt.Errorf("camille: marshal step %q output: %w", stepKey, merr))
		}
		return data, nil
	}, cfg)
	if err != nil {
		return zero, err
	}

	var out T
	if len(raw) > 0 {
		if err := ctx.wctx.Codec().Unmarshal(raw, &out); err != nil {
			return zero, fmt.Errorf("camille: unmarshal step %q output: %w", stepKey, err)
		}
	}
	return out, nil
}

// Sleep durably pauses the workflow for duration d.
func Sleep(ctx *Context, d time.Duration) {
	ctx.wctx.Sleep(d)
}

// WaitOption configures a WaitForEvent invocation.
type WaitOption func(*waitConfig)

type waitConfig struct {
	timeout time.Duration
}

// WithWaitTimeout sets a durable timeout for WaitForEvent.
// If the timeout elapses before a signal arrives, WaitForEvent returns ErrTimeout.
func WithWaitTimeout(d time.Duration) WaitOption {
	return func(c *waitConfig) {
		c.timeout = d
	}
}

// WaitForEvent parks the workflow until a signal with signalName arrives in the
// execution's FIFO inbox (or immediately consumes one if already buffered).
func WaitForEvent[T any](ctx *Context, signalName string, opts ...WaitOption) (T, error) {
	var zero T
	var cfg waitConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	raw, err := ctx.wctx.WaitForEvent(signalName, cfg.timeout)
	if err != nil {
		return zero, err
	}

	var out T
	if len(raw) > 0 {
		if err := ctx.wctx.Codec().Unmarshal(raw, &out); err != nil {
			return zero, fmt.Errorf("camille: unmarshal signal %q payload: %w", signalName, err)
		}
	}
	return out, nil
}

// Version records and validates a Temporal-style workflow evolution marker.
func Version(ctx *Context, changeID string, minSupported, maxSupported int) int {
	return ctx.wctx.Version(changeID, minSupported, maxSupported)
}
