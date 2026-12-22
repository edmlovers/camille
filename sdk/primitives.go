package sdk

import (
	"context"
	"fmt"
	"time"

	"github.com/edmlovers/camille/engine"
)

type StepOption func(*engine.StepOptions)

func WithRetry(policy RetryPolicy) StepOption {
	return func(o *engine.StepOptions) {
		o.Retry = policy
	}
}

func WithStepTimeout(d time.Duration) StepOption {
	return func(o *engine.StepOptions) {
		o.Timeout = d
	}
}

func WithAtMostOnce() StepOption {
	return func(o *engine.StepOptions) {
		o.AtMostOnce = true
	}
}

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

func Sleep(ctx *Context, d time.Duration) {
	ctx.wctx.Sleep(d)
}

type WaitOption func(*waitConfig)

type waitConfig struct {
	timeout time.Duration
}

func WithWaitTimeout(d time.Duration) WaitOption {
	return func(c *waitConfig) {
		c.timeout = d
	}
}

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

func Version(ctx *Context, changeID string, minSupported, maxSupported int) int {
	return ctx.wctx.Version(changeID, minSupported, maxSupported)
}
