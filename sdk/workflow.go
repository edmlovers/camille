package sdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/edmlovers/camille/engine"
)

// Re-export core error & retry types so workflow code only needs to import sdk.
type (
	RetryPolicy      = engine.RetryPolicy
	DeterminismError = engine.DeterminismError
	StepError        = engine.StepError
)

var (
	ErrTimeout      = engine.ErrTimeout
	ErrNotCompleted = errors.New("camille: execution has not completed yet")
)

// NonRetryable wraps err so the step's RetryPolicy will not retry it.
func NonRetryable(err error) error {
	return engine.NonRetryable(err)
}

// Context is the durable workflow context passed to user workflow functions.
type Context struct {
	wctx *engine.WorkflowContext
}

// Context returns the underlying Go context.
func (c *Context) Context() context.Context { return c.wctx.Context() }

// ExecutionID returns the unique ID of the running execution.
func (c *Context) ExecutionID() string { return c.wctx.ExecutionID() }

// WorkflowName returns the registered name of the running workflow.
func (c *Context) WorkflowName() string { return c.wctx.WorkflowName() }

// Now returns the current time from the engine's injected Clock.
func (c *Context) Now() time.Time { return c.wctx.Now() }

// Logger returns a structured logger scoped to this execution.
func (c *Context) Logger() *slog.Logger { return c.wctx.Logger() }

// WorkflowDef is a typed handle identifying a workflow's name, input type,
// output type, and handler implementation.
type WorkflowDef[In any, Out any] struct {
	name string
	fn   func(ctx *Context, input In) (Out, error)
}

// NewWorkflow creates a typed WorkflowDef handle.
func NewWorkflow[In any, Out any](name string, fn func(ctx *Context, input In) (Out, error)) WorkflowDef[In, Out] {
	return WorkflowDef[In, Out]{name: name, fn: fn}
}

// Name returns the workflow's registered name.
func (w WorkflowDef[In, Out]) Name() string { return w.name }

// Wrap converts a typed WorkflowDef into a low-level engine.WorkflowFunc.
func (w WorkflowDef[In, Out]) Wrap() engine.WorkflowFunc {
	return func(wctx *engine.WorkflowContext, rawInput []byte) ([]byte, error) {
		var in In
		if len(rawInput) > 0 {
			if err := wctx.Codec().Unmarshal(rawInput, &in); err != nil {
				return nil, fmt.Errorf("camille: unmarshal workflow %q input: %w", w.name, err)
			}
		}
		out, err := w.fn(&Context{wctx: wctx}, in)
		if err != nil {
			return nil, err
		}
		rawOut, err := wctx.Codec().Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("camille: marshal workflow %q output: %w", w.name, err)
		}
		return rawOut, nil
	}
}

// Register registers a typed WorkflowDef with eng.
func Register[In any, Out any](eng *engine.Engine, wf WorkflowDef[In, Out]) {
	eng.Register(wf.name, wf.Wrap())
}
