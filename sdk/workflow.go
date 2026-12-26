package sdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/storage"
)

type (
	RetryPolicy      = engine.RetryPolicy
	DeterminismError = engine.DeterminismError
	StepError        = engine.StepError

	OutcomeUnknownError  = engine.OutcomeUnknownError
	ResultLostError      = engine.ResultLostError
	PayloadTooLargeError = engine.PayloadTooLargeError
	JournalTooLongError  = engine.JournalTooLongError
	ResultTypeError      = engine.ResultTypeError

	RepeatNotConfirmedError = storage.RepeatNotConfirmedError
	ResolutionRejectedError = storage.ResolutionRejectedError
	WorkflowConflictError   = storage.WorkflowConflictError
	SignalConflictError     = storage.SignalConflictError
	InvalidNameError        = storage.InvalidNameError
)

var (
	ErrTimeout        = engine.ErrTimeout
	ErrOutcomeUnknown = engine.ErrOutcomeUnknown
	ErrNotCompleted   = errors.New("camille: execution has not completed yet")
)

func NonRetryable(err error) error {
	return engine.NonRetryable(err)
}

type Context struct {
	wctx *engine.WorkflowContext
}

func (c *Context) Context() context.Context { return c.wctx.Context() }

func (c *Context) ExecutionID() string { return c.wctx.ExecutionID() }

func (c *Context) WorkflowName() string { return c.wctx.WorkflowName() }

func (c *Context) Logger() *slog.Logger { return c.wctx.Logger() }

type WorkflowDef[In any, Out any] struct {
	name string
	fn   func(ctx *Context, input In) (Out, error)
}

func NewWorkflow[In any, Out any](name string, fn func(ctx *Context, input In) (Out, error)) WorkflowDef[In, Out] {
	return WorkflowDef[In, Out]{name: name, fn: fn}
}

func (w WorkflowDef[In, Out]) Name() string { return w.name }

func (w WorkflowDef[In, Out]) Wrap() engine.WorkflowFunc {
	return func(wctx *engine.WorkflowContext, rawInput []byte) ([]byte, error) {
		var in In
		wctx.DecodeInput(rawInput, &in)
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

func Register[In any, Out any](eng *engine.Engine, wf WorkflowDef[In, Out]) {
	eng.Register(wf.name, wf.Wrap())
}
