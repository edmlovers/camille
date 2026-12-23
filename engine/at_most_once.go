package engine

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/edmlovers/camille/storage"
)

const (
	reasonNoOutcomeRecorded = "the step started but no outcome was recorded"
	reasonShutdownAtStart   = "the worker shut down right after recording the start"

	detailStepNotAtMostOnce     = "the recorded step is at-most-once, but the workflow code runs it as an ordinary step"
	detailRecordedWithoutStart  = "an at-most-once step must begin with its recorded start"
	detailStartFollowedByOthers = "a recorded step start must be followed by the outcome of that step"
)

func (o StepOptions) eventsPerAttempt() int {
	if o.AtMostOnce {
		return 2
	}
	return 1
}

type stepPanic struct {
	value any
}

func (p *stepPanic) Error() string {
	return fmt.Sprintf("the step panicked: %v", p.value)
}

func (w *WorkflowContext) replayStepStart(stepKey string) (attempt int, started bool) {
	ev, found := w.recordedEvent()
	if !found {
		return 0, false
	}
	if ev.Type != storage.EventStepStarted || ev.StepKey != stepKey {
		detail := ""
		if ev.StepKey == stepKey {
			detail = detailRecordedWithoutStart
		}
		w.abortMismatch(ev, storage.EventStepStarted, stepKey, detail)
	}
	w.cursor++

	outcome, found := w.recordedEvent()
	if !found {
		return ev.Attempt, true
	}
	switch outcome.Type {
	case storage.EventStepCompleted, storage.EventStepFailed, storage.EventStepRetryScheduled, storage.EventStepOutcomeUnknown:
	default:
		w.abortMismatch(outcome, storage.EventStepCompleted, stepKey, detailStartFollowedByOthers)
	}
	return ev.Attempt, true
}

func (w *WorkflowContext) recordStepStart(stepKey string, attempt int) {
	w.checkpoint([]storage.JournalEvent{{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventStepStarted,
		StepKey:     stepKey,
		Attempt:     attempt,
		CreatedAt:   w.clock.Now(),
	}}, nil)
}

func (w *WorkflowContext) recordOutcomeUnknown(stepKey string, attempt int, reason string) error {
	reason = recordableText(reason)
	w.checkpoint([]storage.JournalEvent{{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventStepOutcomeUnknown,
		StepKey:     stepKey,
		Attempt:     attempt,
		Error:       reason,
		CreatedAt:   w.clock.Now(),
	}}, nil)
	w.logger.Error("camille: the outcome of an at-most-once step is unknown, it will not run again", "step", stepKey, "attempt", attempt, "reason", reason)
	return &OutcomeUnknownError{StepKey: stepKey, Attempt: attempt, Reason: reason}
}

func (w *WorkflowContext) containPanic(stepKey string, fn func(context.Context) ([]byte, error)) func(context.Context) ([]byte, error) {
	return func(ctx context.Context) (payload []byte, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				w.logger.Error("camille: an at-most-once step panicked", "step", stepKey, "panic", recordableText(fmt.Sprint(recovered)), "stack", string(debug.Stack()))
				payload, err = nil, &stepPanic{value: recovered}
			}
		}()
		return fn(ctx)
	}
}

func leavesOutcomeUnknown(stepCtx context.Context, err error) bool {
	var panicked *stepPanic
	return stepCtx.Err() != nil ||
		errors.As(err, &panicked) ||
		errors.Is(err, ErrOutcomeUnknown) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
