package engine

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/edmlovers/camille/storage"
)

const (
	reasonNoOutcomeRecorded  = "the step started but no outcome was recorded"
	reasonCanceledAtStart    = "the execution was canceled before the step ran"
	reasonInterruptedAtStart = "the turn was interrupted right after recording the start, before the step ran"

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

func (w *WorkflowContext) recordOutcomeUnknown(stepKey string, attempt int, reason string) error {
	ev := w.newStepEvent(storage.EventStepOutcomeUnknown, stepKey, attempt)
	ev.Error = recordableText(reason)
	w.write([]storage.JournalEvent{ev}, nil)
	w.logger.Error("camille: the outcome of an at-most-once step is unknown, it will not run again", "step", stepKey, "attempt", attempt, "reason", ev.Error)
	w.turn.worker.observer.outcomeUnknown(OutcomeUnknown{Execution: infoOf(w.exec), StepKey: stepKey, Attempt: attempt, StartSeq: ev.Seq - 1, Reason: ev.Error})
	w.stopIfCanceled()
	return recordedStepError(ev)
}

func (w *WorkflowContext) stopCanceledAtStart(stepKey string, attempt int) {
	stillDue := w.newStepEvent(storage.EventStepRetryScheduled, stepKey, attempt-1)
	stillDue.Error = reasonCanceledAtStart
	stillDue.WakeupAt = &stillDue.CreatedAt
	panic(suspendRetry{event: stillDue, wakeupAt: stillDue.CreatedAt})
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

func (o stepOutcome) isUnknown() bool {
	var panicked *stepPanic
	return o.contextEnded ||
		errors.As(o.err, &panicked) ||
		errors.Is(o.err, ErrOutcomeUnknown) ||
		errors.Is(o.err, context.Canceled) ||
		errors.Is(o.err, context.DeadlineExceeded)
}
