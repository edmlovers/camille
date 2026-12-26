package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/edmlovers/camille/storage"
)

type stepOutcome struct {
	payload      []byte
	resultLoss   error
	err          error
	refused      *refusedCall
	interruption error
	contextEnded bool
}

func (o stepOutcome) lostLease() bool {
	return o.interruption != nil && !errors.Is(o.interruption, errShutdown) && !errors.Is(o.interruption, storage.ErrExecutionCanceled)
}

func (w *WorkflowContext) newStepEvent(kind storage.EventType, stepKey string, attempt int) storage.JournalEvent {
	ev := w.newEvent(kind, stepKey)
	ev.Attempt = attempt
	return ev
}

func (w *WorkflowContext) RunStep(stepKey string, fn func(context.Context) ([]byte, error), opts StepOptions) (payload []byte, err error) {
	w.perform(fmt.Sprintf("Step %q", stepKey), func() { payload, err = w.runStep(stepKey, fn, opts) })
	return payload, err
}

func (w *WorkflowContext) runStep(stepKey string, fn func(context.Context) ([]byte, error), opts StepOptions) ([]byte, error) {
	if stepKey == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventStepCompleted,
			Detail:      "stepKey must not be empty",
		}})
	}
	w.requireValidName(storage.NameStepKey, stepKey)

	recorded := w.replayStep(stepKey, opts)
	if recorded.settled {
		return recorded.payload, recorded.err
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}

	if recorded.openStart {
		w.requireJournalRoom(fmt.Sprintf("the unknown outcome of step %q", stepKey), 1)
		return nil, w.recordOutcomeUnknown(stepKey, recorded.attempt, reasonNoOutcomeRecorded)
	}

	w.stopIfInterrupted()
	if w.turn.isDraining() {
		panic(interrupted{cause: errShutdown})
	}
	handled, movesPastFailure := w.failureLeftBehind(recorded, opts)
	needed := opts.eventsPerAttempt()
	if movesPastFailure {
		needed++
	}
	w.requireJournalRoom(fmt.Sprintf("step %q", stepKey), needed)
	if movesPastFailure {
		w.record(w.newStepEvent(storage.EventFailureHandled, handled.StepKey, handled.Attempt))
		w.stopIfInterrupted()
	}

	attempt := recorded.attempt + 1
	if opts.AtMostOnce {
		w.write([]storage.JournalEvent{w.newStepEvent(storage.EventStepStarted, stepKey, attempt)}, nil)
		unconfirmed := w.turn.confirmLease()
		if w.turn.isCanceled() {
			w.stopCanceledAtStart(stepKey, attempt)
		}
		w.stopIfCanceled()
		if unconfirmed != nil || interruptionOf(w.ctx) != nil {
			return nil, w.recordOutcomeUnknown(stepKey, attempt, reasonInterruptedAtStart)
		}
		fn = w.containPanic(stepKey, fn)
	} else if err := w.turn.confirmLease(); err != nil {
		panic(interrupted{cause: err})
	}
	return w.recordStepOutcome(stepKey, attempt, opts, w.attemptStep(stepKey, attempt, fn, opts.Timeout))
}

func (w *WorkflowContext) attemptStep(stepKey string, attempt int, fn func(context.Context) ([]byte, error), timeout time.Duration) stepOutcome {
	stepCtx := w.ctx
	if timeout > 0 {
		var cancelStep context.CancelFunc
		stepCtx, cancelStep = context.WithTimeout(w.ctx, timeout)
		defer cancelStep()
	}

	start := w.clock.Now()
	w.turn.worker.observer.stepStarted(StepStart{Execution: infoOf(w.exec), StepKey: stepKey, Attempt: attempt})
	w.guard.ranStep = true
	payload, err := fn(stepCtx)
	outcome := stepOutcome{payload: payload, err: err, refused: w.guard.takeRefusedCall()}
	if unencodable, succeeded := err.(*unencodableResult); succeeded {
		outcome.err, outcome.resultLoss = nil, unencodable.err
	} else if err == nil {
		outcome.resultLoss = w.limits.CheckPayload(PayloadStepResult, stepKey, payload)
	}
	reported := cmp.Or(outcome.err, outcome.resultLoss)
	if outcome.refused != nil {
		reported = outcome.refused
	}
	w.turn.worker.observer.stepEnded(StepEnd{Execution: infoOf(w.exec), StepKey: stepKey, Attempt: attempt, Duration: w.clock.Now().Sub(start), Err: reported})

	outcome.interruption = interruptionOf(stepCtx)
	outcome.contextEnded = stepCtx.Err() != nil
	return outcome
}

func (w *WorkflowContext) recordStepOutcome(stepKey string, attempt int, opts StepOptions, outcome stepOutcome) ([]byte, error) {
	switch {
	case outcome.refused != nil:
		return nil, w.recordRefusedCall(stepKey, attempt, opts.AtMostOnce, outcome.refused)
	case outcome.lostLease():
		panic(interrupted{cause: outcome.interruption})
	case outcome.resultLoss != nil:
		panic(uncatchableFailure{err: w.recordResultLoss(stepKey, attempt, outcome.resultLoss)})
	case outcome.err == nil:
		completed := w.newStepEvent(storage.EventStepCompleted, stepKey, attempt)
		completed.Payload = outcome.payload
		w.record(completed)
		return outcome.payload, nil
	case opts.AtMostOnce && outcome.isUnknown():
		return nil, w.recordOutcomeUnknown(stepKey, attempt, outcome.err.Error())
	case !opts.AtMostOnce && outcome.interruption != nil:
		panic(interrupted{cause: outcome.interruption})
	case !IsNonRetryable(outcome.err) && attempt < opts.Retry.MaxAttempts:
		scheduled := w.newStepEvent(storage.EventStepRetryScheduled, stepKey, attempt)
		wakeupAt := scheduled.CreatedAt.Add(opts.Retry.Backoff(attempt))
		scheduled.Error = recordableText(outcome.err.Error())
		scheduled.WakeupAt = &wakeupAt
		panic(suspendRetry{event: scheduled, wakeupAt: wakeupAt})
	}
	failed := w.newStepEvent(storage.EventStepFailed, stepKey, attempt)
	failed.Error = recordableText(outcome.err.Error())
	w.record(failed)
	return nil, recordedStepError(failed)
}
