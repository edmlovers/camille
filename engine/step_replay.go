package engine

import (
	"slices"

	"github.com/edmlovers/camille/storage"
)

type recordedStep struct {
	settled   bool
	payload   []byte
	err       error
	attempt   int
	openStart bool
	resumed   bool
}

func (w *WorkflowContext) replayStep(stepKey string, opts StepOptions) recordedStep {
	if !opts.AtMostOnce {
		w.passHandledFailure()
	}
	attempt, resumed := 0, false
	for {
		var start storage.JournalEvent
		if opts.AtMostOnce {
			start = w.replayStepStart(stepKey)
		}
		if start.Seq > 0 {
			if resolved, found := w.passResolutions(stepKey); found {
				return resolved
			}
			if _, confirmed := w.passRetryMarkers(start.Seq); confirmed {
				attempt, resumed = 0, true
				continue
			}
			w.requireOutcomeAfterStart(stepKey)
		}

		ev, found := w.recordedEvent()
		if !found {
			if start.Seq > 0 {
				return recordedStep{attempt: start.Attempt, openStart: true}
			}
			return recordedStep{attempt: attempt, resumed: resumed}
		}
		w.requireStepEvent(ev, stepKey)
		w.cursor++
		if ev.Type == storage.EventStepCompleted {
			return recordedStep{settled: true, payload: ev.Payload}
		}
		if ev.Type == storage.EventStepRetryScheduled {
			attempt, resumed = ev.Attempt, true
			continue
		}
		if start.Seq > 0 && ev.Type.RepeatNeedsConfirmation() {
			if resolved, found := w.passResolutions(stepKey); found {
				return resolved
			}
		}

		retried, confirmed := w.passRetryMarkers(start.Seq)
		if confirmed || retried && !(start.Seq > 0 && ev.Type.RepeatNeedsConfirmation()) {
			attempt, resumed = 0, true
			continue
		}
		return recordedStep{settled: true, err: recordedStepError(ev)}
	}
}

func (w *WorkflowContext) passHandledFailure() {
	if ev, found := w.recordedEvent(); found && ev.Type == storage.EventFailureHandled {
		w.cursor++
	}
}

func (w *WorkflowContext) failureLeftBehind(current recordedStep, opts StepOptions) (failure storage.JournalEvent, found bool) {
	if opts.AtMostOnce || current.resumed {
		return storage.JournalEvent{}, false
	}
	for _, ev := range slices.Backward(w.journal) {
		if ev.Type != storage.EventRetryMarker {
			return ev, ev.Type == storage.EventStepFailed || ev.Type == storage.EventStepOutcomeUnknown
		}
	}
	return storage.JournalEvent{}, false
}

func recordedStepError(outcome storage.JournalEvent) error {
	switch outcome.Type {
	case storage.EventStepResultLost:
		panic(uncatchableFailure{err: recordedResultLoss(outcome)})
	case storage.EventStepMisused:
		panic(uncatchableFailure{err: recordedMisuse(outcome)})
	case storage.EventStepOutcomeUnknown:
		return &OutcomeUnknownError{StepKey: outcome.StepKey, Attempt: outcome.Attempt, Reason: outcome.Error}
	default:
		return &StepError{StepKey: outcome.StepKey, Message: outcome.Error}
	}
}

func (w *WorkflowContext) passRetryMarkers(startSeq int64) (retried, confirmed bool) {
	for w.cursor < len(w.journal) && w.journal[w.cursor].Type == storage.EventRetryMarker {
		retried = true
		confirmed = confirmed || startSeq > 0 && w.journal[w.cursor].ConfirmedStart() == startSeq
		w.cursor++
	}
	return retried, confirmed
}

func (w *WorkflowContext) passResolutions(stepKey string) (resolved recordedStep, found bool) {
	for i := w.cursor; i < len(w.journal); i++ {
		switch ev := w.journal[i]; {
		case ev.Type == storage.EventRetryMarker:
		case ev.Type == storage.EventStepResolved && ev.StepKey == stepKey:
			resolved, found = recordedStep{settled: true, payload: ev.Payload}, true
			w.cursor = i + 1
		default:
			return resolved, found
		}
	}
	return resolved, found
}

func (w *WorkflowContext) replayStepStart(stepKey string) storage.JournalEvent {
	ev, found := w.recordedEvent()
	if !found {
		return storage.JournalEvent{}
	}
	if ev.Type != storage.EventStepStarted || ev.StepKey != stepKey {
		detail := ""
		if ev.StepKey == stepKey {
			detail = detailRecordedWithoutStart
		}
		w.abortMismatch(ev, storage.EventStepStarted, stepKey, detail)
	}
	w.cursor++
	return ev
}

func isStepOutcome(kind storage.EventType) bool {
	switch kind {
	case storage.EventStepCompleted, storage.EventStepFailed, storage.EventStepRetryScheduled, storage.EventStepOutcomeUnknown, storage.EventStepResultLost, storage.EventStepMisused:
		return true
	default:
		return false
	}
}

func (w *WorkflowContext) requireOutcomeAfterStart(stepKey string) {
	if outcome, found := w.recordedEvent(); found && !isStepOutcome(outcome.Type) {
		w.abortMismatch(outcome, storage.EventStepCompleted, stepKey, detailStartFollowedByOthers)
	}
}

func (w *WorkflowContext) requireStepEvent(ev storage.JournalEvent, stepKey string) {
	if isStepOutcome(ev.Type) && ev.StepKey == stepKey {
		return
	}
	detail := ""
	if ev.Type == storage.EventStepStarted && ev.StepKey == stepKey {
		detail = detailStepNotAtMostOnce
	}
	actual := storage.EventStepCompleted
	if ev.Type == storage.EventStepFailed || ev.Type == storage.EventStepOutcomeUnknown || ev.Type == storage.EventStepResultLost || ev.Type == storage.EventStepMisused {
		actual = ev.Type
	}
	w.abortMismatch(ev, actual, stepKey, detail)
}
