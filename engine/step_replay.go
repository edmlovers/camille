package engine

import "github.com/edmlovers/camille/storage"

type recordedStep struct {
	settled   bool
	payload   []byte
	err       error
	attempt   int
	openStart bool
}

func (w *WorkflowContext) replayStep(stepKey string, opts StepOptions) recordedStep {
	attempt := 0
	for {
		var start storage.JournalEvent
		if opts.AtMostOnce {
			start = w.replayStepStart(stepKey)
		}
		if start.Seq > 0 {
			if _, confirmed := w.passRetryMarkers(start.Seq); confirmed {
				attempt = 0
				continue
			}
			w.requireOutcomeAfterStart(stepKey)
		}

		ev, found := w.recordedEvent()
		if !found {
			if start.Seq > 0 {
				return recordedStep{attempt: start.Attempt, openStart: true}
			}
			return recordedStep{attempt: attempt}
		}
		w.requireStepEvent(ev, stepKey)
		w.cursor++
		if ev.Type == storage.EventStepCompleted {
			return recordedStep{settled: true, payload: ev.Payload}
		}
		if ev.Type == storage.EventStepRetryScheduled {
			attempt = ev.Attempt
			continue
		}

		retried, confirmed := w.passRetryMarkers(start.Seq)
		if confirmed || retried && !needsConfirmation(ev, opts) {
			attempt = 0
			continue
		}
		return recordedStep{settled: true, err: recordedStepError(ev)}
	}
}

func needsConfirmation(outcome storage.JournalEvent, opts StepOptions) bool {
	return outcome.Type == storage.EventStepOutcomeUnknown || opts.AtMostOnce && outcome.Type == storage.EventStepResultTooLarge
}

func recordedStepError(outcome storage.JournalEvent) error {
	switch outcome.Type {
	case storage.EventStepResultTooLarge:
		panic(limitExceeded{err: recordedOversizedResult(outcome)})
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
	case storage.EventStepCompleted, storage.EventStepFailed, storage.EventStepRetryScheduled, storage.EventStepOutcomeUnknown, storage.EventStepResultTooLarge:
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
	if ev.Type == storage.EventStepFailed || ev.Type == storage.EventStepOutcomeUnknown || ev.Type == storage.EventStepResultTooLarge {
		actual = ev.Type
	}
	w.abortMismatch(ev, actual, stepKey, detail)
}
