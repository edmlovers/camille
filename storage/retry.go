package storage

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

type RetryRequest struct {
	ID             string
	ConfirmedStart int64
}

type RepeatNotConfirmedError struct {
	ExecutionID string
	StepKey     string
	Attempt     int
	StartSeq    int64
	ResultLost  bool
}

func (e *RepeatNotConfirmedError) Error() string {
	reason := "its outcome is unknown, so its side effect may already have happened"
	if e.ResultLost {
		reason = "it already succeeded and only its result could not be recorded"
	}
	return fmt.Sprintf("storage: retrying execution %q would repeat at-most-once step %q (attempt %d, started at journal seq %d): %s; the retry must confirm start %d to repeat it",
		e.ExecutionID, e.StepKey, e.Attempt, e.StartSeq, reason, e.StartSeq)
}

func (e *RepeatNotConfirmedError) Unwrap() error { return ErrInvalidTransition }

type retryConfirmation struct {
	ConfirmedStart int64 `json:"confirmed_start"`
}

func (t EventType) RepeatNeedsConfirmation() bool {
	return t == EventStepOutcomeUnknown || t == EventStepResultLost
}

func (ev JournalEvent) ConfirmedStart() int64 {
	var confirmation retryConfirmation
	if ev.Type != EventRetryMarker || json.Unmarshal(ev.Payload, &confirmation) != nil {
		return 0
	}
	return confirmation.ConfirmedStart
}

func (r RetryRequest) Validate(execID string) error {
	if r.ID == "" {
		return fmt.Errorf("%w: a retry ID is required", ErrInvalidTransition)
	}
	if r.ConfirmedStart < 0 {
		return fmt.Errorf("%w: a confirmed start must be a journal sequence, got %d", ErrInvalidTransition, r.ConfirmedStart)
	}
	return validateNames(callerName{NameExecutionID, execID}, callerName{NameRetryID, r.ID})
}

func (r RetryRequest) Resolve(execID string, status ExecutionStatus, journal []JournalEvent, now time.Time) (marker JournalEvent, alreadyApplied bool, err error) {
	for _, ev := range journal {
		if ev.Type != EventRetryMarker || ev.StepKey != r.ID {
			continue
		}
		if ev.ConfirmedStart() != r.ConfirmedStart {
			return JournalEvent{}, false, fmt.Errorf("%w: retry %q was already applied with confirmed start %d, not %d", ErrInvalidTransition, r.ID, ev.ConfirmedStart(), r.ConfirmedStart)
		}
		return JournalEvent{}, true, nil
	}
	if status != StatusFailed && status != StatusCanceled {
		return JournalEvent{}, false, fmt.Errorf("%w: can only retry failed or canceled executions (current status: %s)", ErrInvalidTransition, status)
	}
	if err := r.checkRepeat(execID, journal); err != nil {
		return JournalEvent{}, false, err
	}

	marker = JournalEvent{ExecutionID: execID, Seq: 1, Type: EventRetryMarker, StepKey: r.ID, CreatedAt: now}
	if len(journal) > 0 {
		marker.Seq = journal[len(journal)-1].Seq + 1
	}
	if r.ConfirmedStart > 0 {
		marker.Payload, _ = json.Marshal(retryConfirmation{ConfirmedStart: r.ConfirmedStart})
	}
	return marker, false, nil
}

func (r RetryRequest) checkRepeat(execID string, journal []JournalEvent) error {
	start, resultLost, confirmed := lastUnsettledStart(journal)
	if start.Seq == r.ConfirmedStart || confirmed && r.ConfirmedStart == 0 {
		return nil
	}
	if start.Seq == 0 {
		return fmt.Errorf("%w: no at-most-once step started at journal seq %d is waiting for confirmation", ErrInvalidTransition, r.ConfirmedStart)
	}
	return &RepeatNotConfirmedError{
		ExecutionID: execID,
		StepKey:     start.StepKey,
		Attempt:     start.Attempt,
		StartSeq:    start.Seq,
		ResultLost:  resultLost,
	}
}

func lastUnsettledStart(journal []JournalEvent) (start JournalEvent, resultLost, confirmed bool) {
	var confirmations []int64
	outcomeSeen := false
	for _, ev := range slices.Backward(journal) {
		switch {
		case ev.Type == EventRetryMarker:
			confirmations = append(confirmations, ev.ConfirmedStart())
		case ev.Type == EventStepStarted:
			return ev, resultLost, slices.Contains(confirmations, ev.Seq)
		case ev.Type.RepeatNeedsConfirmation():
			if outcomeSeen {
				return JournalEvent{}, false, false
			}
			outcomeSeen = true
			resultLost = ev.Type == EventStepResultLost
		default:
			return JournalEvent{}, false, false
		}
	}
	return JournalEvent{}, false, false
}
