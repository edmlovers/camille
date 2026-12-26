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
	Resolution     *StepResolution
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

type retryDecision struct {
	ConfirmedStart int64  `json:"confirmed_start,omitempty"`
	ResolvedStart  int64  `json:"resolved_start,omitempty"`
	ReplacedResult int64  `json:"replaced_result,omitempty"`
	Note           string `json:"note,omitempty"`
}

func (t EventType) RepeatNeedsConfirmation() bool {
	return t == EventStepOutcomeUnknown || t == EventStepResultLost
}

func (ev JournalEvent) retryDecision() retryDecision {
	var decision retryDecision
	if ev.Type != EventRetryMarker || json.Unmarshal(ev.Payload, &decision) != nil {
		return retryDecision{}
	}
	return decision
}

func (ev JournalEvent) ConfirmedStart() int64 { return ev.retryDecision().ConfirmedStart }

func (ev JournalEvent) ResolvedStart() int64 { return ev.retryDecision().ResolvedStart }

func (ev JournalEvent) ResolutionNote() string { return ev.retryDecision().Note }

func (r RetryRequest) decision() retryDecision {
	if r.Resolution == nil {
		return retryDecision{ConfirmedStart: r.ConfirmedStart}
	}
	return retryDecision{ResolvedStart: r.Resolution.Start, ReplacedResult: r.Resolution.Replaces, Note: r.Resolution.Note}
}

func (r RetryRequest) Validate(execID string) error {
	if r.ID == "" {
		return fmt.Errorf("%w: a retry ID is required", ErrInvalidTransition)
	}
	if r.ConfirmedStart < 0 {
		return fmt.Errorf("%w: a confirmed start must be a journal sequence, got %d", ErrInvalidTransition, r.ConfirmedStart)
	}
	if err := r.validateResolution(); err != nil {
		return err
	}
	return validateNames(callerName{NameExecutionID, execID}, callerName{NameRetryID, r.ID})
}

func (r RetryRequest) Resolve(execID string, status ExecutionStatus, journal []JournalEvent, now time.Time) (added []JournalEvent, alreadyApplied bool, err error) {
	for i, ev := range journal {
		if ev.Type == EventRetryMarker && ev.StepKey == r.ID {
			return nil, true, r.requireSame(journal[i:])
		}
	}
	if status != StatusFailed && status != StatusCanceled {
		return nil, false, fmt.Errorf("%w: can only retry or resolve failed or canceled executions (current status: %s)", ErrInvalidTransition, status)
	}

	marker := JournalEvent{ExecutionID: execID, Seq: 1, Type: EventRetryMarker, StepKey: r.ID, CreatedAt: now}
	if len(journal) > 0 {
		marker.Seq = journal[len(journal)-1].Seq + 1
	}
	if decision := r.decision(); decision != (retryDecision{}) {
		marker.Payload, _ = json.Marshal(decision)
	}
	if r.Resolution == nil {
		return []JournalEvent{marker}, false, r.checkRepeat(execID, journal)
	}
	resolved, err := r.Resolution.resolve(execID, journal)
	resolved.Seq, resolved.CreatedAt = marker.Seq+1, now
	return []JournalEvent{marker, resolved}, false, err
}

func (r RetryRequest) requireSame(applied []JournalEvent) error {
	decided, requested := applied[0].retryDecision(), r.decision()
	if decided != requested {
		return fmt.Errorf("%w: retry ID %q was already applied with the decision %+v, not %+v", ErrInvalidTransition, r.ID, decided, requested)
	}
	if r.Resolution != nil && (len(applied) < 2 || applied[1].Type != EventStepResolved || !samePayload(applied[1].Payload, r.Resolution.Result)) {
		return fmt.Errorf("%w: retry ID %q was already applied with another result", ErrInvalidTransition, r.ID)
	}
	return nil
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
