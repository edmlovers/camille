package storage

import (
	"fmt"
	"slices"
)

type StepResolution struct {
	Start    int64
	Replaces int64
	Result   []byte
	Note     string
}

type ResolutionRejectedError struct {
	ExecutionID string
	StepKey     string
	Attempt     int
	StartSeq    int64
	ResolvedSeq int64
}

func (e *ResolutionRejectedError) Error() string {
	step := fmt.Sprintf("storage: at-most-once step %q of execution %q (attempt %d, started at journal seq %d)", e.StepKey, e.ExecutionID, e.Attempt, e.StartSeq)
	if e.ResolvedSeq > 0 {
		return fmt.Sprintf("%s was already resolved at journal seq %d: another result must name start %d and replace %d", step, e.ResolvedSeq, e.StartSeq, e.ResolvedSeq)
	}
	return fmt.Sprintf("%s has no operator result yet: the resolution must name start %d and replace nothing", step, e.StartSeq)
}

func (e *ResolutionRejectedError) Unwrap() error { return ErrInvalidTransition }

func (t EventType) RecordedByOperator() bool {
	return t == EventRetryMarker || t == EventStepResolved
}

func (r RetryRequest) validateResolution() error {
	if r.Resolution == nil {
		return nil
	}
	if r.ConfirmedStart != 0 {
		return fmt.Errorf("%w: a retry either repeats a step or resolves it, not both", ErrInvalidTransition)
	}
	if r.Resolution.Start <= 0 || r.Resolution.Replaces < 0 {
		return fmt.Errorf("%w: a resolution must name journal sequences, got start %d and replaced result %d", ErrInvalidTransition, r.Resolution.Start, r.Resolution.Replaces)
	}
	return ValidateName(NameResolutionNote, r.Resolution.Note)
}

func (s StepResolution) resolve(execID string, journal []JournalEvent) (JournalEvent, error) {
	unresolved, resolvedSeq := beforeResolutions(journal)
	start, _, _ := lastUnsettledStart(unresolved)
	if start.Seq == 0 {
		return JournalEvent{}, fmt.Errorf("%w: execution %q does not end with an at-most-once step whose outcome or result is missing, so start %d cannot be resolved", ErrInvalidTransition, execID, s.Start)
	}
	if start.Seq != s.Start || resolvedSeq != s.Replaces {
		return JournalEvent{}, &ResolutionRejectedError{ExecutionID: execID, StepKey: start.StepKey, Attempt: start.Attempt, StartSeq: start.Seq, ResolvedSeq: resolvedSeq}
	}
	return JournalEvent{ExecutionID: execID, Type: EventStepResolved, StepKey: start.StepKey, Attempt: start.Attempt, Payload: slices.Clone(s.Result)}, nil
}

func beforeResolutions(journal []JournalEvent) (unresolved []JournalEvent, lastResolved int64) {
	unresolved = journal
	for i, ev := range slices.Backward(journal) {
		switch ev.Type {
		case EventRetryMarker:
		case EventStepResolved:
			unresolved, lastResolved = journal[:i], max(lastResolved, ev.Seq)
		default:
			return unresolved, lastResolved
		}
	}
	return unresolved, lastResolved
}
