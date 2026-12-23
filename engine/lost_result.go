package engine

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/edmlovers/camille/storage"
)

type ResultLostError struct {
	StepKey string
	Reason  error
}

func (e *ResultLostError) Error() string {
	return fmt.Sprintf("camille: step %q succeeded, but its result cannot be recorded: %v", e.StepKey, e.Reason)
}

func (e *ResultLostError) Unwrap() error { return e.Reason }

type unencodableResult struct {
	err error
}

func (e *unencodableResult) Error() string { return e.err.Error() }

func (e *unencodableResult) Unwrap() error { return e.err }

func UnencodableResult(err error) error {
	return &unencodableResult{err: err}
}

type oversizedResult struct {
	Size  int `json:"size"`
	Limit int `json:"limit"`
}

func (w *WorkflowContext) recordResultLoss(stepKey string, attempt int, reason error) error {
	ev := w.newStepEvent(storage.EventStepResultLost, stepKey, attempt)
	ev.Error = recordableText(reason.Error())
	var tooLarge *PayloadTooLargeError
	if errors.As(reason, &tooLarge) {
		ev.Payload, _ = json.Marshal(oversizedResult{Size: tooLarge.Size, Limit: tooLarge.Limit})
	}
	w.record(ev)
	return recordedResultLoss(ev)
}

func recordedResultLoss(ev storage.JournalEvent) *ResultLostError {
	var oversized oversizedResult
	if json.Unmarshal(ev.Payload, &oversized) == nil {
		return &ResultLostError{StepKey: ev.StepKey, Reason: &PayloadTooLargeError{Kind: PayloadStepResult, Name: ev.StepKey, Size: oversized.Size, Limit: oversized.Limit}}
	}
	return &ResultLostError{StepKey: ev.StepKey, Reason: errors.New(ev.Error)}
}
