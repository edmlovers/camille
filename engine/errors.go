package engine

import (
	"errors"
	"fmt"

	"github.com/edmlovers/camille/storage"
)

var (
	ErrTimeout = errors.New("camille: timeout")

	ErrWorkflowNotRegistered = errors.New("camille: workflow not registered")

	ErrOutcomeUnknown = errors.New("camille: step outcome unknown")
)

type NonRetryableError struct {
	Err error
}

func (e *NonRetryableError) Error() string {
	if e == nil || e.Err == nil {
		return "non-retryable error"
	}
	return e.Err.Error()
}

func (e *NonRetryableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return &NonRetryableError{Err: err}
}

func IsNonRetryable(err error) bool {
	var target *NonRetryableError
	return errors.As(err, &target)
}

type StepError struct {
	StepKey string
	Message string
}

func (e *StepError) Error() string {
	return e.Message
}

type OutcomeUnknownError struct {
	StepKey string
	Attempt int
	Reason  string
}

func (e *OutcomeUnknownError) Error() string {
	return fmt.Sprintf("camille: the outcome of at-most-once step %q (attempt %d) is unknown: %s", e.StepKey, e.Attempt, e.Reason)
}

func (e *OutcomeUnknownError) Unwrap() error {
	return ErrOutcomeUnknown
}

type DeterminismError struct {
	ExecutionID  string
	Seq          int64
	ExpectedType storage.EventType
	ExpectedKey  string
	ActualType   storage.EventType
	ActualKey    string
	Detail       string
}

func (e *DeterminismError) Error() string {
	violation := fmt.Sprintf("determinism violation in execution %s at seq %d", e.ExecutionID, e.Seq)
	if e.Detail == "" {
		return fmt.Sprintf("%s: expected %s[%q], actual %s[%q]", violation, e.ExpectedType, e.ExpectedKey, e.ActualType, e.ActualKey)
	}
	if e.ExpectedType == "" && e.ActualType == "" {
		return fmt.Sprintf("%s: %s", violation, e.Detail)
	}
	return fmt.Sprintf("%s: %s (expected %s[%q], actual %s[%q])", violation, e.Detail, e.ExpectedType, e.ExpectedKey, e.ActualType, e.ActualKey)
}
