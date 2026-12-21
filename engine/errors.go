package engine

import (
	"errors"
	"fmt"

	"github.com/edmlovers/camille/storage"
)

var (
	// ErrTimeout is returned by WaitForEvent when its timeout elapses before a signal arrives.
	ErrTimeout = errors.New("camille: timeout")

	// ErrWorkflowNotRegistered is returned when a worker claims an execution for an unknown workflow.
	ErrWorkflowNotRegistered = errors.New("camille: workflow not registered")
)

// NonRetryableError wraps an error so the step retry policy will not retry it.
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

// NonRetryable marks err as terminal so the step will not be retried.
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return &NonRetryableError{Err: err}
}

// IsNonRetryable reports whether err (or any wrapped error) is marked NonRetryable.
func IsNonRetryable(err error) bool {
	var target *NonRetryableError
	return errors.As(err, &target)
}

// StepError represents a persisted terminal error returned by a Step on replay.
type StepError struct {
	StepKey string
	Message string
}

func (e *StepError) Error() string {
	return e.Message
}

// DeterminismError is raised when workflow code diverges from its recorded journal.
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
	if e.Detail != "" {
		return fmt.Sprintf("determinism violation in execution %s at seq %d: %s (expected %s[%q], actual %s[%q])",
			e.ExecutionID, e.Seq, e.Detail, e.ExpectedType, e.ExpectedKey, e.ActualType, e.ActualKey)
	}
	return fmt.Sprintf("determinism violation in execution %s at seq %d: expected %s[%q], actual %s[%q]",
		e.ExecutionID, e.Seq, e.ExpectedType, e.ExpectedKey, e.ActualType, e.ActualKey)
}
