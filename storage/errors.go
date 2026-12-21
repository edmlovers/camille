package storage

import "errors"

var (
	// ErrNotFound is returned when an execution or resource does not exist.
	ErrNotFound = errors.New("storage: not found")

	// ErrStaleLease is returned when a worker's lease token or expected version
	// no longer matches the stored execution (fencing token / CAS rejection).
	ErrStaleLease = errors.New("storage: stale lease or version mismatch")

	// ErrExecutionCanceled is returned by RenewLease or CommitTurn when an
	// execution has been canceled so the worker can cooperatively abort.
	ErrExecutionCanceled = errors.New("storage: execution canceled")

	// ErrInvalidTransition is returned when a requested state mutation violates
	// the execution state machine or journal sequence invariants.
	ErrInvalidTransition = errors.New("storage: invalid state transition")
)
