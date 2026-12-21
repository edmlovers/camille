package storage

import "errors"

var (
	ErrNotFound = errors.New("storage: not found")

	ErrStaleLease = errors.New("storage: stale lease or version mismatch")

	ErrExecutionCanceled = errors.New("storage: execution canceled")

	ErrInvalidTransition = errors.New("storage: invalid state transition")
)
