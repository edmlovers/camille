package storage

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound = errors.New("storage: not found")

	ErrStaleLease = errors.New("storage: stale lease or version mismatch")

	ErrExecutionCanceled = errors.New("storage: execution canceled")

	ErrExecutionFinished = errors.New("storage: execution already finished")

	ErrPermanent = errors.New("storage: request can never be accepted")

	ErrInvalidTransition = fmt.Errorf("%w: invalid state transition", ErrPermanent)
)
