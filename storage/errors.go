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

func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	for _, definite := range []error{ErrPermanent, ErrNotFound, ErrStaleLease, ErrExecutionCanceled, ErrExecutionFinished} {
		if errors.Is(err, definite) {
			return false
		}
	}
	return true
}
