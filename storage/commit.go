package storage

import "fmt"

func (r CommitTurnRequest) Validate() error {
	if r.CommitID == "" {
		return fmt.Errorf("%w: commit ID is required", ErrInvalidTransition)
	}
	if r.KeepLease != (r.NewStatus == StatusRunning) {
		return fmt.Errorf("%w: a commit keeps the lease exactly when the execution stays running (status %q, keep lease %t)", ErrInvalidTransition, r.NewStatus, r.KeepLease)
	}
	if r.CountAttempt && r.NewStatus != StatusPending {
		return fmt.Errorf("%w: only a release to pending can count an attempt (status %q)", ErrInvalidTransition, r.NewStatus)
	}
	if r.CountAttempt && len(r.Events) > 0 {
		return fmt.Errorf("%w: a commit with journal events is progress and cannot count an attempt", ErrInvalidTransition)
	}
	return nil
}
