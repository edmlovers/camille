package storage

import "fmt"

func (r CommitTurnRequest) Validate() error {
	if r.CommitID == "" {
		return fmt.Errorf("%w: commit ID is required", ErrInvalidTransition)
	}
	if r.KeepLease != (r.NewStatus == StatusRunning) {
		return fmt.Errorf("%w: a commit keeps the lease exactly when the execution stays running (status %q, keep lease %t)", ErrInvalidTransition, r.NewStatus, r.KeepLease)
	}
	switch r.NewStatus {
	case StatusPending, StatusRunning, StatusWaiting, StatusCompleted, StatusFailed, StatusCanceled:
	default:
		return fmt.Errorf("%w: unknown status %q", ErrInvalidTransition, r.NewStatus)
	}
	if r.NewStatus == StatusWaiting && r.WakeupAt == nil && r.WaitingSignal == "" {
		return fmt.Errorf("%w: a waiting execution needs a wakeup time or a signal name", ErrInvalidTransition)
	}
	if r.NewStatus != StatusWaiting && r.WaitingSignal != "" {
		return fmt.Errorf("%w: only a waiting execution can wait for signal %q (status %q)", ErrInvalidTransition, r.WaitingSignal, r.NewStatus)
	}
	if r.ConsumeSignal != nil && r.ConsumeSignal.ID != "" && r.ConsumeSignal.Seq <= 0 {
		return fmt.Errorf("%w: consuming signal %q needs a positive journal sequence", ErrInvalidTransition, r.ConsumeSignal.ID)
	}
	if r.CountAttempt && r.NewStatus != StatusPending {
		return fmt.Errorf("%w: only a release to pending can count an attempt (status %q)", ErrInvalidTransition, r.NewStatus)
	}
	if r.CountAttempt && len(r.Events) > 0 {
		return fmt.Errorf("%w: a commit with journal events is progress and cannot count an attempt", ErrInvalidTransition)
	}
	return nil
}
