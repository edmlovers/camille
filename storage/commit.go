package storage

import (
	"fmt"
	"time"
)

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
	return r.validateNames()
}

func (r CommitTurnRequest) validateNames() error {
	names := []callerName{{NameExecutionID, r.ExecutionID}, {NameCommitID, r.CommitID}, {NameSignal, r.WaitingSignal}}
	if r.ConsumeSignal != nil {
		names = append(names, callerName{NameSignalID, r.ConsumeSignal.ID})
	}
	for _, ev := range r.Events {
		names = append(names, callerName{NameStepKey, ev.StepKey})
	}
	return validateNames(names...)
}

type CommitResolution struct {
	Execution      Execution
	Result         CommitTurnResult
	AlreadyApplied bool
}

func (r CommitTurnRequest) Resolve(current Execution, anotherSignalBuffered bool, now time.Time) (CommitResolution, error) {
	if current.LastCommitID == r.CommitID {
		return r.resolveResend(current)
	}
	if !current.IsLeasedUnder(r.LeaseToken) || current.Version != r.ExpectedVersion {
		return CommitResolution{}, ErrStaleLease
	}

	next := current
	next.Status = r.NewStatus
	next.WakeupAt = r.WakeupAt
	next.WaitingSignal = r.WaitingSignal
	if r.WaitingSignal != "" && anotherSignalBuffered {
		next.Status = StatusPending
		next.WakeupAt = nil
		next.WaitingSignal = ""
	}
	if len(r.Events) > 0 {
		next.Attempt = 0
	}
	failure := r.Error
	if current.CancelRequested && !r.KeepLease && !next.Status.IsTerminal() {
		next.Status = StatusCanceled
	} else if r.CountAttempt {
		next.Attempt++
		if next.attemptsExhausted() {
			next.Status = StatusFailed
			failure = fmt.Sprintf("max execution attempts (%d) exceeded: %s", next.MaxAttempts, r.Error)
		}
	}
	if next.Status.IsTerminal() {
		next.WakeupAt = nil
		next.WaitingSignal = ""
		if failure != "" {
			next.Error = failure
		}
	}
	if r.Output != nil {
		next.Output = r.Output
	}
	if r.KeepLease {
		expires := now.Add(r.LeaseTTL)
		next.LeaseExpiresAt = &expires
	} else {
		next.LeaseOwner = ""
		next.LeaseExpiresAt = nil
	}
	next.LastCommitID = r.CommitID
	next.LastCommitStatus = next.Status
	next.Version++
	next.UpdatedAt = now
	return CommitResolution{Execution: next, Result: r.resultOf(next)}, nil
}

func (r CommitTurnRequest) resolveResend(current Execution) (CommitResolution, error) {
	if r.KeepLease && !current.IsLeasedUnder(r.LeaseToken) {
		return CommitResolution{}, ErrStaleLease
	}
	return CommitResolution{Execution: current, Result: r.resultOf(current), AlreadyApplied: true}, nil
}

func (r CommitTurnRequest) resultOf(committed Execution) CommitTurnResult {
	result := CommitTurnResult{
		NewVersion:    r.ExpectedVersion + 1,
		Status:        committed.LastCommitStatus,
		WokenBySignal: r.WaitingSignal != "" && committed.LastCommitStatus == StatusPending,
	}
	if r.KeepLease {
		result.LeaseExpiresAt = committed.LeaseExpiresAt
		result.CancelRequested = committed.CancelRequested
	}
	return result
}
