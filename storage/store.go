package storage

import (
	"context"
	"time"
)

const DefaultQueue = "default"

type ExecutionStatus string

const (
	StatusPending   ExecutionStatus = "pending"
	StatusRunning   ExecutionStatus = "running"
	StatusWaiting   ExecutionStatus = "waiting"
	StatusCompleted ExecutionStatus = "completed"
	StatusFailed    ExecutionStatus = "failed"
	StatusCanceled  ExecutionStatus = "canceled"
)

func (s ExecutionStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCanceled
}

type Execution struct {
	ID               string
	WorkflowName     string
	Queue            string
	IdempotencyKey   string
	Status           ExecutionStatus
	Version          int64
	LeaseOwner       string
	LeaseToken       int64
	LeaseExpiresAt   *time.Time
	WakeupAt         *time.Time
	WaitingSignal    string
	Attempt          int
	MaxAttempts      int
	CancelRequested  bool
	LastCommitID     string
	LastCommitStatus ExecutionStatus
	Input            []byte
	Output           []byte
	Error            string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

func (e Execution) IsLeasedUnder(leaseToken int64) bool {
	return e.Status == StatusRunning && e.LeaseToken == leaseToken
}

func (e Execution) ReadySince() time.Time {
	if e.WakeupAt != nil {
		return *e.WakeupAt
	}
	return e.UpdatedAt
}

func (e Execution) attemptsExhausted() bool {
	return e.MaxAttempts > 0 && e.Attempt >= e.MaxAttempts
}

type EventType string

const (
	EventStepCompleted      EventType = "step_completed"
	EventStepFailed         EventType = "step_failed"
	EventStepRetryScheduled EventType = "step_retry_scheduled"
	EventStepStarted        EventType = "step_started"
	EventStepOutcomeUnknown EventType = "step_outcome_unknown"
	EventStepResultLost     EventType = "step_result_lost"
	EventStepResolved       EventType = "step_resolved"
	EventStepMisused        EventType = "step_misused"
	EventFailureHandled     EventType = "step_failure_handled"
	EventSleepScheduled     EventType = "sleep_scheduled"
	EventSleepCompleted     EventType = "sleep_completed"
	EventWaitSignal         EventType = "wait_signal_scheduled"
	EventSignalReceived     EventType = "signal_received"
	EventSignalTimedOut     EventType = "signal_timed_out"
	EventVersionMarker      EventType = "version_marker"
	EventRetryMarker        EventType = "execution_retried"
)

type JournalEvent struct {
	ExecutionID string
	Seq         int64
	Type        EventType
	StepKey     string
	Attempt     int
	Payload     []byte
	Error       string
	WakeupAt    *time.Time
	CreatedAt   time.Time
}

type Signal struct {
	ID          string
	ExecutionID string
	Name        string
	Payload     []byte
	ConsumedSeq int64
	CreatedAt   time.Time
}

type ClaimedExecution struct {
	Execution Execution
}

type RecoveredExecution struct {
	ID           string
	WorkflowName string
	Status       ExecutionStatus
	Attempt      int
}

type WorkflowBacklog struct {
	WorkflowName     string
	Ready            int
	OldestReadySince time.Time
}

type SignalConsumption struct {
	ID  string
	Seq int64
}

type CommitTurnRequest struct {
	ExecutionID     string
	CommitID        string
	LeaseToken      int64
	ExpectedVersion int64
	NewStatus       ExecutionStatus
	KeepLease       bool
	CountAttempt    bool
	LeaseTTL        time.Duration
	WakeupAt        *time.Time
	WaitingSignal   string
	Output          []byte
	Error           string
	Events          []JournalEvent
	ConsumeSignal   *SignalConsumption
}

type CommitTurnResult struct {
	NewVersion     int64
	Status         ExecutionStatus
	LeaseExpiresAt *time.Time

	WokenBySignal bool

	CancelRequested bool
}

type ListExecutionsFilter struct {
	Queue        string
	Status       ExecutionStatus
	WorkflowName string
	Limit        int
}

type Store interface {
	Probe(ctx context.Context) error

	CreateExecution(ctx context.Context, exec Execution) (stored Execution, created bool, err error)

	ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]ClaimedExecution, error)

	RecoverExpired(ctx context.Context, queue string, limit int) ([]RecoveredExecution, error)

	RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error

	CommitTurn(ctx context.Context, req CommitTurnRequest) (CommitTurnResult, error)

	DeliverSignal(ctx context.Context, execID string, sig Signal) error

	ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]Signal, error)

	CancelExecution(ctx context.Context, execID string) error

	RetryExecution(ctx context.Context, execID string, retry RetryRequest) error

	GetExecution(ctx context.Context, execID string) (Execution, error)

	LoadJournal(ctx context.Context, execID string) ([]JournalEvent, error)

	ListExecutions(ctx context.Context, filter ListExecutionsFilter) ([]Execution, error)

	MeasureBacklog(ctx context.Context, queue string, limit int) ([]WorkflowBacklog, error)
}
