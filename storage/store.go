package storage

import (
	"context"
	"time"
)

// DefaultQueue is the queue assigned to executions when none is specified.
const DefaultQueue = "default"

// ExecutionStatus represents the lifecycle state of a workflow execution.
type ExecutionStatus string

const (
	StatusPending   ExecutionStatus = "pending"
	StatusRunning   ExecutionStatus = "running"
	StatusWaiting   ExecutionStatus = "waiting"
	StatusCompleted ExecutionStatus = "completed"
	StatusFailed    ExecutionStatus = "failed"
	StatusCanceled  ExecutionStatus = "canceled"
)

// IsTerminal reports whether the status is a final, non-runnable state.
func (s ExecutionStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCanceled
}

// Execution is the primary partition entity stored per workflow run.
type Execution struct {
	ID              string
	WorkflowName    string
	Queue           string
	IdempotencyKey  string
	Status          ExecutionStatus
	Version         int64
	LeaseOwner      string
	LeaseToken      int64
	LeaseExpiresAt  *time.Time
	WakeupAt        *time.Time
	WaitingSignal   string
	Attempt         int
	MaxAttempts     int
	CancelRequested bool
	Input           []byte
	Output          []byte
	Error           string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// EventType identifies the kind of durable journal entry.
type EventType string

const (
	EventStepCompleted      EventType = "step_completed"
	EventStepFailed         EventType = "step_failed"
	EventStepRetryScheduled EventType = "step_retry_scheduled"
	EventSleepScheduled     EventType = "sleep_scheduled"
	EventSleepCompleted     EventType = "sleep_completed"
	EventWaitSignal         EventType = "wait_signal_scheduled"
	EventSignalReceived     EventType = "signal_received"
	EventSignalTimedOut     EventType = "signal_timed_out"
	EventVersionMarker      EventType = "version_marker"
)

// JournalEvent is an immutable append-only record keyed by (ExecutionID, Seq).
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

// Signal is an idempotent external event delivered to an execution's inbox.
type Signal struct {
	ID          string
	ExecutionID string
	Name        string
	Payload     []byte
	ConsumedSeq int64
	CreatedAt   time.Time
}

// ClaimedExecution is returned by ClaimExecutions with its updated lease metadata.
type ClaimedExecution struct {
	Execution Execution
}

// CommitTurnRequest describes an atomic state transition + journal append for a
// single ExecutionID guarded by (LeaseToken, ExpectedVersion).
type CommitTurnRequest struct {
	ExecutionID      string
	LeaseToken       int64
	ExpectedVersion  int64
	NewStatus        ExecutionStatus
	KeepLease        bool
	LeaseTTL         time.Duration
	WakeupAt         *time.Time
	WaitingSignal    string
	Output           []byte
	Error            string
	Events           []JournalEvent
	ConsumeSignalID  string
	ConsumeSignalSeq int64
}

// CommitTurnResult returns the updated CAS version and lease expiration.
type CommitTurnResult struct {
	NewVersion     int64
	LeaseExpiresAt *time.Time
	// WokenBySignal is true when a CommitTurn requesting StatusWaiting detected
	// an already-buffered signal for WaitingSignal and transitioned to StatusPending
	// instead to prevent lost wakeups.
	WokenBySignal bool
}

// ListExecutionsFilter narrows execution queries for inspection and debugging.
type ListExecutionsFilter struct {
	Queue        string
	Status       ExecutionStatus
	WorkflowName string
	Limit        int
}

// Store is the single-partition storage SPI implemented by all backends.
type Store interface {
	// CreateExecution inserts a new execution. If IdempotencyKey is non-empty and
	// an execution with the same (Queue, IdempotencyKey) already exists, it returns
	// the existing execution with created=false and err=nil.
	CreateExecution(ctx context.Context, exec Execution) (stored Execution, created bool, err error)

	// ClaimExecutions leases up to limit runnable executions for queue.
	ClaimExecutions(ctx context.Context, workerID string, queue string, leaseTTL time.Duration, limit int) ([]ClaimedExecution, error)

	// RenewLease extends the lease of a running execution matching leaseToken.
	// Returns ErrStaleLease if leaseToken does not match, or ErrExecutionCanceled
	// if cancellation has been requested.
	RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error

	// CommitTurn atomically appends journal events, optionally marks a signal as
	// consumed, and updates the execution state if (LeaseToken, ExpectedVersion) match.
	CommitTurn(ctx context.Context, req CommitTurnRequest) (CommitTurnResult, error)

	// DeliverSignal idempotently records an external signal and wakes the execution
	// if it is currently waiting for this signal name.
	DeliverSignal(ctx context.Context, execID string, sig Signal) error

	// ListUnconsumedSignals returns unconsumed signals for (execID, name) in FIFO order.
	ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]Signal, error)

	// CancelExecution cancels a pending/waiting execution immediately, or marks a
	// running execution with CancelRequested so its worker aborts cooperatively.
	CancelExecution(ctx context.Context, execID string) error

	// RetryExecution resets a failed or canceled execution back to pending.
	RetryExecution(ctx context.Context, execID string) error

	// GetExecution fetches the current execution state.
	GetExecution(ctx context.Context, execID string) (Execution, error)

	// LoadJournal returns all journal events for execID ordered by Seq ascending.
	LoadJournal(ctx context.Context, execID string) ([]JournalEvent, error)

	// ListExecutions returns executions matching filter ordered by CreatedAt descending.
	ListExecutions(ctx context.Context, filter ListExecutionsFilter) ([]Execution, error)
}
