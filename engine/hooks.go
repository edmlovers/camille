package engine

import (
	"time"

	"github.com/edmlovers/camille/storage"
)

type Hooks struct {
	OnTurnStart func(TurnStart)
	OnTurnEnd   func(TurnEnd)
	OnStepStart func(StepStart)
	OnStepEnd   func(StepEnd)

	OnLeaseLost          func(LeaseLost)
	OnLeasesRecovered    func(LeasesRecovered)
	OnMismatch           func(Mismatch)
	OnPoisonPill         func(PoisonPill)
	OnOutcomeUnknown     func(OutcomeUnknown)
	OnStorageUnavailable func(StorageUnavailable)
	OnStorageRestored    func(StorageRestored)
}

type ExecutionInfo struct {
	ID           string
	WorkflowName string
	Queue        string
}

type TurnStart struct {
	Execution ExecutionInfo
}

type TurnEnd struct {
	Execution ExecutionInfo
	Status    storage.ExecutionStatus
	Duration  time.Duration
	Err       error
}

type StepStart struct {
	Execution ExecutionInfo
	StepKey   string
	Attempt   int
}

type StepEnd struct {
	Execution ExecutionInfo
	StepKey   string
	Attempt   int
	Duration  time.Duration
	Err       error
}

type LeaseLost struct {
	Execution ExecutionInfo
	Err       error
}

type LeasesRecovered struct {
	Queue      string
	Executions []storage.RecoveredExecution
}

type Mismatch struct {
	Execution ExecutionInfo
	Attempt   int
	RetryAt   time.Time
	Err       error
}

type PoisonPill struct {
	Execution ExecutionInfo
	Attempt   int
	Err       error
}

type OutcomeUnknown struct {
	Execution ExecutionInfo
	StepKey   string
	Attempt   int
	StartSeq  int64
	Reason    string
}

type StorageUnavailable struct {
	Queue string
	For   time.Duration
}

type StorageRestored struct {
	Queue string
	After time.Duration
}
