package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

const derivedExecutionIDPrefix = "idem-"

func DeriveExecutionID(queue string, idempotencyKey string) string {
	if queue == "" {
		queue = DefaultQueue
	}
	encoded := binary.BigEndian.AppendUint64(nil, uint64(len(queue)))
	encoded = append(encoded, queue...)
	encoded = append(encoded, idempotencyKey...)
	digest := sha256.Sum256(encoded)
	return derivedExecutionIDPrefix + hex.EncodeToString(digest[:])
}

func (e Execution) WithResolvedIdentity() (Execution, error) {
	if e.Queue == "" {
		e.Queue = DefaultQueue
	}
	switch {
	case e.ID != "" && e.IdempotencyKey != "":
		return Execution{}, fmt.Errorf("%w: supply either an execution ID or an idempotency key, not both (ID %q, key %q)", ErrPermanent, e.ID, e.IdempotencyKey)
	case e.IdempotencyKey != "":
		e.ID = DeriveExecutionID(e.Queue, e.IdempotencyKey)
	case e.ID == "":
		return Execution{}, fmt.Errorf("%w: an execution ID or an idempotency key is required", ErrInvalidTransition)
	}
	if err := validateNames(
		callerName{NameExecutionID, e.ID},
		callerName{NameIdempotencyKey, e.IdempotencyKey},
		callerName{NameQueue, e.Queue},
		callerName{NameWorkflow, e.WorkflowName},
	); err != nil {
		return Execution{}, err
	}
	return e, nil
}

func (e Execution) RequireSameWorkflowAndQueue(existing Execution) error {
	if existing.WorkflowName == e.WorkflowName && existing.Queue == e.Queue {
		return nil
	}
	return &WorkflowConflictError{
		ExecutionID:       existing.ID,
		IdempotencyKey:    existing.IdempotencyKey,
		ExistingWorkflow:  existing.WorkflowName,
		RequestedWorkflow: e.WorkflowName,
		ExistingQueue:     existing.Queue,
		RequestedQueue:    e.Queue,
	}
}

type WorkflowConflictError struct {
	ExecutionID       string
	IdempotencyKey    string
	ExistingWorkflow  string
	RequestedWorkflow string
	ExistingQueue     string
	RequestedQueue    string
}

func (e *WorkflowConflictError) Error() string {
	identity := fmt.Sprintf("execution ID %q", e.ExecutionID)
	if e.IdempotencyKey != "" {
		identity = fmt.Sprintf("idempotency key %q", e.IdempotencyKey)
	}
	return fmt.Sprintf("storage: cannot start workflow %q in queue %q: %s already belongs to an execution of workflow %q in queue %q",
		e.RequestedWorkflow, e.RequestedQueue, identity, e.ExistingWorkflow, e.ExistingQueue)
}

func (e *WorkflowConflictError) Unwrap() error { return ErrPermanent }
