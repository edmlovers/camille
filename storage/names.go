package storage

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

const MaxNameBytes = 512

type NameKind string

const (
	NameExecutionID    NameKind = "execution ID"
	NameIdempotencyKey NameKind = "idempotency key"
	NameWorkflow       NameKind = "workflow name"
	NameQueue          NameKind = "queue"
	NameLeaseOwner     NameKind = "lease owner"
	NameCommitID       NameKind = "commit ID"
	NameStepKey        NameKind = "step key"
	NameSignal         NameKind = "signal name"
	NameSignalID       NameKind = "signal ID"
	NameRetryID        NameKind = "retry ID"
	NameChangeID       NameKind = "version change ID"
)

type InvalidNameError struct {
	Kind   NameKind
	Name   string
	Reason string
}

func (e *InvalidNameError) Error() string {
	return fmt.Sprintf("storage: invalid %s %.64q: %s", e.Kind, e.Name, e.Reason)
}

func (e *InvalidNameError) Unwrap() error { return ErrPermanent }

func ValidateName(kind NameKind, name string) error {
	reason := ""
	switch {
	case len(name) > MaxNameBytes:
		reason = fmt.Sprintf("it is %d bytes long, over the limit of %d bytes", len(name), MaxNameBytes)
	case !utf8.ValidString(name):
		reason = "it is not valid UTF-8"
	case strings.Contains(name, "\x00"):
		reason = "it contains a NUL byte"
	default:
		return nil
	}
	return &InvalidNameError{Kind: kind, Name: name, Reason: reason}
}

type callerName struct {
	kind NameKind
	name string
}

func validateNames(names ...callerName) error {
	for _, candidate := range names {
		if err := ValidateName(candidate.kind, candidate.name); err != nil {
			return err
		}
	}
	return nil
}

func ValidateClaim(leaseOwner string, queue string, workflowNames []string) error {
	if err := validateNames(callerName{NameLeaseOwner, leaseOwner}, callerName{NameQueue, queue}); err != nil {
		return err
	}
	for _, workflow := range workflowNames {
		if err := ValidateName(NameWorkflow, workflow); err != nil {
			return err
		}
	}
	return nil
}

func (s Signal) Validate(execID string) error {
	if s.ID == "" || s.Name == "" {
		return fmt.Errorf("%w: signal ID and Name are required", ErrInvalidTransition)
	}
	return validateNames(callerName{NameExecutionID, execID}, callerName{NameSignalID, s.ID}, callerName{NameSignal, s.Name})
}

func ValidateSignalQuery(execID string, signalName string) error {
	return validateNames(callerName{NameExecutionID, execID}, callerName{NameSignal, signalName})
}

func (f ListExecutionsFilter) Validate() error {
	return validateNames(callerName{NameQueue, f.Queue}, callerName{NameWorkflow, f.WorkflowName})
}
