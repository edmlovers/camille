package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
)

type SignalConflictError struct {
	ExecutionID   string
	SignalID      string
	StoredName    string
	RequestedName string
}

func (e *SignalConflictError) Error() string {
	difference := "a different payload"
	if e.StoredName != e.RequestedName {
		difference = fmt.Sprintf("the name %q", e.StoredName)
	}
	return fmt.Sprintf("storage: signal %q with ID %q was not delivered: execution %q already accepted that ID with %s", e.RequestedName, e.SignalID, e.ExecutionID, difference)
}

func (e *SignalConflictError) Unwrap() error { return ErrPermanent }

func (s Signal) Validate(execID string) error {
	if s.ID == "" || s.Name == "" {
		return fmt.Errorf("%w: signal ID and Name are required", ErrInvalidTransition)
	}
	return validateNames(callerName{NameExecutionID, execID}, callerName{NameSignalID, s.ID}, callerName{NameSignal, s.Name})
}

func (s Signal) RequireSame(accepted Signal) error {
	if s.Name == accepted.Name && samePayload(s.Payload, accepted.Payload) {
		return nil
	}
	return &SignalConflictError{ExecutionID: accepted.ExecutionID, SignalID: s.ID, StoredName: accepted.Name, RequestedName: s.Name}
}

func samePayload(a, b []byte) bool {
	if bytes.Equal(a, b) {
		return true
	}
	first, firstIsJSON := decodeJSON(a)
	second, secondIsJSON := decodeJSON(b)
	return firstIsJSON && secondIsJSON && reflect.DeepEqual(first, second)
}

func decodeJSON(payload []byte) (value any, valid bool) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return nil, false
	}
	_, err := decoder.Token()
	return value, err == io.EOF
}
