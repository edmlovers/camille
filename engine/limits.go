package engine

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/edmlovers/camille/storage"
)

const (
	DefaultMaxPayloadBytes  = 256 * 1024
	DefaultMaxJournalEvents = 10_000
	DefaultWarnDuration     = 24 * time.Hour

	journalWarningsAfterFirst = 5
)

type Limits struct {
	MaxPayloadBytes   int
	MaxJournalEvents  int
	WarnJournalEvents int
	WarnDuration      time.Duration
}

func (l Limits) WithDefaults() Limits {
	if l.MaxPayloadBytes <= 0 {
		l.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if l.MaxJournalEvents <= 0 {
		l.MaxJournalEvents = DefaultMaxJournalEvents
	}
	if l.WarnJournalEvents <= 0 {
		l.WarnJournalEvents = max(l.MaxJournalEvents/2, 1)
	}
	if l.WarnDuration <= 0 {
		l.WarnDuration = DefaultWarnDuration
	}
	return l
}

type PayloadKind string

const (
	PayloadInput      PayloadKind = "input of workflow"
	PayloadOutput     PayloadKind = "output of workflow"
	PayloadStepResult PayloadKind = "result of step"
	PayloadSignal     PayloadKind = "payload of signal"
)

type PayloadTooLargeError struct {
	Kind  PayloadKind
	Name  string
	Size  int
	Limit int
}

func (e *PayloadTooLargeError) Error() string {
	return fmt.Sprintf("camille: payload of %d bytes exceeds the limit of %d bytes: %s %q", e.Size, e.Limit, e.Kind, e.Name)
}

func (e *PayloadTooLargeError) Unwrap() error { return storage.ErrPermanent }

func (l Limits) CheckPayload(kind PayloadKind, name string, payload []byte) error {
	if len(payload) <= l.MaxPayloadBytes {
		return nil
	}
	return &PayloadTooLargeError{Kind: kind, Name: name, Size: len(payload), Limit: l.MaxPayloadBytes}
}

type JournalTooLongError struct {
	Operation string
	Events    int
	Needed    int
	Limit     int
}

func (e *JournalTooLongError) Error() string {
	return fmt.Sprintf("camille: journal would exceed the limit of %d events: it holds %d and needs %d more for %s", e.Limit, e.Events, e.Needed, e.Operation)
}

func (e *JournalTooLongError) Unwrap() error { return storage.ErrPermanent }

func (l Limits) checkJournal(operation string, events, needed int) error {
	if events+needed <= l.MaxJournalEvents {
		return nil
	}
	return &JournalTooLongError{Operation: operation, Events: events, Needed: needed, Limit: l.MaxJournalEvents}
}

func (l Limits) journalWarningLevel(events int64) int64 {
	threshold := int64(l.WarnJournalEvents)
	if events < threshold {
		return 0
	}
	interval := max((int64(l.MaxJournalEvents)-threshold)/journalWarningsAfterFirst, 1)
	return 1 + (events-threshold)/interval
}

func (l Limits) durationWarningLevel(age time.Duration) int64 {
	return int64(max(age-1, 0) / l.WarnDuration)
}

type oversizedResult struct {
	Size  int `json:"size"`
	Limit int `json:"limit"`
}

func encodeOversizedResult(err *PayloadTooLargeError) []byte {
	encoded, _ := json.Marshal(oversizedResult{Size: err.Size, Limit: err.Limit})
	return encoded
}

func recordedOversizedResult(failure storage.JournalEvent) *PayloadTooLargeError {
	var recorded oversizedResult
	if json.Unmarshal(failure.Payload, &recorded) != nil || recorded.Size == 0 {
		return nil
	}
	return &PayloadTooLargeError{Kind: PayloadStepResult, Name: failure.StepKey, Size: recorded.Size, Limit: recorded.Limit}
}
