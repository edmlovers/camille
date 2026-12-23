package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/edmlovers/camille/storage"
)

type WorkflowFunc func(wctx *WorkflowContext, input []byte) ([]byte, error)

type (
	suspendWait struct {
		events        []storage.JournalEvent
		wakeupAt      *time.Time
		waitingSignal string
	}
	suspendRetry struct {
		event    storage.JournalEvent
		wakeupAt time.Time
	}
	interrupted        struct{ cause error }
	suspendReplayDone  struct{}
	abortDeterminism   struct{ err *DeterminismError }
	uncatchableFailure struct{ err error }
)

type WorkflowContext struct {
	ctx        context.Context
	exec       storage.Execution
	turn       *turn
	journal    []storage.JournalEvent
	cursor     int
	clock      storage.Clock
	codec      Codec
	logger     *slog.Logger
	hooks      Hooks
	limits     Limits
	replayOnly bool
	guard      *primitiveGuard
}

func (w *WorkflowContext) Context() context.Context {
	return w.ctx
}

func (w *WorkflowContext) ExecutionID() string {
	return w.exec.ID
}

func (w *WorkflowContext) WorkflowName() string {
	return w.exec.WorkflowName
}

func (w *WorkflowContext) Codec() Codec {
	return w.codec
}

func (w *WorkflowContext) Logger() *slog.Logger {
	return w.logger
}

func (w *WorkflowContext) nextSeq() int64 {
	return int64(len(w.journal)) + 1
}

func (w *WorkflowContext) requireJournalRoom(operation string, events int) {
	if err := w.limits.checkJournal(operation, len(w.journal), events); err != nil {
		panic(uncatchableFailure{err: err})
	}
}

func (w *WorkflowContext) requireValidName(kind storage.NameKind, name string) {
	if err := storage.ValidateName(kind, name); err != nil {
		panic(uncatchableFailure{err: err})
	}
}

func (w *WorkflowContext) recordedEvent() (storage.JournalEvent, bool) {
	for w.cursor < len(w.journal) && w.journal[w.cursor].Type == storage.EventRetryMarker {
		w.cursor++
	}
	if w.cursor == len(w.journal) {
		return storage.JournalEvent{}, false
	}
	return w.journal[w.cursor], true
}

func (w *WorkflowContext) stopIfInterrupted() {
	if cause := interruptionOf(w.ctx); cause != nil {
		panic(interrupted{cause: cause})
	}
}

func (w *WorkflowContext) checkpoint(events []storage.JournalEvent, consume *storage.SignalConsumption) {
	if err := w.turn.checkpoint(events, consume); err != nil {
		panic(interrupted{cause: err})
	}
	w.journal = append(w.journal, events...)
	w.cursor = len(w.journal)
	w.stopIfCanceled()
}

func (w *WorkflowContext) record(events ...storage.JournalEvent) {
	w.checkpoint(events, nil)
}

func (w *WorkflowContext) newEvent(kind storage.EventType, key string) storage.JournalEvent {
	return storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        kind,
		StepKey:     key,
		CreatedAt:   w.clock.Now(),
	}
}

func followedBy(ev storage.JournalEvent, kind storage.EventType) storage.JournalEvent {
	return storage.JournalEvent{ExecutionID: ev.ExecutionID, Seq: ev.Seq + 1, Type: kind, StepKey: ev.StepKey, CreatedAt: ev.CreatedAt}
}

func (w *WorkflowContext) stopIfCanceled() {
	if cause := interruptionOf(w.ctx); cause != nil && !errors.Is(cause, errShutdown) {
		panic(interrupted{cause: cause})
	}
}

func (w *WorkflowContext) unconsumedSignals(name string) []storage.Signal {
	signals, err := w.turn.unconsumedSignals(name)
	if err != nil {
		panic(interrupted{cause: err})
	}
	return signals
}

func (w *WorkflowContext) mismatchBeforeJournalEnd(failure error) error {
	ev, found := w.recordedEvent()
	if !found {
		return nil
	}
	detail := "workflow returned before reaching a recorded event"
	if failure != nil {
		detail = fmt.Sprintf("workflow failed before reaching a recorded event: %s", recordableText(failure.Error()))
	}
	return &DeterminismError{
		ExecutionID:  w.exec.ID,
		Seq:          ev.Seq,
		ExpectedType: ev.Type,
		ExpectedKey:  ev.StepKey,
		Detail:       detail,
	}
}

func (w *WorkflowContext) DecodeInput(input []byte, target any) {
	w.perform("decoding the input", func() { w.decodeInput(input, target) })
}

func (w *WorkflowContext) decodeInput(input []byte, target any) {
	if len(input) == 0 {
		return
	}
	if err := w.codec.Unmarshal(input, target); err != nil {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Detail:      fmt.Sprintf("this code cannot decode the workflow input: %s", recordableText(err.Error())),
		}})
	}
}

func (w *WorkflowContext) DecodeStepResult(payload []byte, target any) {
	w.perform("decoding a step result", func() { w.decodeStepResult(payload, target) })
}

func (w *WorkflowContext) decodeStepResult(payload []byte, target any) {
	if len(payload) == 0 {
		return
	}
	if err := w.codec.Unmarshal(payload, target); err != nil {
		completed := w.journal[w.cursor-1]
		w.abortMismatch(completed, completed.Type, completed.StepKey, fmt.Sprintf("this code cannot decode the recorded step result: %s", recordableText(err.Error())))
	}
}

func failureFromPanic(recovered any) error {
	if failure, ok := recovered.(uncatchableFailure); ok {
		return failure.err
	}
	return fmt.Errorf("workflow panic: %v", recovered)
}

func (w *WorkflowContext) abortMismatch(ev storage.JournalEvent, actualType storage.EventType, actualKey string, detail string) {
	panic(abortDeterminism{err: &DeterminismError{
		ExecutionID:  w.exec.ID,
		Seq:          ev.Seq,
		ExpectedType: ev.Type,
		ExpectedKey:  ev.StepKey,
		ActualType:   actualType,
		ActualKey:    actualKey,
		Detail:       detail,
	}})
}

func (w *WorkflowContext) Sleep(d time.Duration) {
	w.perform("Sleep", func() { w.sleep(d) })
}

func (w *WorkflowContext) sleep(d time.Duration) {
	key := fmt.Sprintf("sleep:%s", d)

	if ev, found := w.recordedEvent(); found {
		if ev.Type != storage.EventSleepScheduled {
			w.abortMismatch(ev, storage.EventSleepScheduled, key, "")
		}
		wakeupAt := *ev.WakeupAt
		w.cursor++

		if nextEv, found := w.recordedEvent(); found {
			if nextEv.Type != storage.EventSleepCompleted {
				w.abortMismatch(nextEv, storage.EventSleepCompleted, ev.StepKey, "")
			}
			w.cursor++
			return
		}

		if w.replayOnly {
			panic(suspendReplayDone{})
		}
		w.requireJournalRoom(fmt.Sprintf("sleep %q", key), 1)

		if !w.clock.Now().Before(wakeupAt) {
			w.record(w.newEvent(storage.EventSleepCompleted, ev.StepKey))
			return
		}

		panic(suspendWait{wakeupAt: &wakeupAt})
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}
	w.requireJournalRoom(fmt.Sprintf("sleep %q", key), 2)

	scheduled := w.newEvent(storage.EventSleepScheduled, key)
	wakeupAt := scheduled.CreatedAt.Add(max(d, 0))
	scheduled.WakeupAt = &wakeupAt
	if d <= 0 {
		w.record(scheduled, followedBy(scheduled, storage.EventSleepCompleted))
		return
	}
	panic(suspendWait{
		events:   []storage.JournalEvent{scheduled},
		wakeupAt: &wakeupAt,
	})
}

func (w *WorkflowContext) WaitForEvent(signalName string, timeout *time.Duration) (payload []byte, err error) {
	w.perform(fmt.Sprintf("WaitForEvent %q", signalName), func() { payload, err = w.waitForEvent(signalName, timeout) })
	return payload, err
}

func (w *WorkflowContext) waitForEvent(signalName string, timeout *time.Duration) ([]byte, error) {
	if signalName == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventWaitSignal,
			Detail:      "signalName must not be empty",
		}})
	}
	w.requireValidName(storage.NameSignal, signalName)

	if ev, found := w.recordedEvent(); found {
		if ev.Type != storage.EventWaitSignal || ev.StepKey != signalName {
			w.abortMismatch(ev, storage.EventWaitSignal, signalName, "")
		}
		deadline := ev.WakeupAt
		w.cursor++

		if nextEv, found := w.recordedEvent(); found {
			switch nextEv.Type {
			case storage.EventSignalReceived:
				if nextEv.StepKey != signalName {
					w.abortMismatch(nextEv, storage.EventSignalReceived, signalName, "")
				}
				w.cursor++
				return nextEv.Payload, nil
			case storage.EventSignalTimedOut:
				if nextEv.StepKey != signalName {
					w.abortMismatch(nextEv, storage.EventSignalTimedOut, signalName, "")
				}
				w.cursor++
				return nil, ErrTimeout
			default:
				w.abortMismatch(nextEv, storage.EventSignalReceived, signalName, "")
			}
		}

		if w.replayOnly {
			panic(suspendReplayDone{})
		}
		w.requireJournalRoom(fmt.Sprintf("wait for signal %q", signalName), 1)

		sigs := w.unconsumedSignals(signalName)
		if len(sigs) > 0 {
			received := w.newEvent(storage.EventSignalReceived, signalName)
			received.Payload = sigs[0].Payload
			w.checkpoint([]storage.JournalEvent{received}, &storage.SignalConsumption{ID: sigs[0].ID, Seq: received.Seq})
			return sigs[0].Payload, nil
		}

		if deadline != nil && !w.clock.Now().Before(*deadline) {
			w.record(w.newEvent(storage.EventSignalTimedOut, signalName))
			return nil, ErrTimeout
		}

		panic(suspendWait{
			wakeupAt:      deadline,
			waitingSignal: signalName,
		})
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}
	w.requireJournalRoom(fmt.Sprintf("wait for signal %q", signalName), 2)

	waiting := w.newEvent(storage.EventWaitSignal, signalName)
	if timeout != nil {
		deadline := waiting.CreatedAt.Add(max(*timeout, 0))
		waiting.WakeupAt = &deadline
	}

	sigs := w.unconsumedSignals(signalName)
	if len(sigs) > 0 {
		received := followedBy(waiting, storage.EventSignalReceived)
		received.Payload = sigs[0].Payload
		w.checkpoint([]storage.JournalEvent{waiting, received}, &storage.SignalConsumption{ID: sigs[0].ID, Seq: received.Seq})
		return sigs[0].Payload, nil
	}
	if timeout != nil && *timeout <= 0 {
		w.record(waiting, followedBy(waiting, storage.EventSignalTimedOut))
		return nil, ErrTimeout
	}
	panic(suspendWait{
		events:        []storage.JournalEvent{waiting},
		wakeupAt:      waiting.WakeupAt,
		waitingSignal: signalName,
	})
}

func (w *WorkflowContext) Version(changeID string, minSupported, maxSupported int) (version int) {
	w.perform(fmt.Sprintf("Version %q", changeID), func() { version = w.version(changeID, minSupported, maxSupported) })
	return version
}

func (w *WorkflowContext) version(changeID string, minSupported, maxSupported int) int {
	if changeID == "" || minSupported > maxSupported {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventVersionMarker,
			ActualKey:   changeID,
			Detail:      fmt.Sprintf("invalid version range [%d, %d]", minSupported, maxSupported),
		}})
	}
	w.requireValidName(storage.NameChangeID, changeID)

	if ev, found := w.recordedEvent(); found {
		if ev.Type != storage.EventVersionMarker || ev.StepKey != changeID {
			w.abortMismatch(ev, storage.EventVersionMarker, changeID, "")
		}
		var recorded int
		if err := json.Unmarshal(ev.Payload, &recorded); err != nil {
			w.abortMismatch(ev, storage.EventVersionMarker, changeID, fmt.Sprintf("corrupt version payload: %v", err))
		}
		if recorded < minSupported || recorded > maxSupported {
			w.abortMismatch(ev, storage.EventVersionMarker, changeID, fmt.Sprintf("recorded version %d outside supported range [%d, %d]", recorded, minSupported, maxSupported))
		}
		w.cursor++
		return recorded
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}
	w.requireJournalRoom(fmt.Sprintf("version %q", changeID), 1)

	chosen := w.newEvent(storage.EventVersionMarker, changeID)
	chosen.Payload, _ = json.Marshal(maxSupported)
	w.record(chosen)
	return maxSupported
}
