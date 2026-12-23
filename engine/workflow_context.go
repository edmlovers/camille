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
	interrupted       struct{ cause error }
	suspendReplayDone struct{}
	abortDeterminism  struct{ err *DeterminismError }
	limitExceeded     struct{ err error }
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
		panic(limitExceeded{err: err})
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

func (w *WorkflowContext) unreplayedEvent() error {
	ev, found := w.recordedEvent()
	if !found {
		return nil
	}
	return &DeterminismError{
		ExecutionID:  w.exec.ID,
		Seq:          ev.Seq,
		ExpectedType: ev.Type,
		ExpectedKey:  ev.StepKey,
		Detail:       "workflow returned before reaching a recorded event",
	}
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

func (w *WorkflowContext) RunStep(stepKey string, fn func(context.Context) ([]byte, error), opts StepOptions) ([]byte, error) {
	if stepKey == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventStepCompleted,
			Detail:      "stepKey must not be empty",
		}})
	}

	priorAttempts, startedAttempt, started := 0, 0, false
	for {
		if opts.AtMostOnce {
			startedAttempt, started = w.replayStepStart(stepKey)
		}
		ev, found := w.recordedEvent()
		if !found || ev.Type != storage.EventStepRetryScheduled {
			break
		}
		if ev.StepKey != stepKey {
			w.abortMismatch(ev, storage.EventStepCompleted, stepKey, "")
		}
		priorAttempts = ev.Attempt
		w.cursor++
	}

	if ev, found := w.recordedEvent(); found {
		switch ev.Type {
		case storage.EventStepCompleted:
			if ev.StepKey != stepKey {
				w.abortMismatch(ev, storage.EventStepCompleted, stepKey, "")
			}
			w.cursor++
			return ev.Payload, nil

		case storage.EventStepFailed:
			if ev.StepKey != stepKey {
				w.abortMismatch(ev, storage.EventStepFailed, stepKey, "")
			}
			w.cursor++
			if tooLarge := recordedOversizedResult(ev); tooLarge != nil {
				panic(limitExceeded{err: tooLarge})
			}
			return nil, &StepError{StepKey: stepKey, Message: ev.Error}

		case storage.EventStepOutcomeUnknown:
			if ev.StepKey != stepKey {
				w.abortMismatch(ev, storage.EventStepOutcomeUnknown, stepKey, "")
			}
			w.cursor++
			return nil, &OutcomeUnknownError{StepKey: stepKey, Attempt: ev.Attempt, Reason: ev.Error}

		case storage.EventStepStarted:
			detail := ""
			if ev.StepKey == stepKey {
				detail = detailStepNotAtMostOnce
			}
			w.abortMismatch(ev, storage.EventStepCompleted, stepKey, detail)

		default:
			w.abortMismatch(ev, storage.EventStepCompleted, stepKey, "")
		}
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}

	if started {
		w.requireJournalRoom(fmt.Sprintf("the unknown outcome of step %q", stepKey), 1)
		return nil, w.recordOutcomeUnknown(stepKey, startedAttempt, reasonNoOutcomeRecorded)
	}

	w.stopIfInterrupted()
	if w.turn.isDraining() {
		panic(interrupted{cause: errShutdown})
	}
	w.requireJournalRoom(fmt.Sprintf("step %q", stepKey), opts.eventsPerAttempt())

	attempt := priorAttempts + 1
	if opts.AtMostOnce {
		w.recordStepStart(stepKey, attempt)
		if interruptionOf(w.ctx) != nil {
			return nil, w.recordOutcomeUnknown(stepKey, attempt, reasonShutdownAtStart)
		}
		fn = w.containPanic(stepKey, fn)
	}
	stepCtx := w.ctx
	var cancelStep context.CancelFunc
	if opts.Timeout > 0 {
		stepCtx, cancelStep = context.WithTimeout(w.ctx, opts.Timeout)
		defer cancelStep()
	}

	start := w.clock.Now()
	w.hooks.OnStepStart(stepCtx, w.exec.ID, stepKey, attempt)
	payload, err := fn(stepCtx)
	outcome := err
	if err == nil {
		outcome = w.limits.CheckPayload(PayloadStepResult, stepKey, payload)
	}
	w.hooks.OnStepEnd(stepCtx, w.exec.ID, stepKey, attempt, w.clock.Now().Sub(start), outcome)

	interruption := interruptionOf(stepCtx)
	leaseLost := interruption != nil && !errors.Is(interruption, errShutdown) && !errors.Is(interruption, storage.ErrExecutionCanceled)
	if leaseLost || interruption != nil && err != nil && !opts.AtMostOnce {
		panic(interrupted{cause: interruption})
	}
	if opts.AtMostOnce && err != nil && leavesOutcomeUnknown(stepCtx, err) {
		return nil, w.recordOutcomeUnknown(stepKey, attempt, err.Error())
	}

	var tooLarge *PayloadTooLargeError
	if err == nil && errors.As(outcome, &tooLarge) {
		w.checkpoint([]storage.JournalEvent{{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			Type:        storage.EventStepFailed,
			StepKey:     stepKey,
			Attempt:     attempt,
			Error:       recordableText(tooLarge.Error()),
			Payload:     encodeOversizedResult(tooLarge),
			CreatedAt:   w.clock.Now(),
		}}, nil)
		panic(limitExceeded{err: tooLarge})
	}

	if err == nil {
		ev := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			Type:        storage.EventStepCompleted,
			StepKey:     stepKey,
			Attempt:     attempt,
			Payload:     payload,
			CreatedAt:   w.clock.Now(),
		}
		w.checkpoint([]storage.JournalEvent{ev}, nil)
		return payload, nil
	}

	message := recordableText(err.Error())
	maxAttempts := opts.Retry.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	if !IsNonRetryable(err) && attempt < maxAttempts {
		wakeupAt := w.clock.Now().Add(opts.Retry.Backoff(attempt))
		ev := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			Type:        storage.EventStepRetryScheduled,
			StepKey:     stepKey,
			Attempt:     attempt,
			Error:       message,
			WakeupAt:    &wakeupAt,
			CreatedAt:   w.clock.Now(),
		}
		panic(suspendRetry{event: ev, wakeupAt: wakeupAt})
	}

	ev := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventStepFailed,
		StepKey:     stepKey,
		Attempt:     attempt,
		Error:       message,
		CreatedAt:   w.clock.Now(),
	}
	w.checkpoint([]storage.JournalEvent{ev}, nil)
	return nil, &StepError{StepKey: stepKey, Message: message}
}

func (w *WorkflowContext) Sleep(d time.Duration) {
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
			doneEv := storage.JournalEvent{
				ExecutionID: w.exec.ID,
				Seq:         w.nextSeq(),
				Type:        storage.EventSleepCompleted,
				StepKey:     ev.StepKey,
				CreatedAt:   w.clock.Now(),
			}
			w.checkpoint([]storage.JournalEvent{doneEv}, nil)
			return
		}

		panic(suspendWait{wakeupAt: &wakeupAt})
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}
	w.requireJournalRoom(fmt.Sprintf("sleep %q", key), 2)

	now := w.clock.Now()
	if d <= 0 {
		schedEv := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			Type:        storage.EventSleepScheduled,
			StepKey:     key,
			WakeupAt:    &now,
			CreatedAt:   now,
		}
		doneEv := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq() + 1,
			Type:        storage.EventSleepCompleted,
			StepKey:     key,
			CreatedAt:   now,
		}
		w.checkpoint([]storage.JournalEvent{schedEv, doneEv}, nil)
		return
	}

	wakeupAt := now.Add(d)
	schedEv := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventSleepScheduled,
		StepKey:     key,
		WakeupAt:    &wakeupAt,
		CreatedAt:   now,
	}
	panic(suspendWait{
		events:   []storage.JournalEvent{schedEv},
		wakeupAt: &wakeupAt,
	})
}

func (w *WorkflowContext) WaitForEvent(signalName string, timeout time.Duration) ([]byte, error) {
	if signalName == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventWaitSignal,
			Detail:      "signalName must not be empty",
		}})
	}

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
			seq := w.nextSeq()
			recvEv := storage.JournalEvent{
				ExecutionID: w.exec.ID,
				Seq:         seq,
				Type:        storage.EventSignalReceived,
				StepKey:     signalName,
				Payload:     sigs[0].Payload,
				CreatedAt:   w.clock.Now(),
			}
			w.checkpoint([]storage.JournalEvent{recvEv}, &storage.SignalConsumption{ID: sigs[0].ID, Seq: seq})
			return sigs[0].Payload, nil
		}

		if deadline != nil && !w.clock.Now().Before(*deadline) {
			timeoutEv := storage.JournalEvent{
				ExecutionID: w.exec.ID,
				Seq:         w.nextSeq(),
				Type:        storage.EventSignalTimedOut,
				StepKey:     signalName,
				CreatedAt:   w.clock.Now(),
			}
			w.checkpoint([]storage.JournalEvent{timeoutEv}, nil)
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

	now := w.clock.Now()
	var deadline *time.Time
	if timeout > 0 {
		d := now.Add(timeout)
		deadline = &d
	}

	sigs := w.unconsumedSignals(signalName)
	if len(sigs) > 0 {
		seq1 := w.nextSeq()
		seq2 := seq1 + 1
		waitEv := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         seq1,
			Type:        storage.EventWaitSignal,
			StepKey:     signalName,
			WakeupAt:    deadline,
			CreatedAt:   now,
		}
		recvEv := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         seq2,
			Type:        storage.EventSignalReceived,
			StepKey:     signalName,
			Payload:     sigs[0].Payload,
			CreatedAt:   now,
		}
		w.checkpoint([]storage.JournalEvent{waitEv, recvEv}, &storage.SignalConsumption{ID: sigs[0].ID, Seq: seq2})
		return sigs[0].Payload, nil
	}

	waitEv := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventWaitSignal,
		StepKey:     signalName,
		WakeupAt:    deadline,
		CreatedAt:   now,
	}
	panic(suspendWait{
		events:        []storage.JournalEvent{waitEv},
		wakeupAt:      deadline,
		waitingSignal: signalName,
	})
}

func (w *WorkflowContext) Version(changeID string, minSupported, maxSupported int) int {
	if changeID == "" || minSupported > maxSupported {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventVersionMarker,
			ActualKey:   changeID,
			Detail:      fmt.Sprintf("invalid version range [%d, %d]", minSupported, maxSupported),
		}})
	}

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

	payload, _ := json.Marshal(maxSupported)
	ev := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventVersionMarker,
		StepKey:     changeID,
		Payload:     payload,
		CreatedAt:   w.clock.Now(),
	}
	w.checkpoint([]storage.JournalEvent{ev}, nil)
	return maxSupported
}
