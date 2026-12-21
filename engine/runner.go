package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

// WorkflowFunc is the untyped low-level workflow handler registered with Engine.
// The sdk package wraps typed func(*sdk.Context, In) (Out, error) functions into WorkflowFunc.
type WorkflowFunc func(wctx *WorkflowContext, input []byte) ([]byte, error)

// Internal panic sentinels used to unwind the workflow stack cleanly on suspend,
// determinism violation, cancellation, or stale lease.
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
	suspendCancel     struct{}
	suspendStaleLease struct{}
	suspendReplayDone struct{}
	abortDeterminism  struct{ err *DeterminismError }
)

// WorkflowContext provides durable primitives and deterministic metadata to a running workflow.
type WorkflowContext struct {
	ctx        context.Context
	exec       storage.Execution
	version    int64
	journal    []storage.JournalEvent
	cursor     int
	proto      protocol.EngineProtocol
	clock      storage.Clock
	codec      Codec
	logger     *slog.Logger
	hooks      Hooks
	leaseTTL   time.Duration
	replayOnly bool

	execCanceled *atomic.Bool
	staleLease   *atomic.Bool
}

// Context returns the underlying Go context (canceled on worker shutdown or execution cancellation).
func (w *WorkflowContext) Context() context.Context {
	return w.ctx
}

// ExecutionID returns the unique ID of the current workflow execution.
func (w *WorkflowContext) ExecutionID() string {
	return w.exec.ID
}

// WorkflowName returns the registered name of the current workflow.
func (w *WorkflowContext) WorkflowName() string {
	return w.exec.WorkflowName
}

// Codec returns the configured payload Codec.
func (w *WorkflowContext) Codec() Codec {
	return w.codec
}

// Logger returns a logger enriched with execution metadata.
func (w *WorkflowContext) Logger() *slog.Logger {
	return w.logger
}

// Now returns the current time from the engine's injected Clock.
func (w *WorkflowContext) Now() time.Time {
	return w.clock.Now()
}

func (w *WorkflowContext) nextSeq() int64 {
	return int64(len(w.journal)) + 1
}

func (w *WorkflowContext) checkAborted() {
	if w.staleLease != nil && w.staleLease.Load() {
		panic(suspendStaleLease{})
	}
	if w.execCanceled != nil && w.execCanceled.Load() {
		panic(suspendCancel{})
	}
}

func (w *WorkflowContext) checkpoint(events []storage.JournalEvent, consumeSigID string, consumeSigSeq int64) {
	w.checkAborted()
	res, err := w.proto.CommitTurn(w.ctx, storage.CommitTurnRequest{
		ExecutionID:      w.exec.ID,
		LeaseToken:       w.exec.LeaseToken,
		ExpectedVersion:  w.version,
		NewStatus:        storage.StatusRunning,
		KeepLease:        true,
		LeaseTTL:         w.leaseTTL,
		Events:           events,
		ConsumeSignalID:  consumeSigID,
		ConsumeSignalSeq: consumeSigSeq,
	})
	if err != nil {
		if errors.Is(err, storage.ErrStaleLease) {
			panic(suspendStaleLease{})
		}
		if errors.Is(err, storage.ErrExecutionCanceled) {
			panic(suspendCancel{})
		}
		// Any other storage error aborts the turn; lease will recover.
		panic(fmt.Errorf("camille: checkpoint commit failed: %w", err))
	}
	w.version = res.NewVersion
	w.journal = append(w.journal, events...)
	w.cursor = len(w.journal)
}

// RunStep executes or replays a durable step with per-step retry policy and timeout.
func (w *WorkflowContext) RunStep(stepKey string, fn func(context.Context) ([]byte, error), opts StepOptions) ([]byte, error) {
	if stepKey == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventStepCompleted,
			Detail:      "stepKey must not be empty",
		}})
	}

	// Consume any previously recorded retry-scheduled events for this step.
	priorAttempts := 0
	for w.cursor < len(w.journal) && w.journal[w.cursor].Type == storage.EventStepRetryScheduled {
		ev := w.journal[w.cursor]
		if ev.StepKey != stepKey {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventStepCompleted,
				ActualKey:    stepKey,
			}})
		}
		priorAttempts = ev.Attempt
		w.cursor++
	}

	// Replay completed or terminally failed step if present in journal.
	if w.cursor < len(w.journal) {
		ev := w.journal[w.cursor]
		switch ev.Type {
		case storage.EventStepCompleted:
			if ev.StepKey != stepKey {
				panic(abortDeterminism{err: &DeterminismError{
					ExecutionID:  w.exec.ID,
					Seq:          ev.Seq,
					ExpectedType: ev.Type,
					ExpectedKey:  ev.StepKey,
					ActualType:   storage.EventStepCompleted,
					ActualKey:    stepKey,
				}})
			}
			w.cursor++
			return ev.Payload, nil

		case storage.EventStepFailed:
			if ev.StepKey != stepKey {
				panic(abortDeterminism{err: &DeterminismError{
					ExecutionID:  w.exec.ID,
					Seq:          ev.Seq,
					ExpectedType: ev.Type,
					ExpectedKey:  ev.StepKey,
					ActualType:   storage.EventStepFailed,
					ActualKey:    stepKey,
				}})
			}
			w.cursor++
			return nil, &StepError{StepKey: stepKey, Message: ev.Error}

		default:
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventStepCompleted,
				ActualKey:    stepKey,
			}})
		}
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}

	w.checkAborted()

	// Execute new step attempt.
	attempt := priorAttempts + 1
	stepCtx := w.ctx
	var cancelStep context.CancelFunc
	if opts.Timeout > 0 {
		stepCtx, cancelStep = context.WithTimeout(w.ctx, opts.Timeout)
		defer cancelStep()
	}

	start := w.clock.Now()
	w.hooks.OnStepStart(stepCtx, w.exec.ID, stepKey, attempt)
	payload, err := fn(stepCtx)
	w.hooks.OnStepEnd(stepCtx, w.exec.ID, stepKey, attempt, w.clock.Now().Sub(start), err)

	// If execution was canceled or lease lost during step execution, unwind immediately.
	w.checkAborted()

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
		w.checkpoint([]storage.JournalEvent{ev}, "", 0)
		return payload, nil
	}

	maxAttempts := opts.Retry.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	// Retryable failure -> record attempt and park with durable backoff.
	if !IsNonRetryable(err) && attempt < maxAttempts {
		wakeupAt := w.clock.Now().Add(opts.Retry.Backoff(attempt))
		ev := storage.JournalEvent{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			Type:        storage.EventStepRetryScheduled,
			StepKey:     stepKey,
			Attempt:     attempt,
			Error:       err.Error(),
			WakeupAt:    &wakeupAt,
			CreatedAt:   w.clock.Now(),
		}
		panic(suspendRetry{event: ev, wakeupAt: wakeupAt})
	}

	// Terminal step failure -> persist and return as normal Go error.
	ev := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventStepFailed,
		StepKey:     stepKey,
		Attempt:     attempt,
		Error:       err.Error(),
		CreatedAt:   w.clock.Now(),
	}
	w.checkpoint([]storage.JournalEvent{ev}, "", 0)
	return nil, err
}

// Sleep durably pauses the workflow for d.
func (w *WorkflowContext) Sleep(d time.Duration) {
	key := fmt.Sprintf("sleep:%s", d)

	if w.cursor < len(w.journal) {
		ev := w.journal[w.cursor]
		if ev.Type != storage.EventSleepScheduled {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventSleepScheduled,
				ActualKey:    key,
			}})
		}
		wakeupAt := *ev.WakeupAt
		w.cursor++

		// Check if sleep already completed in journal.
		if w.cursor < len(w.journal) {
			nextEv := w.journal[w.cursor]
			if nextEv.Type != storage.EventSleepCompleted {
				panic(abortDeterminism{err: &DeterminismError{
					ExecutionID:  w.exec.ID,
					Seq:          nextEv.Seq,
					ExpectedType: nextEv.Type,
					ExpectedKey:  nextEv.StepKey,
					ActualType:   storage.EventSleepCompleted,
					ActualKey:    ev.StepKey,
				}})
			}
			w.cursor++
			return
		}

		if w.replayOnly {
			panic(suspendReplayDone{})
		}

		if !w.clock.Now().Before(wakeupAt) {
			doneEv := storage.JournalEvent{
				ExecutionID: w.exec.ID,
				Seq:         w.nextSeq(),
				Type:        storage.EventSleepCompleted,
				StepKey:     ev.StepKey,
				CreatedAt:   w.clock.Now(),
			}
			w.checkpoint([]storage.JournalEvent{doneEv}, "", 0)
			return
		}

		// Re-park until wakeupAt.
		panic(suspendWait{wakeupAt: &wakeupAt})
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}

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
		w.checkpoint([]storage.JournalEvent{schedEv, doneEv}, "", 0)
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

// WaitForEvent parks the workflow until an external signal with signalName arrives,
// or until timeout elapses (if timeout > 0), in which case ErrTimeout is returned.
func (w *WorkflowContext) WaitForEvent(signalName string, timeout time.Duration) ([]byte, error) {
	if signalName == "" {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventWaitSignal,
			Detail:      "signalName must not be empty",
		}})
	}

	if w.cursor < len(w.journal) {
		ev := w.journal[w.cursor]
		if ev.Type != storage.EventWaitSignal || ev.StepKey != signalName {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventWaitSignal,
				ActualKey:    signalName,
			}})
		}
		deadline := ev.WakeupAt
		w.cursor++

		if w.cursor < len(w.journal) {
			nextEv := w.journal[w.cursor]
			switch nextEv.Type {
			case storage.EventSignalReceived:
				if nextEv.StepKey != signalName {
					panic(abortDeterminism{err: &DeterminismError{
						ExecutionID:  w.exec.ID,
						Seq:          nextEv.Seq,
						ExpectedType: nextEv.Type,
						ExpectedKey:  nextEv.StepKey,
						ActualType:   storage.EventSignalReceived,
						ActualKey:    signalName,
					}})
				}
				w.cursor++
				return nextEv.Payload, nil
			case storage.EventSignalTimedOut:
				if nextEv.StepKey != signalName {
					panic(abortDeterminism{err: &DeterminismError{
						ExecutionID:  w.exec.ID,
						Seq:          nextEv.Seq,
						ExpectedType: nextEv.Type,
						ExpectedKey:  nextEv.StepKey,
						ActualType:   storage.EventSignalTimedOut,
						ActualKey:    signalName,
					}})
				}
				w.cursor++
				return nil, ErrTimeout
			default:
				panic(abortDeterminism{err: &DeterminismError{
					ExecutionID:  w.exec.ID,
					Seq:          nextEv.Seq,
					ExpectedType: nextEv.Type,
					ExpectedKey:  nextEv.StepKey,
					ActualType:   storage.EventSignalReceived,
					ActualKey:    signalName,
				}})
			}
		}

		if w.replayOnly {
			panic(suspendReplayDone{})
		}

		sigs, err := w.proto.ListUnconsumedSignals(w.ctx, w.exec.ID, signalName)
		if err != nil {
			panic(fmt.Errorf("camille: list signals failed: %w", err))
		}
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
			w.checkpoint([]storage.JournalEvent{recvEv}, sigs[0].ID, seq)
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
			w.checkpoint([]storage.JournalEvent{timeoutEv}, "", 0)
			return nil, ErrTimeout
		}

		// Re-park waiting for signal.
		panic(suspendWait{
			wakeupAt:      deadline,
			waitingSignal: signalName,
		})
	}

	if w.replayOnly {
		panic(suspendReplayDone{})
	}

	now := w.clock.Now()
	var deadline *time.Time
	if timeout > 0 {
		d := now.Add(timeout)
		deadline = &d
	}

	// Check buffered inbox before parking so already-delivered signals consume immediately.
	sigs, err := w.proto.ListUnconsumedSignals(w.ctx, w.exec.ID, signalName)
	if err != nil {
		panic(fmt.Errorf("camille: list signals failed: %w", err))
	}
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
		w.checkpoint([]storage.JournalEvent{waitEv, recvEv}, sigs[0].ID, seq2)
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

// Version implements Temporal-style workflow evolution versioning.
// On first execution, it records maxSupported in the journal and returns it.
// On replay, it returns the recorded version and raises DeterminismError if outside
// [minSupported, maxSupported].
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

	if w.cursor < len(w.journal) {
		ev := w.journal[w.cursor]
		if ev.Type != storage.EventVersionMarker || ev.StepKey != changeID {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventVersionMarker,
				ActualKey:    changeID,
			}})
		}
		var recorded int
		if err := json.Unmarshal(ev.Payload, &recorded); err != nil {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventVersionMarker,
				ActualKey:    changeID,
				Detail:       fmt.Sprintf("corrupt version payload: %v", err),
			}})
		}
		if recorded < minSupported || recorded > maxSupported {
			panic(abortDeterminism{err: &DeterminismError{
				ExecutionID:  w.exec.ID,
				Seq:          ev.Seq,
				ExpectedType: ev.Type,
				ExpectedKey:  ev.StepKey,
				ActualType:   storage.EventVersionMarker,
				ActualKey:    changeID,
				Detail:       fmt.Sprintf("recorded version %d outside supported range [%d, %d]", recorded, minSupported, maxSupported),
			}})
		}
		w.cursor++
		return recorded
	}

	if w.replayOnly {
		return maxSupported
	}

	payload, _ := json.Marshal(maxSupported)
	ev := storage.JournalEvent{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Type:        storage.EventVersionMarker,
		StepKey:     changeID,
		Payload:     payload,
		CreatedAt:   w.clock.Now(),
	}
	w.checkpoint([]storage.JournalEvent{ev}, "", 0)
	return maxSupported
}
