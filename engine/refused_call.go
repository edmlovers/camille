package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/edmlovers/camille/storage"
)

const (
	refusedCallSignal = "camille.refused-primitive"

	detailStrayPrimitive  = "%s was called outside the goroutine that runs the workflow function"
	detailNestedPrimitive = "%s was called inside a step or another primitive"
)

type refusedCall struct {
	detail string
}

func (c *refusedCall) Error() string {
	return "camille: refused a workflow primitive, so it did nothing: " + c.detail
}

func (g *primitiveGuard) refuse(call *refusedCall) (afterEnd bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ended {
		return true
	}
	if g.refused == nil {
		g.refused = call
	}
	return false
}

func (g *primitiveGuard) refusedCall() *refusedCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.refused
}

func (g *primitiveGuard) takeRefusedCall() *refusedCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	taken := g.refused
	g.refused = nil
	return taken
}

func (g *primitiveGuard) end() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ended = true
}

func (g *primitiveGuard) beginStep() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ranStep = true
}

func (g *primitiveGuard) hasRunStep() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ranStep
}

func (g *primitiveGuard) callRefusedAfterAStep() *refusedCall {
	if !g.hasRunStep() {
		return nil
	}
	return g.refusedCall()
}

func (w *WorkflowContext) recordRefusedCall(stepKey string, attempt int, atMostOnce bool, call *refusedCall) error {
	recorded := false
	defer func() {
		if !recorded {
			w.guard.refuse(call)
		}
	}()
	if atMostOnce {
		err := w.recordOutcomeUnknown(stepKey, attempt, call.Error())
		recorded = true
		return err
	}
	ev := w.newStepEvent(storage.EventStepMisused, stepKey, attempt)
	ev.Error = recordableText(call.Error())
	w.record(ev)
	recorded = true
	panic(uncatchableFailure{err: recordedMisuse(ev)})
}

func recordedMisuse(ev storage.JournalEvent) error {
	return fmt.Errorf("camille: step %q cannot count as completed: %s", ev.StepKey, ev.Error)
}

func (e ending) afterRefusedCall(call *refusedCall) ending {
	if call == nil || e.commit == nil || strings.Contains(e.commit.Error, call.Error()) {
		return e
	}
	commit := *e.commit
	commit.Error = recordableText(call.Error())
	if commit.NewStatus == storage.StatusCanceled {
		return ending{commit: &commit, err: e.err}
	}
	failure := error(call)
	if e.err != nil {
		failure = fmt.Errorf("%w (the turn ended with: %w)", call, e.err)
		commit.Error = recordableText(failure.Error())
	}
	commit.NewStatus = storage.StatusFailed
	commit.CountAttempt = false
	commit.WakeupAt = nil
	commit.WaitingSignal = ""
	commit.Output = nil
	return ending{commit: &commit, err: failure}
}

func (t *turn) reportRefusedCall(call *refusedCall) {
	err := t.worker.storage.proto.DeliverSignal(context.WithoutCancel(t.ctx), t.exec.ID, storage.Signal{
		ID:      fmt.Sprintf("%s-%d", refusedCallSignal, t.exec.LeaseToken),
		Name:    refusedCallSignal,
		Payload: []byte(recordableText(call.detail)),
	})
	if err != nil && !errors.Is(err, storage.ErrExecutionFinished) && !errors.Is(err, storage.ErrNotFound) {
		t.logger.Error("camille: could not record a refused workflow primitive, the execution may complete without it", "error", err, "refused", call.detail)
	}
}

func (t *turn) endingForReportedCall(replayed []storage.JournalEvent, journalLength int) (ending, bool) {
	if !slices.ContainsFunc(replayed, func(ev storage.JournalEvent) bool { return isStepOutcome(ev.Type) }) {
		return ending{}, false
	}
	reported, err := untilAnswered(t.worker.checkpointer.ctx, t.worker.storage, t.logger, "ListUnconsumedSignals", func(ctx context.Context) ([]storage.Signal, error) {
		return t.worker.storage.proto.ListUnconsumedSignals(ctx, t.exec.ID, refusedCallSignal)
	})
	if err != nil {
		return endingFor(err), true
	}
	if len(reported) == 0 {
		return ending{}, false
	}
	failed := failedEnding(&refusedCall{detail: string(reported[0].Payload)})
	failed.commit.ConsumeSignal = &storage.SignalConsumption{ID: reported[0].ID, Seq: int64(journalLength) + 1}
	return failed, true
}
