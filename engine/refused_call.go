package engine

import (
	"fmt"
	"strings"

	"github.com/edmlovers/camille/storage"
)

const (
	detailStrayPrimitive  = "%s was called outside the goroutine that runs the workflow function"
	detailNestedPrimitive = "%s was called inside a step or another primitive"
)

type refusedCall struct {
	detail string
}

func (c *refusedCall) Error() string {
	return "camille: refused a workflow primitive, so it did nothing: " + c.detail
}

func (g *primitiveGuard) refuse(call *refusedCall) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.ended && g.refused == nil {
		g.refused = call
	}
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

func (g *primitiveGuard) callNotRepeatedByTheNextTurn() *refusedCall {
	if _, parked := g.outcome.(suspendWait); !parked && !g.ranStep {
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
