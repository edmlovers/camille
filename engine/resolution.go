package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/edmlovers/camille/storage"
)

type ResultTypeError struct {
	StepKey  string
	Expected string
	Actual   string
}

func (e *ResultTypeError) Error() string {
	return fmt.Sprintf("camille: step %q returns %s, but the supplied result is %s", e.StepKey, e.Expected, e.Actual)
}

func (e *ResultTypeError) Unwrap() error { return storage.ErrPermanent }

type proposedResult struct {
	seq      int64
	kind     reflect.Type
	accepted bool
}

func (w *WorkflowContext) readsProposedResult() bool {
	return w.proposal != nil && w.journal[w.cursor-1].Seq == w.proposal.seq
}

func (w *WorkflowContext) requireProposedType(target any) {
	if !w.readsProposedResult() {
		return
	}
	if expected := reflect.TypeOf(target).Elem(); expected != w.proposal.kind {
		panic(uncatchableFailure{err: &ResultTypeError{
			StepKey:  w.journal[w.cursor-1].StepKey,
			Expected: expected.String(),
			Actual:   w.proposal.kind.String(),
		}})
	}
}

func (w *WorkflowContext) acceptProposedResult() {
	if w.readsProposedResult() {
		w.proposal.accepted = true
		panic(suspendReplayDone{})
	}
}

func CheckResolution(ctx context.Context, exec storage.Execution, wf WorkflowFunc, journal []storage.JournalEvent, codec Codec, request storage.RetryRequest, resultType reflect.Type) error {
	added, alreadyApplied, err := request.Resolve(exec.ID, exec.Status, journal, exec.UpdatedAt)
	if err != nil || alreadyApplied {
		return err
	}
	proposed := &proposedResult{seq: added[len(added)-1].Seq, kind: resultType}
	wctx := newReplayContext(ctx, exec, slices.Concat(journal, added), storage.RealClock{}, codec)
	wctx.proposal = proposed
	_, err, unwound := wctx.runWorkflow(wf, exec.Input)
	if proposed.accepted {
		return nil
	}
	if mismatch, diverged := unwound.(abortDeterminism); diverged {
		return mismatch.err
	}
	if unwound != nil {
		err = failureFromPanic(unwound)
	}
	var wrongType *ResultTypeError
	if errors.As(err, &wrongType) {
		return wrongType
	}
	if mismatch := wctx.mismatchBeforeJournalEnd(err); mismatch != nil {
		return mismatch
	}
	return fmt.Errorf("%w: the workflow code does not read the result of step %q", storage.ErrPermanent, added[len(added)-1].StepKey)
}
