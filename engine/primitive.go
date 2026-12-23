package engine

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sync"
)

var (
	errWorkflowEnded    = errors.New("camille: a workflow primitive was called after the workflow had ended")
	errPrimitiveAborted = errors.New("camille: the workflow goroutine exited inside a primitive")
)

type primitiveGuard struct {
	owner   string
	active  bool
	outcome any

	mu      sync.Mutex
	refused *refusedCall
	ranStep bool
	ended   bool
}

func newPrimitiveGuard() *primitiveGuard {
	return &primitiveGuard{owner: currentGoroutine()}
}

func currentGoroutine() string {
	var header [64]byte
	written := runtime.Stack(header[:], false)
	return string(bytes.Fields(header[:written])[1])
}

func (w *WorkflowContext) refuseStrayCall(operation string) {
	call := &refusedCall{detail: fmt.Sprintf(detailStrayPrimitive, operation)}
	afterEnd := w.guard.refuse(call)
	w.logger.Error("camille: refused a workflow primitive outside the workflow goroutine and ended the calling goroutine", "operation", operation)
	if afterEnd && w.turn != nil && w.guard.hasRunStep() {
		w.turn.reportRefusedCall(call)
	}
	runtime.Goexit()
}

func (w *WorkflowContext) perform(operation string, primitive func()) {
	guard := w.guard
	if currentGoroutine() != guard.owner {
		w.refuseStrayCall(operation)
	}
	if guard.active {
		call := &refusedCall{detail: fmt.Sprintf(detailNestedPrimitive, operation)}
		guard.refuse(call)
		panic(call)
	}
	w.endAfterRefusedCall()
	if guard.outcome != nil {
		panic(guard.outcome)
	}

	guard.active = true
	finished := false
	defer func() {
		guard.active = false
		if finished {
			return
		}
		switch recovered := recover(); {
		case recovered == nil:
			guard.outcome = interrupted{cause: errPrimitiveAborted}
		case isControlOutcome(recovered):
			guard.outcome = recovered
			panic(recovered)
		default:
			guard.outcome = uncatchableFailure{err: failureFromPanic(recovered)}
			panic(guard.outcome)
		}
	}()
	primitive()
	w.endAfterRefusedCall()
	if guard.outcome != nil {
		panic(guard.outcome)
	}
	finished = true
}

func (w *WorkflowContext) endAfterRefusedCall() {
	call := w.guard.refusedCall()
	if w.guard.outcome != nil || call == nil {
		return
	}
	if w.guard.hasRunStep() {
		w.guard.outcome = uncatchableFailure{err: call}
		return
	}
	w.guard.outcome = abortDeterminism{err: &DeterminismError{
		ExecutionID: w.exec.ID,
		Seq:         w.nextSeq(),
		Detail:      call.detail,
	}}
}

func isControlOutcome(recovered any) bool {
	switch recovered.(type) {
	case suspendWait, suspendRetry, interrupted, suspendReplayDone, abortDeterminism, uncatchableFailure:
		return true
	default:
		return false
	}
}

func (w *WorkflowContext) runWorkflow(workflow WorkflowFunc, input []byte) (output []byte, err error, unwound any) {
	w.guard = newPrimitiveGuard()
	output, err, unwound = callWorkflow(workflow, w, input)
	w.guard.end()
	w.endAfterRefusedCall()
	if w.guard.outcome != nil {
		return nil, nil, w.guard.outcome
	}
	w.guard.outcome = interrupted{cause: errWorkflowEnded}
	return output, err, unwound
}

func callWorkflow(workflow WorkflowFunc, w *WorkflowContext, input []byte) (output []byte, err error, panicked any) {
	defer func() { panicked = recover() }()
	output, err = workflow(w, input)
	return output, err, nil
}
