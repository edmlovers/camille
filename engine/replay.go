package engine

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/edmlovers/camille/storage"
)

type ReplayResult struct {
	Completed   bool
	Output      []byte
	WorkflowErr error
}

func newReplayContext(ctx context.Context, exec storage.Execution, journal []storage.JournalEvent, clock storage.Clock, codec Codec) *WorkflowContext {
	return &WorkflowContext{
		ctx:        ctx,
		exec:       exec,
		journal:    journal,
		clock:      clock,
		codec:      codec,
		logger:     slog.Default(),
		hooks:      NopHooks{},
		replayOnly: true,
	}
}

func Replay(ctx context.Context, execID string, wf WorkflowFunc, input []byte, journal []storage.JournalEvent, clock storage.Clock, codec Codec) (ReplayResult, error) {
	if clock == nil {
		clock = storage.RealClock{}
	}
	if codec == nil {
		codec = JSONCodec{}
	}

	wctx := newReplayContext(ctx, storage.Execution{ID: execID, Input: input}, journal, clock, codec)
	out, wfErr, unwound := wctx.runWorkflow(wf, input)
	switch v := unwound.(type) {
	case suspendReplayDone:
		return ReplayResult{}, nil
	case abortDeterminism:
		return ReplayResult{}, v.err
	case nil:
		if mismatch := wctx.mismatchBeforeJournalEnd(wfErr); mismatch != nil {
			return ReplayResult{}, mismatch
		}
		return ReplayResult{Completed: true, Output: out, WorkflowErr: wfErr}, nil
	}

	failure := failureFromPanic(unwound)
	if mismatch := wctx.mismatchBeforeJournalEnd(failure); mismatch != nil {
		return ReplayResult{}, mismatch
	}
	if _, recorded := unwound.(uncatchableFailure); recorded {
		return ReplayResult{Completed: true, WorkflowErr: failure}, nil
	}
	return ReplayResult{}, fmt.Errorf("camille: unexpected panic during replay: %v", unwound)
}
