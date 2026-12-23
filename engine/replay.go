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

func Replay(ctx context.Context, execID string, wf WorkflowFunc, input []byte, journal []storage.JournalEvent, clock storage.Clock, codec Codec) (res ReplayResult, err error) {
	if clock == nil {
		clock = storage.RealClock{}
	}
	if codec == nil {
		codec = JSONCodec{}
	}

	wctx := &WorkflowContext{
		ctx:        ctx,
		exec:       storage.Execution{ID: execID, Input: input},
		journal:    journal,
		clock:      clock,
		codec:      codec,
		logger:     slog.Default(),
		hooks:      NopHooks{},
		replayOnly: true,
	}

	defer func() {
		if r := recover(); r != nil {
			switch v := r.(type) {
			case suspendReplayDone:

				err = nil
			case abortDeterminism:
				err = v.err
			default:
				failure := failureFromPanic(r)
				if err = wctx.mismatchBeforeJournalEnd(failure); err != nil {
					return
				}
				if _, recorded := r.(uncatchableFailure); recorded {
					res = ReplayResult{Completed: true, WorkflowErr: failure}
					return
				}
				err = fmt.Errorf("camille: unexpected panic during replay: %v", r)
			}
		}
	}()

	out, wfErr := wf(wctx, input)
	if mismatch := wctx.mismatchBeforeJournalEnd(wfErr); mismatch != nil {
		return ReplayResult{}, mismatch
	}
	return ReplayResult{
		Completed:   true,
		Output:      out,
		WorkflowErr: wfErr,
	}, nil
}
