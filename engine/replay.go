package engine

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/edmlovers/camille/storage"
)

// ReplayResult reports the outcome of a pure local determinism replay.
type ReplayResult struct {
	Completed bool
	Output    []byte
	WorkflowErr error
}

// Replay runs wf against a static journal without touching storage.
// It returns a *DeterminismError if the workflow code diverges from the recorded journal.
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
				// Reached end of recorded journal cleanly with no divergence.
				err = nil
			case abortDeterminism:
				err = v.err
			default:
				err = fmt.Errorf("camille: unexpected panic during replay: %v", r)
			}
		}
	}()

	out, wfErr := wf(wctx, input)
	return ReplayResult{
		Completed:   true,
		Output:      out,
		WorkflowErr: wfErr,
	}, nil
}
