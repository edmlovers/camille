package durabletest

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

// ExportedExecution is the JSON schema emitted by `camille inspect --export`
// and consumed by ReplayFromJSON for local determinism verification.
type ExportedExecution struct {
	Execution storage.Execution      `json:"execution"`
	Journal   []storage.JournalEvent `json:"journal"`
}

// ReplayFromJSON replays an exported execution journal against wf without touching storage.
// Returns a *sdk.DeterminismError if wf diverges from the recorded journal.
func ReplayFromJSON[In any, Out any](ctx context.Context, wf sdk.WorkflowDef[In, Out], data []byte) (engine.ReplayResult, error) {
	var exported ExportedExecution
	if err := json.Unmarshal(data, &exported); err != nil {
		return engine.ReplayResult{}, fmt.Errorf("durabletest: unmarshal exported execution: %w", err)
	}
	clock := NewVirtualClock(exported.Execution.CreatedAt)
	return engine.Replay(ctx, exported.Execution.ID, wf.Wrap(), exported.Execution.Input, exported.Journal, clock, engine.JSONCodec{})
}
