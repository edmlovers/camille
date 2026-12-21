package durabletest

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type ExportedExecution struct {
	Execution storage.Execution      `json:"execution"`
	Journal   []storage.JournalEvent `json:"journal"`
}

func ReplayFromJSON[In any, Out any](ctx context.Context, wf sdk.WorkflowDef[In, Out], data []byte) (engine.ReplayResult, error) {
	var exported ExportedExecution
	if err := json.Unmarshal(data, &exported); err != nil {
		return engine.ReplayResult{}, fmt.Errorf("durabletest: unmarshal exported execution: %w", err)
	}
	clock := NewVirtualClock(exported.Execution.CreatedAt)
	return engine.Replay(ctx, exported.Execution.ID, wf.Wrap(), exported.Execution.Input, exported.Journal, clock, engine.JSONCodec{})
}
