package engine

import (
	"context"
	"time"

	"github.com/edmlovers/camille/storage"
)

// Hooks provides lightweight observability callbacks for metrics and tracing
// without pulling external dependencies into the core engine.
type Hooks interface {
	OnTurnStart(ctx context.Context, exec storage.Execution)
	OnTurnEnd(ctx context.Context, exec storage.Execution, newStatus storage.ExecutionStatus, duration time.Duration, err error)
	OnStepStart(ctx context.Context, execID string, stepKey string, attempt int)
	OnStepEnd(ctx context.Context, execID string, stepKey string, attempt int, duration time.Duration, err error)
}

// NopHooks is a no-op Hooks implementation.
type NopHooks struct{}

func (NopHooks) OnTurnStart(context.Context, storage.Execution)                                          {}
func (NopHooks) OnTurnEnd(context.Context, storage.Execution, storage.ExecutionStatus, time.Duration, error) {}
func (NopHooks) OnStepStart(context.Context, string, string, int)                                        {}
func (NopHooks) OnStepEnd(context.Context, string, string, int, time.Duration, error)                    {}
