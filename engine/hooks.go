package engine

import (
	"context"
	"time"

	"github.com/edmlovers/camille/storage"
)

type Hooks interface {
	OnTurnStart(ctx context.Context, exec storage.Execution)
	OnTurnEnd(ctx context.Context, exec storage.Execution, newStatus storage.ExecutionStatus, duration time.Duration, err error)
	OnStepStart(ctx context.Context, execID string, stepKey string, attempt int)
	OnStepEnd(ctx context.Context, execID string, stepKey string, attempt int, duration time.Duration, err error)
}

type NopHooks struct{}

func (NopHooks) OnTurnStart(context.Context, storage.Execution) {}
func (NopHooks) OnTurnEnd(context.Context, storage.Execution, storage.ExecutionStatus, time.Duration, error) {
}
func (NopHooks) OnStepStart(context.Context, string, string, int)                     {}
func (NopHooks) OnStepEnd(context.Context, string, string, int, time.Duration, error) {}
