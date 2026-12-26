package engine

import (
	"context"
	"log/slog"
	"time"
)

const BacklogCountLimit = 10_000

type backlogMeter struct {
	worker    *worker
	interval  time.Duration
	workflows func() []string
	logger    *slog.Logger

	reported map[string]bool
}

func (m *backlogMeter) run(ctx context.Context) {
	for {
		if err := m.measure(ctx); err != nil && ctx.Err() == nil {
			m.logger.Warn("camille: measuring the backlog failed, the previous measurement is kept", "error", err)
		}
		if pause(ctx, m.interval) != nil {
			return
		}
	}
}

func (m *backlogMeter) measure(ctx context.Context) error {
	workflows, err := m.worker.storage.measureBacklog(ctx)
	if err != nil {
		return err
	}
	measured := &backlogMeasurement{takenAt: time.Now(), clockTime: m.worker.cfg.Clock.Now(), workflows: workflows}
	m.worker.backlog.Store(measured)
	m.warnAboutUnregistered(measured.seenBy(m.workflows()))
	return nil
}

func (m *backlogMeter) warnAboutUnregistered(backlog Backlog) {
	stillWaiting := make(map[string]bool)
	for _, workflow := range backlog.Workflows {
		if workflow.Registered || workflow.OldestReadyFor < m.interval {
			continue
		}
		stillWaiting[workflow.WorkflowName] = true
		if !m.reported[workflow.WorkflowName] {
			m.logger.Warn("camille: ready executions wait for a workflow that this worker has not registered", "workflow", workflow.WorkflowName, "ready", workflow.Ready, "oldest", workflow.OldestReadyFor)
		}
	}
	m.reported = stillWaiting
}
