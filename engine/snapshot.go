package engine

import (
	"slices"
	"time"

	"github.com/edmlovers/camille/storage"
)

type Snapshot struct {
	Queue                    string
	Capacity                 int
	ActiveExecutions         int
	StorageUnavailableFor    time.Duration
	RetryingCheckpoints      int
	OldestRetryingCheckpoint time.Duration
	Backlog                  Backlog
	Totals                   Totals
}

type Totals struct {
	LeasesLost        uint64
	LeasesRecovered   uint64
	Mismatches        uint64
	PoisonPills       uint64
	OutcomesUnknown   uint64
	StorageOutages    uint64
	HookEventsDropped uint64
	HookFailures      uint64
}

type Backlog struct {
	Measured  bool
	Age       time.Duration
	Workflows []WorkflowBacklog
}

type WorkflowBacklog struct {
	WorkflowName   string
	Registered     bool
	Ready          int
	OldestReadyFor time.Duration
}

func (b Backlog) Unregistered() WorkflowBacklog {
	var combined WorkflowBacklog
	for _, workflow := range b.Workflows {
		if !workflow.Registered {
			combined.Ready += workflow.Ready
			combined.OldestReadyFor = max(combined.OldestReadyFor, workflow.OldestReadyFor)
		}
	}
	return combined
}

func (t *totals) read() Totals {
	return Totals{
		LeasesLost:        t.leasesLost.Load(),
		LeasesRecovered:   t.leasesRecovered.Load(),
		Mismatches:        t.mismatches.Load(),
		PoisonPills:       t.poisonPills.Load(),
		OutcomesUnknown:   t.outcomesUnknown.Load(),
		StorageOutages:    t.storageOutages.Load(),
		HookEventsDropped: t.hookEventsDropped.Load(),
		HookFailures:      t.hookFailures.Load(),
	}
}

func (e *Engine) Snapshot() Snapshot {
	snapshot := Snapshot{Queue: e.cfg.Queue, Totals: e.totals.read()}
	var latest *backlogMeasurement
	for _, w := range e.runningWorkers() {
		snapshot.Capacity += w.cfg.MaxConcurrency
		snapshot.ActiveExecutions += int(w.active.Load())
		snapshot.StorageUnavailableFor = max(snapshot.StorageUnavailableFor, w.storage.health.unavailableFor())
		retrying, oldest := w.checkpointer.retrying.summary()
		snapshot.RetryingCheckpoints += retrying
		snapshot.OldestRetryingCheckpoint = max(snapshot.OldestRetryingCheckpoint, oldest)
		if measured := w.backlog.Load(); measured != nil && (latest == nil || measured.takenAt.After(latest.takenAt)) {
			latest = measured
		}
	}
	if latest != nil {
		snapshot.Backlog = latest.seenBy(e.registeredNames())
	}
	return snapshot
}

type backlogMeasurement struct {
	takenAt   time.Time
	clockTime time.Time
	workflows []storage.WorkflowBacklog
}

func (m *backlogMeasurement) seenBy(registered []string) Backlog {
	backlog := Backlog{Measured: true, Age: time.Since(m.takenAt)}
	waiting := make(map[string]bool, len(m.workflows))
	for _, workflow := range m.workflows {
		waiting[workflow.WorkflowName] = true
		backlog.Workflows = append(backlog.Workflows, WorkflowBacklog{
			WorkflowName:   workflow.WorkflowName,
			Registered:     slices.Contains(registered, workflow.WorkflowName),
			Ready:          workflow.Ready,
			OldestReadyFor: max(0, m.clockTime.Sub(workflow.OldestReadySince)),
		})
	}
	for _, name := range registered {
		if !waiting[name] {
			backlog.Workflows = append(backlog.Workflows, WorkflowBacklog{WorkflowName: name, Registered: true})
		}
	}
	return backlog
}
