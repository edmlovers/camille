package engine

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/storage"
)

const (
	HookBufferSize = 1024

	hookFlushTimeout = time.Second
)

type totals struct {
	leasesLost        atomic.Uint64
	leasesRecovered   atomic.Uint64
	mismatches        atomic.Uint64
	poisonPills       atomic.Uint64
	outcomesUnknown   atomic.Uint64
	storageOutages    atomic.Uint64
	hookEventsDropped atomic.Uint64
	hookFailures      atomic.Uint64
}

type hookCall struct {
	event  any
	invoke func()
}

type observer struct {
	hooks     Hooks
	queue     string
	logger    *slog.Logger
	totals    *totals
	activity  chan hookCall
	incidents chan hookCall
	stop      chan struct{}
	stopped   chan struct{}
	closed    atomic.Bool
}

func newObserver(cfg Config, totals *totals) *observer {
	o := &observer{
		hooks:     cfg.Hooks,
		queue:     cfg.Queue,
		logger:    cfg.Logger,
		totals:    totals,
		activity:  make(chan hookCall, HookBufferSize),
		incidents: make(chan hookCall, HookBufferSize),
		stop:      make(chan struct{}),
		stopped:   make(chan struct{}),
	}
	go o.deliver()
	return o
}

func (o *observer) close() {
	close(o.stop)
	flushed := waitWithin(o.stopped, hookFlushTimeout)
	o.closed.Store(true)
	if !flushed {
		o.logger.Warn("camille: a hook did not return in time, its remaining events are dropped")
	}
}

func (o *observer) deliver() {
	finished := false
	defer func() {
		if !finished {
			go o.deliver()
		}
	}()
	for call, ok := o.next(); ok; call, ok = o.next() {
		o.invoke(call)
	}
	finished = true
	close(o.stopped)
}

func (o *observer) next() (hookCall, bool) {
	if call, ok := o.buffered(); ok {
		return call, true
	}
	select {
	case call := <-o.incidents:
		return call, true
	case call := <-o.activity:
		return call, true
	case <-o.stop:
		return o.buffered()
	}
}

func (o *observer) buffered() (hookCall, bool) {
	select {
	case call := <-o.incidents:
		return call, true
	default:
	}
	select {
	case call := <-o.activity:
		return call, true
	default:
		return hookCall{}, false
	}
}

func (o *observer) invoke(call hookCall) {
	if o.closed.Load() {
		o.totals.hookEventsDropped.Add(1)
		return
	}
	returned := false
	defer func() {
		if returned {
			return
		}
		recovered := recover()
		failures := o.totals.hookFailures.Add(1)
		if !isPowerOfTwo(failures) {
			return
		}
		o.logger.Error("camille: a hook panicked or ended its goroutine, the execution is not affected", "event", fmt.Sprintf("%T", call.event), "failures", failures, "panic", recordableText(fmt.Sprint(recovered)), "stack", string(debug.Stack()))
	}()
	call.invoke()
	returned = true
}

func isPowerOfTwo(count uint64) bool {
	return count&(count-1) == 0
}

func notify[E any](o *observer, buffer chan<- hookCall, hook func(E), event E) {
	if hook == nil {
		return
	}
	if o.closed.Load() {
		o.totals.hookEventsDropped.Add(1)
		return
	}
	select {
	case buffer <- hookCall{event: event, invoke: func() { hook(event) }}:
	default:
		o.totals.hookEventsDropped.Add(1)
	}
}

func (o *observer) turnStarted(event TurnStart) {
	notify(o, o.activity, o.hooks.OnTurnStart, event)
}

func (o *observer) turnEnded(event TurnEnd) {
	notify(o, o.activity, o.hooks.OnTurnEnd, event)
}

func (o *observer) stepStarted(event StepStart) {
	notify(o, o.activity, o.hooks.OnStepStart, event)
}

func (o *observer) stepEnded(event StepEnd) {
	notify(o, o.activity, o.hooks.OnStepEnd, event)
}

func (o *observer) leaseLost(event LeaseLost) {
	o.totals.leasesLost.Add(1)
	notify(o, o.incidents, o.hooks.OnLeaseLost, event)
}

func (o *observer) leasesRecovered(executions []storage.RecoveredExecution) {
	if len(executions) == 0 {
		return
	}
	o.totals.leasesRecovered.Add(uint64(len(executions)))
	notify(o, o.incidents, o.hooks.OnLeasesRecovered, LeasesRecovered{Queue: o.queue, Executions: executions})
	for _, exec := range executions {
		if exec.Status == storage.StatusFailed {
			o.poisonPillFound(PoisonPill{
				Execution: ExecutionInfo{ID: exec.ID, WorkflowName: exec.WorkflowName, Queue: o.queue},
				Attempt:   exec.Attempt,
				Err:       errLeaseExpired,
			})
		}
	}
}

func (o *observer) mismatchFound(event Mismatch) {
	o.totals.mismatches.Add(1)
	notify(o, o.incidents, o.hooks.OnMismatch, event)
}

func (o *observer) poisonPillFound(event PoisonPill) {
	o.totals.poisonPills.Add(1)
	notify(o, o.incidents, o.hooks.OnPoisonPill, event)
}

func (o *observer) outcomeUnknown(event OutcomeUnknown) {
	o.totals.outcomesUnknown.Add(1)
	notify(o, o.incidents, o.hooks.OnOutcomeUnknown, event)
}

func (o *observer) storageUnavailable(unavailableFor time.Duration) {
	o.totals.storageOutages.Add(1)
	notify(o, o.incidents, o.hooks.OnStorageUnavailable, StorageUnavailable{Queue: o.queue, For: unavailableFor})
}

func (o *observer) storageRestored(after time.Duration) {
	notify(o, o.incidents, o.hooks.OnStorageRestored, StorageRestored{Queue: o.queue, After: after})
}
