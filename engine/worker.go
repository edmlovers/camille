package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type worker struct {
	cfg    Config
	lookup func(name string) (WorkflowFunc, bool)
	wake   func()

	accepting context.Context
	working   context.Context
	interrupt context.CancelCauseFunc
	abandon   context.CancelCauseFunc
	stopBeats context.CancelFunc

	storage      *workerStorage
	checkpointer *checkpointer
	heartbeater  *heartbeater
	observer     *observer

	active  atomic.Int64
	backlog atomic.Pointer[backlogMeasurement]

	checkpointing sync.WaitGroup
	beating       sync.WaitGroup
}

func (e *Engine) newWorker(accepting context.Context) *worker {
	detached := context.WithoutCancel(accepting)
	working, interrupt := context.WithCancelCause(detached)
	storing, abandon := context.WithCancelCause(detached)
	beating, stopBeats := context.WithCancel(detached)
	observer := newObserver(e.cfg, e.totals)
	store := newWorkerStorage(e.proto, e.cfg, observer)
	w := &worker{
		cfg:          e.cfg,
		lookup:       e.lookup,
		wake:         e.Notify,
		accepting:    accepting,
		working:      working,
		interrupt:    interrupt,
		abandon:      abandon,
		stopBeats:    stopBeats,
		storage:      store,
		checkpointer: newCheckpointer(storing, store),
		heartbeater:  newHeartbeater(beating, store, e.cfg.LeaseTTL),
		observer:     observer,
	}
	w.checkpointing.Go(w.checkpointer.run)
	w.beating.Go(w.heartbeater.run)
	return w
}

func (w *worker) stop(settled <-chan struct{}, grace time.Duration) (abandoned bool) {
	if !waitWithin(settled, grace) {
		w.interrupt(errShutdown)
		if !waitWithin(settled, w.cfg.ShutdownCancelTimeout) {
			abandoned = true
			w.abandon(errAbandoned)
			w.cfg.Logger.Error("camille: stopped with executions still held; they will be recovered after their leases expire")
		}
	}
	close(w.checkpointer.stop)
	w.checkpointing.Wait()
	w.stopBeats()
	w.beating.Wait()
	w.interrupt(errShutdown)
	w.abandon(errAbandoned)
	w.observer.close()
	return abandoned
}

func (e *Engine) Run(ctx context.Context) error {
	if err := e.validateNames(); err != nil {
		return err
	}
	w := e.newWorker(ctx)
	defer e.trackWorker(w)()
	slots := make(chan struct{}, e.cfg.MaxConcurrency)
	for range e.cfg.MaxConcurrency {
		slots <- struct{}{}
	}
	claimed := make(chan claimedExecution)
	held := &heldLeases{claims: make(map[string]heldClaim)}
	poller := &poller{
		storage:      w.storage,
		pollInterval: e.cfg.PollInterval,
		workflows:    e.registeredNames,
		logger:       e.cfg.Logger,
		wake:         e.wakeCh,
		slots:        slots,
		held:         held,
		claimed:      claimed,
	}
	recoverer := &recoverer{storage: w.storage, logger: e.cfg.Logger, wake: e.Notify}
	runner := &runner{worker: w, slots: slots, held: held, claimed: claimed}

	var components sync.WaitGroup
	components.Go(func() { recoverer.run(w.accepting) })
	components.Go(func() { poller.run(w.accepting, w.working) })
	components.Go(runner.run)
	if e.cfg.BacklogInterval > 0 {
		meter := &backlogMeter{worker: w, interval: e.cfg.BacklogInterval, workflows: e.registeredNames, logger: e.cfg.Logger}
		components.Go(func() { meter.run(w.accepting) })
	}
	settled := make(chan struct{})
	go func() {
		defer close(settled)
		components.Wait()
	}()

	<-ctx.Done()
	w.stop(settled, e.cfg.ShutdownGracePeriod)
	return nil
}

func (w *worker) recoverAndClaim(ctx context.Context, workflows []string, limit int) ([]claimedExecution, error) {
	for {
		recovered, err := w.storage.recoverExpired(ctx)
		if err != nil {
			return nil, fmt.Errorf("camille: recover expired leases: %w", err)
		}
		if len(recovered) < recoverBatchSize {
			break
		}
	}
	claimed, err := w.storage.claim(ctx, workflows, limit)
	if err != nil {
		return nil, fmt.Errorf("camille: claim executions: %w", err)
	}
	return claimed, nil
}

func (e *Engine) ProcessOnce(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = e.cfg.MaxConcurrency
	}
	if err := e.validateNames(); err != nil {
		return 0, err
	}
	w := e.newWorker(ctx)
	settled := make(chan struct{})
	claimed, err := w.recoverAndClaim(ctx, e.registeredNames(), limit)
	if err != nil || len(claimed) == 0 {
		close(settled)
		w.stop(settled, 0)
		return 0, err
	}

	turns := make([]*turn, len(claimed))
	for i, exec := range claimed {
		turns[i] = w.beginTurn(exec)
	}
	go func() {
		defer close(settled)
		for _, t := range turns {
			var running sync.WaitGroup
			running.Go(func() { t.run() })
			running.Wait()
		}
	}()

	select {
	case <-settled:
	case <-ctx.Done():
	}
	if w.stop(settled, 0) {
		return len(claimed), context.Cause(ctx)
	}
	return len(claimed), nil
}
