package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

type Config struct {
	WorkerID       string
	Queue          string
	LeaseTTL       time.Duration
	PollInterval   time.Duration
	MaxConcurrency int
	Clock          storage.Clock
	Codec          Codec
	Logger         *slog.Logger
	Hooks          Hooks
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.WorkerID == "" {
		out.WorkerID = "worker-default"
	}
	if out.Queue == "" {
		out.Queue = storage.DefaultQueue
	}
	if out.LeaseTTL <= 0 {
		out.LeaseTTL = 30 * time.Second
	}
	if out.PollInterval <= 0 {
		out.PollInterval = 100 * time.Millisecond
	}
	if out.MaxConcurrency <= 0 {
		out.MaxConcurrency = 8
	}
	if out.Clock == nil {
		out.Clock = storage.RealClock{}
	}
	if out.Codec == nil {
		out.Codec = JSONCodec{}
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	if out.Hooks == nil {
		out.Hooks = NopHooks{}
	}
	return out
}

type Engine struct {
	cfg    Config
	proto  protocol.EngineProtocol
	wakeCh chan struct{}

	mu        sync.RWMutex
	workflows map[string]WorkflowFunc
}

func New(proto protocol.EngineProtocol, cfg Config) *Engine {
	return &Engine{
		cfg:       cfg.withDefaults(),
		proto:     proto,
		wakeCh:    make(chan struct{}, 1),
		workflows: make(map[string]WorkflowFunc),
	}
}

func NewEmbedded(store storage.Store, cfg Config) *Engine {
	var eng *Engine
	transport := protocol.NewInProcessTransport(store, func(queue string) {
		if eng != nil && (queue == "" || queue == eng.cfg.Queue) {
			eng.Notify()
		}
	})
	eng = New(transport, cfg)
	return eng
}

func (e *Engine) Notify() {
	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
}

func (e *Engine) Protocol() protocol.EngineProtocol { return e.proto }

func (e *Engine) Clock() storage.Clock { return e.cfg.Clock }

func (e *Engine) Codec() Codec { return e.cfg.Codec }

func (e *Engine) Queue() string { return e.cfg.Queue }

func (e *Engine) Register(name string, fn WorkflowFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.workflows[name] = fn
}

func (e *Engine) lookup(name string) (WorkflowFunc, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	fn, ok := e.workflows[name]
	return fn, ok
}

func (e *Engine) Run(ctx context.Context) error {
	sem := make(chan struct{}, e.cfg.MaxConcurrency)
	var wg sync.WaitGroup

	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()

	claimAndDispatch := func() {
		avail := cap(sem) - len(sem)
		if avail <= 0 {
			return
		}
		claimed, err := e.proto.ClaimExecutions(ctx, e.cfg.WorkerID, e.cfg.Queue, e.cfg.LeaseTTL, avail)
		if err != nil {
			if ctx.Err() == nil {
				e.cfg.Logger.Error("camille: claim executions failed", "error", err)
			}
			return
		}
		for _, c := range claimed {
			sem <- struct{}{}
			wg.Add(1)
			go func(exec storage.Execution) {
				defer wg.Done()
				defer func() { <-sem }()
				e.executeTurn(context.WithoutCancel(ctx), exec)
			}(c.Execution)
		}
	}

	claimAndDispatch()

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-e.wakeCh:
			claimAndDispatch()
		case <-ticker.C:
			claimAndDispatch()
		}
	}
}

func (e *Engine) ProcessOnce(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = e.cfg.MaxConcurrency
	}
	claimed, err := e.proto.ClaimExecutions(ctx, e.cfg.WorkerID, e.cfg.Queue, e.cfg.LeaseTTL, limit)
	if err != nil {
		return 0, err
	}
	for _, c := range claimed {
		e.executeTurn(ctx, c.Execution)
	}
	return len(claimed), nil
}

func (e *Engine) executeTurn(parentCtx context.Context, exec storage.Execution) {
	start := e.cfg.Clock.Now()
	e.cfg.Hooks.OnTurnStart(parentCtx, exec)

	logger := e.cfg.Logger.With("execution_id", exec.ID, "workflow", exec.WorkflowName, "lease_token", exec.LeaseToken)

	wf, ok := e.lookup(exec.WorkflowName)
	if !ok {
		errMsg := fmt.Sprintf("%s: %q", ErrWorkflowNotRegistered.Error(), exec.WorkflowName)
		_, _ = e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
			ExecutionID:     exec.ID,
			LeaseToken:      exec.LeaseToken,
			ExpectedVersion: exec.Version,
			NewStatus:       storage.StatusFailed,
			Error:           errMsg,
		})
		e.cfg.Hooks.OnTurnEnd(parentCtx, exec, storage.StatusFailed, e.cfg.Clock.Now().Sub(start), ErrWorkflowNotRegistered)
		return
	}

	journal, err := e.proto.LoadJournal(parentCtx, exec.ID)
	if err != nil {
		logger.Error("camille: failed to load journal", "error", err)
		e.cfg.Hooks.OnTurnEnd(parentCtx, exec, exec.Status, e.cfg.Clock.Now().Sub(start), err)
		return
	}

	turnCtx, cancelTurn := context.WithCancel(parentCtx)
	defer cancelTurn()

	var execCanceled atomic.Bool
	var staleLease atomic.Bool

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	hbInterval := e.cfg.LeaseTTL / 3
	if hbInterval < 10*time.Millisecond {
		hbInterval = 10 * time.Millisecond
	}
	go func() {
		defer close(hbDone)
		t := time.NewTicker(hbInterval)
		defer t.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-turnCtx.Done():
				return
			case <-t.C:
				err := e.proto.RenewLease(turnCtx, exec.ID, exec.LeaseToken, e.cfg.LeaseTTL)
				if err == nil {
					continue
				}
				if errors.Is(err, storage.ErrExecutionCanceled) {
					execCanceled.Store(true)
					cancelTurn()
					return
				}
				if errors.Is(err, storage.ErrStaleLease) {
					staleLease.Store(true)
					cancelTurn()
					return
				}
			}
		}
	}()

	stopHeartbeat := func() {
		close(hbStop)
		<-hbDone
	}

	wctx := &WorkflowContext{
		ctx:          turnCtx,
		exec:         exec,
		version:      exec.Version,
		journal:      journal,
		proto:        e.proto,
		clock:        e.cfg.Clock,
		codec:        e.cfg.Codec,
		logger:       logger,
		hooks:        e.cfg.Hooks,
		leaseTTL:     e.cfg.LeaseTTL,
		execCanceled: &execCanceled,
		staleLease:   &staleLease,
	}

	var (
		finalStatus = storage.StatusRunning
		finalErr    error
	)

	func() {
		defer func() {
			stopHeartbeat()
			if r := recover(); r != nil {
				switch v := r.(type) {
				case suspendWait:
					finalStatus = storage.StatusWaiting
					res, cerr := e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
						ExecutionID:     exec.ID,
						LeaseToken:      exec.LeaseToken,
						ExpectedVersion: wctx.version,
						NewStatus:       storage.StatusWaiting,
						WakeupAt:        v.wakeupAt,
						WaitingSignal:   v.waitingSignal,
						Events:          v.events,
					})
					if cerr != nil && !errors.Is(cerr, storage.ErrStaleLease) {
						finalErr = cerr
						logger.Error("camille: commit wait failed", "error", cerr)
					} else if res.WokenBySignal {
						finalStatus = storage.StatusPending
					}

				case suspendRetry:
					finalStatus = storage.StatusPending
					wakeup := v.wakeupAt
					_, cerr := e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
						ExecutionID:     exec.ID,
						LeaseToken:      exec.LeaseToken,
						ExpectedVersion: wctx.version,
						NewStatus:       storage.StatusPending,
						WakeupAt:        &wakeup,
						Events:          []storage.JournalEvent{v.event},
					})
					if cerr != nil && !errors.Is(cerr, storage.ErrStaleLease) {
						finalErr = cerr
						logger.Error("camille: commit retry failed", "error", cerr)
					}

				case suspendCancel:
					finalStatus = storage.StatusCanceled
					_, cerr := e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
						ExecutionID:     exec.ID,
						LeaseToken:      exec.LeaseToken,
						ExpectedVersion: wctx.version,
						NewStatus:       storage.StatusCanceled,
					})
					if cerr != nil && !errors.Is(cerr, storage.ErrStaleLease) {
						finalErr = cerr
					}

				case suspendStaleLease:
					finalStatus = exec.Status
					finalErr = storage.ErrStaleLease
					logger.Warn("camille: lease lost during turn, discarding")

				case abortDeterminism:
					finalStatus = storage.StatusFailed
					finalErr = v.err
					_, _ = e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
						ExecutionID:     exec.ID,
						LeaseToken:      exec.LeaseToken,
						ExpectedVersion: wctx.version,
						NewStatus:       storage.StatusFailed,
						Error:           v.err.Error(),
					})

				default:
					finalStatus = storage.StatusFailed
					finalErr = fmt.Errorf("workflow panic: %v", r)
					_, _ = e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
						ExecutionID:     exec.ID,
						LeaseToken:      exec.LeaseToken,
						ExpectedVersion: wctx.version,
						NewStatus:       storage.StatusFailed,
						Error:           finalErr.Error(),
					})
				}
			}
		}()

		out, wfErr := wf(wctx, exec.Input)

		if staleLease.Load() {
			panic(suspendStaleLease{})
		}
		if execCanceled.Load() {
			panic(suspendCancel{})
		}

		if wfErr != nil {
			finalStatus = storage.StatusFailed
			finalErr = wfErr
			_, cerr := e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
				ExecutionID:     exec.ID,
				LeaseToken:      exec.LeaseToken,
				ExpectedVersion: wctx.version,
				NewStatus:       storage.StatusFailed,
				Error:           wfErr.Error(),
			})
			if cerr != nil && !errors.Is(cerr, storage.ErrStaleLease) {
				logger.Error("camille: commit failed status error", "error", cerr)
			}
			return
		}

		finalStatus = storage.StatusCompleted
		_, cerr := e.proto.CommitTurn(parentCtx, storage.CommitTurnRequest{
			ExecutionID:     exec.ID,
			LeaseToken:      exec.LeaseToken,
			ExpectedVersion: wctx.version,
			NewStatus:       storage.StatusCompleted,
			Output:          out,
		})
		if cerr != nil && !errors.Is(cerr, storage.ErrStaleLease) {
			finalErr = cerr
			logger.Error("camille: commit completed status error", "error", cerr)
		}
	}()

	e.cfg.Hooks.OnTurnEnd(parentCtx, exec, finalStatus, e.cfg.Clock.Now().Sub(start), finalErr)
}
