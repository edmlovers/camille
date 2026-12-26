package engine

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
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
	Limits         Limits

	BacklogInterval       time.Duration
	MismatchBackoff       RetryPolicy
	ShutdownGracePeriod   time.Duration
	ShutdownCancelTimeout time.Duration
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
	if out.BacklogInterval == 0 {
		out.BacklogInterval = 30 * time.Second
	}
	out.Limits = out.Limits.WithDefaults()
	if out.MismatchBackoff == (RetryPolicy{}) {
		out.MismatchBackoff = RetryPolicy{InitialInterval: 30 * time.Second, MaxInterval: 10 * time.Minute}
	}
	if out.ShutdownGracePeriod <= 0 {
		out.ShutdownGracePeriod = 20 * time.Second
	}
	if out.ShutdownCancelTimeout <= 0 {
		out.ShutdownCancelTimeout = 5 * time.Second
	}
	return out
}

type Engine struct {
	cfg    Config
	proto  protocol.EngineProtocol
	wakeCh chan struct{}
	totals *totals

	mu        sync.RWMutex
	workflows map[string]WorkflowFunc
	running   map[*worker]struct{}
}

func New(proto protocol.EngineProtocol, cfg Config) *Engine {
	return &Engine{
		cfg:       cfg.withDefaults(),
		proto:     proto,
		wakeCh:    make(chan struct{}, 1),
		totals:    &totals{},
		workflows: make(map[string]WorkflowFunc),
		running:   make(map[*worker]struct{}),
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

func (e *Engine) Limits() Limits { return e.cfg.Limits }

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

func (e *Engine) validateNames() error {
	if err := storage.ValidateClaim(e.cfg.newLeaseOwner(), e.cfg.Queue, e.registeredNames()); err != nil {
		return fmt.Errorf("camille: this worker cannot run: %w", err)
	}
	return nil
}

func (e *Engine) registeredNames() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return slices.Sorted(maps.Keys(e.workflows))
}

func (e *Engine) trackWorker(w *worker) (forget func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running[w] = struct{}{}
	return func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		delete(e.running, w)
	}
}

func (e *Engine) runningWorkers() []*worker {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return slices.Collect(maps.Keys(e.running))
}
