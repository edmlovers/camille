package chaostest

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/storagetest"
)

type Connect func(clock storage.Clock) storage.Store

type Backend struct {
	Open     func(t *testing.T) Connect
	Isolate  func(t *testing.T, scenario func(t *testing.T))
	LeaseTTL time.Duration

	ProcessingAllowance time.Duration
}

type world struct {
	t         *testing.T
	ttl       time.Duration
	allowance time.Duration
	connect   Connect
	store     storage.Store
}

func (b Backend) run(t *testing.T, name string, scenario func(w *world)) {
	t.Run(name, func(t *testing.T) {
		b.Isolate(t, func(t *testing.T) {
			connect := b.Open(t)
			scenario(&world{
				t: t, ttl: b.LeaseTTL, allowance: b.ProcessingAllowance,
				connect: connect, store: connect(storage.RealClock{}),
			})
		})
	})
}

type skewedClock struct {
	offset time.Duration
}

func (c skewedClock) Now() time.Time {
	return time.Now().UTC().Add(c.offset)
}

type worker struct {
	world  *world
	faults *storagetest.FaultyStore
	engine *engine.Engine
	client *sdk.Client
	cancel context.CancelFunc
	done   chan struct{}
	stop   sync.Once
}

func (w *world) worker(name string, configure ...func(*engine.Config)) *worker {
	cfg := engine.Config{
		WorkerID:       name,
		LeaseTTL:       w.ttl,
		PollInterval:   w.ttl / 30,
		MaxConcurrency: 4,
		Clock:          storage.RealClock{},
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),

		MismatchBackoff:       engine.RetryPolicy{InitialInterval: w.ttl},
		ShutdownGracePeriod:   w.ttl,
		ShutdownCancelTimeout: w.ttl / 3,
	}
	for _, apply := range configure {
		apply(&cfg)
	}
	faults := storagetest.NewFaultyStore(w.connect(cfg.Clock))
	eng := engine.NewEmbedded(faults, cfg)
	return &worker{world: w, faults: faults, engine: eng, client: sdk.NewClientFromEngine(eng)}
}

func (k *worker) start() *worker {
	ctx, cancel := context.WithCancel(context.Background())
	k.cancel = cancel
	k.done = make(chan struct{})
	go func() {
		defer close(k.done)
		if err := k.engine.Run(ctx); err != nil {
			k.world.t.Errorf("Run: %v", err)
		}
	}()
	k.world.t.Cleanup(k.shutdown)
	return k
}

func (k *worker) shutdown() {
	k.stop.Do(func() {
		k.cancel()
		<-k.done
	})
}

func (w *world) deadline() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 100*w.ttl)
}

func (w *world) await(what string, reached func() bool) {
	w.t.Helper()
	ctx, cancel := w.deadline()
	defer cancel()
	for !reached() {
		select {
		case <-time.After(w.ttl / 50):
		case <-ctx.Done():
			w.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (w *world) awaitClosed(what string, signal <-chan struct{}) {
	w.t.Helper()
	ctx, cancel := w.deadline()
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		w.t.Fatalf("timed out waiting for %s", what)
	}
}

func (w *world) awaitInjected(fault *storagetest.Fault, method storagetest.Method, execID string, calls int) {
	w.t.Helper()
	ctx, cancel := w.deadline()
	defer cancel()
	if err := fault.WaitFor(ctx, method, execID, calls); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) execution(execID string) storage.Execution {
	w.t.Helper()
	exec, err := w.store.GetExecution(context.Background(), execID)
	if err != nil {
		w.t.Fatalf("GetExecution(%s): %v", execID, err)
	}
	return exec
}

func (w *world) journal(execID string) []storage.JournalEvent {
	w.t.Helper()
	journal, err := w.store.LoadJournal(context.Background(), execID)
	if err != nil {
		w.t.Fatalf("LoadJournal(%s): %v", execID, err)
	}
	return journal
}

func (w *world) awaitStatus(execID string, status storage.ExecutionStatus) storage.Execution {
	w.t.Helper()
	var exec storage.Execution
	w.await(execID+" to become "+string(status), func() bool {
		exec = w.execution(execID)
		if exec.Status.IsTerminal() && exec.Status != status {
			w.t.Fatalf("%s became %s (%s), expected %s", execID, exec.Status, exec.Error, status)
		}
		return exec.Status == status
	})
	return exec
}

func (w *world) expectJournal(execID string, want ...storage.EventType) []storage.JournalEvent {
	w.t.Helper()
	journal := w.journal(execID)
	got := make([]storage.EventType, len(journal))
	matches := len(journal) == len(want)
	for i, ev := range journal {
		got[i] = ev.Type
		matches = matches && got[i] == want[i]
	}
	if !matches {
		w.t.Fatalf("journal of %s: expected %v, got %v", execID, want, got)
	}
	return journal
}

func (w *world) client() *sdk.Client {
	return sdk.NewClientFromEngine(engine.NewEmbedded(w.store, engine.Config{}))
}

func startAs[In, Out any](w *world, wf sdk.WorkflowDef[In, Out], execID string, input In, opts ...sdk.StartOption) sdk.ExecutionHandle[Out] {
	w.t.Helper()
	handle, err := sdk.Start(context.Background(), w.client(), wf, input, append(opts, sdk.WithExecutionID(execID))...)
	if err != nil {
		w.t.Fatalf("Start(%s): %v", execID, err)
	}
	return handle
}

type blockingStep struct {
	calls    atomic.Int32
	started  chan struct{}
	proceed  chan struct{}
	once     sync.Once
	released sync.Once
}

func (w *world) blockingStep() *blockingStep {
	step := &blockingStep{started: make(chan struct{}), proceed: make(chan struct{})}
	w.t.Cleanup(step.release)
	return step
}

func (s *blockingStep) release() {
	s.released.Do(func() { close(s.proceed) })
}

func (s *blockingStep) runIgnoringCancellation(context.Context) (string, error) {
	s.calls.Add(1)
	s.once.Do(func() { close(s.started) })
	<-s.proceed
	return "finished", nil
}

func (s *blockingStep) run(ctx context.Context) (string, error) {
	s.calls.Add(1)
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.proceed:
		return "finished", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}
