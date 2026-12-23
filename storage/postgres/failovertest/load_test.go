package failovertest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

const (
	leaseTTL       = 3 * time.Second
	workerCount    = 3
	maxConcurrency = 8
	poolSize       = 2*maxConcurrency + 4
	ordersInFlight = 30
	orderDeadline  = 3 * time.Minute
)

type sideEffect struct {
	started  int
	finished int
}

type externalLedger struct {
	mu      sync.Mutex
	effects map[string]sideEffect
}

func (l *externalLedger) update(key string, change func(*sideEffect)) sideEffect {
	l.mu.Lock()
	defer l.mu.Unlock()
	effect := l.effects[key]
	change(&effect)
	l.effects[key] = effect
	return effect
}

func (l *externalLedger) get(key string) sideEffect {
	return l.update(key, func(*sideEffect) {})
}

func (l *externalLedger) step(key string, duration time.Duration) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		l.update(key, func(e *sideEffect) { e.started++ })
		select {
		case <-time.After(duration):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		effect := l.update(key, func(e *sideEffect) { e.finished++ })
		return fmt.Sprintf("%s#%d", key, effect.finished), nil
	}
}

func (l *externalLedger) stepFailingOnce(key string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		effect := l.update(key, func(e *sideEffect) { e.started++; e.finished++ })
		if effect.started == 1 {
			return "", errors.New("the carrier is busy")
		}
		return fmt.Sprintf("%s#%d", key, effect.finished), nil
	}
}

var expectedRuns = map[string]int{"reserve": 1, "charge": 1, "pack": 1, "label": 2, "ship": 1, "notify": 1}

func packDuration(order int) time.Duration {
	if order%5 == 0 {
		return leaseTTL * 3 / 2
	}
	return leaseTTL / 30
}

func orderWorkflow(ledger *externalLedger) sdk.WorkflowDef[int, string] {
	return sdk.NewWorkflow("order", func(ctx *sdk.Context, order int) (string, error) {
		short := leaseTTL / 60
		key := func(step string) string { return ctx.ExecutionID() + "/" + step }
		if _, err := sdk.Step(ctx, "reserve", ledger.step(key("reserve"), short)); err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "charge", ledger.step(key("charge"), short), sdk.WithAtMostOnce()); err != nil {
			return "", err
		}
		sdk.Sleep(ctx, leaseTTL/20)
		if _, err := sdk.Step(ctx, "pack", ledger.step(key("pack"), packDuration(order))); err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "label", ledger.stepFailingOnce(key("label")), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: leaseTTL / 30})); err != nil {
			return "", err
		}
		approver, err := sdk.WaitForEvent[string](ctx, "approval")
		if err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "ship", ledger.step(key("ship"), short), sdk.WithAtMostOnce()); err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "notify", ledger.step(key("notify"), short)); err != nil {
			return "", err
		}
		return fmt.Sprintf("%d approved by %s", order, approver), nil
	})
}

type worker struct {
	name     string
	client   *sdk.Client
	pool     *pgxpool.Pool
	launches atomic.Int32
}

type workload struct {
	t            *testing.T
	ledger       *externalLedger
	acknowledged *acknowledgements
	workflow     sdk.WorkflowDef[int, string]
	workers      []*worker

	placing      sync.WaitGroup
	stopPlacing  context.CancelFunc
	working      context.Context
	stopWorkers  context.CancelFunc
	running      sync.WaitGroup
	placed       atomic.Int64
	clientErrors atomic.Int64
	unfinished   sync.Map
	stopOnce     sync.Once
}

func startWorkload(t *testing.T, dsn string) *workload {
	t.Helper()
	ledger := &externalLedger{effects: map[string]sideEffect{}}
	w := &workload{t: t, ledger: ledger, acknowledged: &acknowledgements{}, workflow: orderWorkflow(ledger)}
	working, stopWorkers := context.WithCancel(context.Background())
	placing, stopPlacing := context.WithCancel(context.Background())
	w.working, w.stopWorkers, w.stopPlacing = working, stopWorkers, stopPlacing
	t.Cleanup(w.stop)
	for i := range workerCount {
		pool, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprint("worker-", i)
		store := recordingStore{Store: postgres.New(pool), worker: name, acknowledged: w.acknowledged}
		eng := engine.NewEmbedded(store, engine.Config{
			WorkerID:            name,
			LeaseTTL:            leaseTTL,
			MaxConcurrency:      maxConcurrency,
			Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
			ShutdownGracePeriod: leaseTTL,
		})
		sdk.Register(eng, w.workflow)
		k := &worker{name: name, client: sdk.NewClientFromEngine(eng), pool: pool}
		w.workers = append(w.workers, k)
		w.running.Go(func() {
			k.launches.Add(1)
			if err := eng.Run(working); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		})
	}
	for range ordersInFlight {
		w.placing.Go(func() {
			for placing.Err() == nil {
				w.placeOrder(int(w.placed.Add(1)))
			}
		})
	}
	return w
}

func (w *workload) stop() {
	w.stopOnce.Do(func() {
		w.stopPlacing()
		w.stopWorkers()
		w.running.Wait()
		w.placing.Wait()
		for _, k := range w.workers {
			k.pool.Close()
		}
	})
}

func (w *workload) finishOrders() {
	w.stopPlacing()
	w.placing.Wait()
}

func orderID(order int) string { return fmt.Sprintf("order-%05d", order) }

func (w *workload) untilAccepted(order int, send func(client *sdk.Client) error) bool {
	deadline := time.Now().Add(orderDeadline)
	for try := order; time.Now().Before(deadline); try++ {
		err := send(w.workers[try%workerCount].client)
		if err == nil {
			return true
		}
		if !storage.IsTransient(err) {
			w.t.Errorf("%s was rejected: %v", orderID(order), err)
			return false
		}
		w.clientErrors.Add(1)
		if w.working.Err() != nil {
			return false
		}
	}
	w.t.Errorf("a request for %s was never accepted", orderID(order))
	return false
}

func (w *workload) placeOrder(order int) {
	ctx := context.Background()
	id := orderID(order)
	w.unfinished.Store(id, true)
	if !w.untilAccepted(order, func(client *sdk.Client) error {
		_, err := sdk.Start(ctx, client, w.workflow, order, sdk.WithExecutionID(id))
		return err
	}) {
		return
	}
	if order%2 == 0 {
		time.Sleep(leaseTTL / 3)
	}
	if !w.untilAccepted(order, func(client *sdk.Client) error {
		return sdk.Signal(ctx, client, id, "approval-1", "approval", "alice")
	}) {
		return
	}
	deadline := time.Now().Add(orderDeadline)
	for time.Now().Before(deadline) && w.working.Err() == nil {
		reading, cancel := context.WithTimeout(ctx, leaseTTL)
		exec, err := w.workers[order%workerCount].client.GetExecution(reading, id)
		cancel()
		if err == nil && exec.Status.IsTerminal() {
			w.unfinished.Delete(id)
			return
		}
		time.Sleep(leaseTTL / 60)
	}
}

func (w *workload) violations(state databaseState) []string {
	var found []string
	complain := func(format string, args ...any) { found = append(found, fmt.Sprintf(format, args...)) }
	for order := 1; order <= int(w.placed.Load()); order++ {
		id := orderID(order)
		exec, exists := state.executions[id]
		if !exists {
			complain("%s does not exist", id)
			continue
		}
		if want := fmt.Sprintf(`"%d approved by alice"`, order); exec.Status != storage.StatusCompleted || string(exec.Output) != want {
			complain("%s is %s with output %s and error %q", id, exec.Status, exec.Output, exec.Error)
		}
		for step, runs := range expectedRuns {
			if effect := w.ledger.get(id + "/" + step); effect.started != runs || effect.finished != runs {
				complain("%s/%s started %d times and finished %d times, expected %d", id, step, effect.started, effect.finished, runs)
			}
		}
	}
	if len(state.executions) != int(w.placed.Load()) {
		complain("%d orders were placed but %d executions exist", w.placed.Load(), len(state.executions))
	}
	w.unfinished.Range(func(id, _ any) bool {
		complain("%s never finished for its caller", id)
		return true
	})
	slices.Sort(found)
	return found
}

func (w *workload) awaitProgressOfEveryWorker(since time.Time) time.Duration {
	w.t.Helper()
	deadline := time.Now().Add(orderDeadline)
	for time.Now().Before(deadline) {
		first := map[string]time.Time{}
		for _, ack := range w.acknowledged.sentBetween(since, time.Now()) {
			if _, seen := first[ack.worker]; !seen && ack.operation == "commit" {
				first[ack.worker] = ack.receivedAt
			}
		}
		if len(first) == workerCount {
			var last time.Time
			for _, at := range first {
				if at.After(last) {
					last = at
				}
			}
			return last.Sub(since)
		}
		time.Sleep(20 * time.Millisecond)
	}
	w.t.Fatalf("not every worker committed again within %s", orderDeadline)
	return 0
}
