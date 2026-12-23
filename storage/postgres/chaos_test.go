package postgres_test

import (
	"context"
	"crypto/rand"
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

	"github.com/edmlovers/camille/durabletest/chaostest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
	"github.com/edmlovers/camille/storage/storagetest"
)

const (
	chaosLeaseTTL      = 2 * time.Second
	chaosDeadline      = 2 * time.Minute
	maxConcurrentChaos = 6
	maxWorkerConns     = 3
)

var chaosSlots = make(chan struct{}, maxConcurrentChaos)

func runChaosInParallel(t *testing.T) {
	t.Helper()
	t.Parallel()
	chaosSlots <- struct{}{}
	t.Cleanup(func() { <-chaosSlots })
}

func TestChaosOnPostgresStore(t *testing.T) {
	t.Parallel()
	chaostest.Run(t, chaostest.Backend{
		LeaseTTL:            chaosLeaseTTL,
		ProcessingAllowance: 5 * chaosLeaseTTL,
		Isolate: func(t *testing.T, scenario func(t *testing.T)) {
			runChaosInParallel(t)
			scenario(t)
		},
		Open: func(t *testing.T) chaostest.Connect {
			auditor := postgrestest.NewPool(t)
			postgrestest.NewStoreOn(t, auditor, storage.RealClock{})
			t.Cleanup(func() { expectConsistentDatabase(t, auditor) })
			return func(clock storage.Clock) storage.Store {
				return postgres.New(openPoolLike(t, auditor, limitConnections), postgres.WithClock(clock))
			}
		},
	})
}

func limitConnections(config *pgxpool.Config) {
	config.MaxConns = maxWorkerConns
}

func expectConsistentDatabase(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if t.Failed() {
		for _, state := range queryStrings(t, pool, `
			SELECT concat_ws(' ', id, status, 'token', lease_token, 'attempt', attempt, 'owner', lease_owner,
				'expires', lease_expires_at, 'wakeup', wakeup_at, 'signal', waiting_signal, 'unconsumed',
				(SELECT count(*) FROM camille_signals s WHERE s.execution_id = e.id AND consumed_seq = 0), 'updated', updated_at, error)
			FROM camille_executions e`) {
			t.Log(state)
		}
	}
	for violation, sql := range map[string]string{
		"journal sequences with gaps": `
			SELECT execution_id FROM camille_journal_events
			GROUP BY execution_id HAVING min(seq) <> 1 OR max(seq) <> count(*)`,
		"step outcomes recorded more than once": `
			SELECT execution_id || '/' || step_key FROM (
				SELECT execution_id, step_key, type,
					count(*) FILTER (WHERE type = 'execution_retried') OVER (PARTITION BY execution_id ORDER BY seq) AS retries
				FROM camille_journal_events) AS numbered
			WHERE type IN ('step_completed', 'step_failed', 'step_outcome_unknown', 'step_result_too_large')
			GROUP BY execution_id, step_key, retries HAVING count(*) > 1`,
		"at-most-once attempts started more than once": `
			SELECT s.execution_id || '/' || s.step_key || '/' || s.attempt FROM camille_journal_events s
			JOIN camille_journal_events earlier ON earlier.execution_id = s.execution_id AND earlier.step_key = s.step_key
				AND earlier.type = 'step_started' AND earlier.attempt = s.attempt AND earlier.seq < s.seq
			WHERE s.type = 'step_started' AND NOT EXISTS (
				SELECT 1 FROM camille_journal_events r
				WHERE r.execution_id = s.execution_id AND r.type = 'execution_retried' AND r.seq BETWEEN earlier.seq AND s.seq)`,
		"received signals not backed by exactly one consumed signal": `
			SELECT j.execution_id || '/' || j.seq FROM camille_journal_events j
			WHERE j.type = 'signal_received' AND 1 <> (
				SELECT count(*) FROM camille_signals s
				WHERE s.execution_id = j.execution_id AND s.consumed_seq = j.seq
					AND s.name = j.step_key AND s.payload IS NOT DISTINCT FROM j.payload)`,
		"consumed signals missing from the journal": `
			SELECT s.execution_id || '/' || s.id FROM camille_signals s
			WHERE s.consumed_seq <> 0 AND NOT EXISTS (
				SELECT 1 FROM camille_journal_events j
				WHERE j.execution_id = s.execution_id AND j.seq = s.consumed_seq AND j.type = 'signal_received')`,
		"signals consumed out of order": `
			SELECT execution_id || '/' || id FROM (
				SELECT execution_id, id, consumed_seq,
					lag(consumed_seq) OVER (PARTITION BY execution_id, name ORDER BY seq) AS previous
				FROM camille_signals) AS ordered
			WHERE consumed_seq <> 0 AND (previous = 0 OR previous >= consumed_seq)`,
		"leases held by executions that are not running": `
			SELECT id FROM camille_executions
			WHERE status <> 'running' AND (lease_owner <> '' OR lease_expires_at IS NOT NULL)`,
	} {
		if found := queryStrings(t, pool, sql); len(found) > 0 {
			t.Errorf("%s: %v", violation, found)
		}
	}
}

func awaitCondition(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.Now().Add(chaosDeadline)
	for !reached() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startChaosWorker(t *testing.T, name string, store storage.Store, register func(*engine.Engine)) (client *sdk.Client, shutdown func()) {
	t.Helper()
	eng := engine.NewEmbedded(store, engine.Config{
		WorkerID:            name,
		LeaseTTL:            chaosLeaseTTL,
		PollInterval:        chaosLeaseTTL / 40,
		MaxConcurrency:      4,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		ShutdownGracePeriod: 5 * chaosLeaseTTL,
	})
	register(eng)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if err := eng.Run(ctx); err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	shutdown = func() {
		cancel()
		<-stopped
	}
	t.Cleanup(shutdown)
	return sdk.NewClientFromEngine(eng), shutdown
}

func applicationName(name string) func(*pgxpool.Config) {
	return func(config *pgxpool.Config) {
		config.ConnConfig.RuntimeParams["application_name"] = name
	}
}

type termination struct {
	pid           int32
	inTransaction bool
}

func terminateConnections(ctx context.Context, observer *pgxpool.Pool, application string, condition string, limit int) ([]termination, error) {
	rows, err := observer.Query(ctx, `
		SELECT pid, in_transaction FROM (
			SELECT pid, xact_start IS NOT NULL AS in_transaction FROM pg_stat_activity
			WHERE application_name = $1 AND `+condition+`
			ORDER BY xact_start IS NOT NULL DESC, random() LIMIT $2
		) AS victims WHERE pg_terminate_backend(pid)`, application, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var terminated []termination
	for rows.Next() {
		var victim termination
		if err := rows.Scan(&victim.pid, &victim.inTransaction); err != nil {
			return nil, err
		}
		terminated = append(terminated, victim)
	}
	return terminated, rows.Err()
}

func TestConnectionTerminatedDuringCommitRepeatsNothing(t *testing.T) {
	t.Parallel()
	const hangsPerCommit = 2
	for name, tc := range map[string]struct {
		timing  string
		hanging string
	}{
		"before COMMIT": {timing: "INITIALLY IMMEDIATE", hanging: "wait_event = 'PgSleep' AND query LIKE '%UPDATE camille_executions%'"},
		"inside COMMIT": {timing: "INITIALLY DEFERRED", hanging: "wait_event = 'PgSleep' AND query = 'commit'"},
	} {
		t.Run(name, func(t *testing.T) {
			runChaosInParallel(t)
			ctx := context.Background()
			observer := postgrestest.NewPool(t)
			recorded := postgrestest.NewStoreOn(t, observer, storage.RealClock{})
			mustExec(t, observer, "CREATE SEQUENCE commit_tries")
			mustExec(t, observer, fmt.Sprintf(`CREATE FUNCTION hang_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					IF nextval('commit_tries') %% %d <> 0 THEN PERFORM pg_sleep(600); END IF;
					RETURN NULL;
				END $$`, hangsPerCommit+1))
			mustExec(t, observer, `CREATE CONSTRAINT TRIGGER hang_commit AFTER UPDATE ON camille_executions
				DEFERRABLE `+tc.timing+` FOR EACH ROW
				WHEN (NEW.last_commit_id IS DISTINCT FROM OLD.last_commit_id) EXECUTE FUNCTION hang_commit()`)

			var charges, receipts atomic.Int32
			count := func(calls *atomic.Int32) func(context.Context) (int32, error) {
				return func(context.Context) (int32, error) { return calls.Add(1), nil }
			}
			wf := sdk.NewWorkflow("terminated", func(ctx *sdk.Context, _ struct{}) (string, error) {
				if _, err := sdk.Step(ctx, "charge", count(&charges)); err != nil {
					return "", err
				}
				approver, err := sdk.WaitForEvent[string](ctx, "approval")
				if err != nil {
					return "", err
				}
				_, err = sdk.Step(ctx, "receipt", count(&receipts))
				return approver, err
			})
			application := "camille-" + rand.Text()
			store := postgres.New(openPoolLike(t, observer, applicationName(application)))
			client, shutdown := startChaosWorker(t, "only", store, func(eng *engine.Engine) { sdk.Register(eng, wf) })
			if _, err := sdk.Start(ctx, client, wf, struct{}{}, sdk.WithExecutionID("exec")); err != nil {
				t.Fatal(err)
			}

			terminated := make(map[int32]bool)
			terminateHangingUntil := func(what string, reached func(storage.Execution) bool) {
				awaitCondition(t, what, func() bool {
					victims, err := terminateConnections(ctx, observer, application, tc.hanging, 10)
					if err != nil {
						t.Fatal(err)
					}
					for _, victim := range victims {
						terminated[victim.pid] = true
					}
					return reached(mustGet(t, recorded, "exec"))
				})
			}
			terminateHangingUntil("the workflow to wait", func(exec storage.Execution) bool { return exec.Status == storage.StatusWaiting })
			if err := sdk.Signal(ctx, client, "exec", "sig", "approval", "alice"); err != nil {
				t.Fatal(err)
			}
			terminateHangingUntil("the workflow to finish", func(exec storage.Execution) bool { return exec.Status.IsTerminal() })
			shutdown()

			exec := mustGet(t, recorded, "exec")
			if exec.Status != storage.StatusCompleted || string(exec.Output) != `"alice"` || exec.LeaseToken != 2 {
				t.Fatalf("expected completion in two turns, got %+v", exec)
			}
			if charges.Load() != 1 || receipts.Load() != 1 {
				t.Fatalf("expected each step to run once, got %d charges and %d receipts", charges.Load(), receipts.Load())
			}
			const commits = 5
			if len(terminated) != commits*hangsPerCommit {
				t.Fatalf("expected %d terminated commits, got %d", commits*hangsPerCommit, len(terminated))
			}
			expectConsistentDatabase(t, observer)
		})
	}
}

func TestResponsesLostAfterCommitRepeatNothing(t *testing.T) {
	runChaosInParallel(t)
	const steps = 20
	observer := postgrestest.NewPool(t)
	recorded := postgrestest.NewStoreOn(t, observer, storage.RealClock{})
	cut := &commitFault{reachesStore: true}
	var calls atomic.Int32
	wf := sdk.NewWorkflow("unanswered", func(ctx *sdk.Context, _ struct{}) (int, error) {
		for i := range steps {
			if _, err := sdk.Step(ctx, fmt.Sprint("step-", i), func(context.Context) (int32, error) {
				cut.armed.Store(true)
				return calls.Add(1), nil
			}); err != nil {
				return 0, err
			}
		}
		return steps, nil
	})
	store := postgres.New(openPoolLike(t, observer, cut.intercept))
	_, shutdown := startChaosWorker(t, "only", store, func(eng *engine.Engine) { sdk.Register(eng, wf) })
	mustCreate(t, recorded, storage.Execution{ID: "exec", WorkflowName: wf.Name(), MaxAttempts: 5})
	awaitCondition(t, "the workflow to finish", func() bool { return mustGet(t, recorded, "exec").Status.IsTerminal() })
	shutdown()

	if exec := mustGet(t, recorded, "exec"); exec.Status != storage.StatusCompleted || exec.LeaseToken != 1 || calls.Load() != steps {
		t.Fatalf("expected each step once under the first lease, got %d calls and %+v", calls.Load(), exec)
	}
	if lost := cut.triggered.Load(); lost < steps/4 {
		t.Fatalf("expected at least %d lost responses, got %d", steps/4, lost)
	}
	expectConsistentDatabase(t, observer)
}

type connectionKiller struct {
	observer    *pgxpool.Pool
	application string
	cuts        []*commitFault

	terminated    atomic.Int32
	inTransaction atomic.Int32
}

func (k *connectionKiller) run(ctx context.Context) error {
	const eventsBetweenRounds = 6
	committedAtLastRound := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(chaosLeaseTTL / 200):
		}
		var committed int
		if err := k.observer.QueryRow(context.Background(), "SELECT count(*) FROM camille_journal_events").Scan(&committed); err != nil {
			return err
		}
		if committed < committedAtLastRound+eventsBetweenRounds {
			continue
		}
		committedAtLastRound = committed
		for _, cut := range k.cuts {
			cut.armed.Store(true)
		}
		victims, err := terminateConnections(context.Background(), k.observer, k.application, "true", 2)
		if err != nil {
			return err
		}
		for _, victim := range victims {
			k.terminated.Add(1)
			if victim.inTransaction {
				k.inTransaction.Add(1)
			}
		}
	}
}

func (k *connectionKiller) hasKilledEnough() bool {
	return k.terminated.Load() >= 40 && k.inTransaction.Load() >= 5 &&
		!slices.ContainsFunc(k.cuts, func(cut *commitFault) bool { return cut.triggered.Load() == 0 })
}

type fleet struct {
	t       *testing.T
	wf      sdk.WorkflowDef[int, string]
	clients []*sdk.Client
	store   *postgres.Store
}

func orderWorkflow(worker string, charge func(execID string) error) sdk.WorkflowDef[int, string] {
	return sdk.NewWorkflow("order", func(ctx *sdk.Context, order int) (string, error) {
		work := func(stepCtx context.Context) (string, error) {
			select {
			case <-time.After(chaosLeaseTTL / 100):
				return worker, nil
			case <-stepCtx.Done():
				return "", stepCtx.Err()
			}
		}
		if _, err := sdk.Step(ctx, "reserve", work); err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (string, error) {
			if err := charge(ctx.ExecutionID()); err != nil {
				return "", err
			}
			return work(stepCtx)
		}, sdk.WithAtMostOnce()); err != nil && !errors.Is(err, sdk.ErrOutcomeUnknown) {
			return "", err
		}
		sdk.Sleep(ctx, chaosLeaseTTL/50)
		if _, err := sdk.Step(ctx, "pack", work); err != nil {
			return "", err
		}
		first, err := sdk.WaitForEvent[string](ctx, "approval")
		if err != nil {
			return "", err
		}
		second, err := sdk.WaitForEvent[string](ctx, "approval")
		if err != nil {
			return "", err
		}
		if _, err := sdk.Step(ctx, "ship", work); err != nil {
			return "", err
		}
		return fmt.Sprintf("%d:%s,%s", order, first, second), nil
	})
}

func (f *fleet) placeOrder(order int) {
	ctx := context.Background()
	execID := fmt.Sprintf("order-%03d", order)
	untilAccepted := func(what string, send func(client *sdk.Client) error) bool {
		deadline := time.Now().Add(chaosDeadline)
		for try := order; ; try++ {
			err := send(f.clients[try%len(f.clients)])
			if err == nil {
				return true
			}
			if time.Now().After(deadline) {
				f.t.Errorf("%s of %s was never accepted: %v", what, execID, err)
				return false
			}
		}
	}
	if !untilAccepted("start", func(client *sdk.Client) error {
		_, err := sdk.Start(ctx, client, f.wf, order, sdk.WithExecutionID(execID))
		return err
	}) {
		return
	}
	for number, name := range []string{"first", "second"} {
		if (order+number)%2 == 0 && !f.awaitParked(execID) {
			return
		}
		if !untilAccepted(name+" signal", func(client *sdk.Client) error {
			return sdk.Signal(ctx, client, execID, name, "approval", name)
		}) {
			return
		}
	}
	deadline := time.Now().Add(chaosDeadline)
	for time.Now().Before(deadline) {
		exec, err := f.store.GetExecution(ctx, execID)
		if err != nil {
			f.t.Errorf("GetExecution(%s): %v", execID, err)
			return
		}
		if exec.Status.IsTerminal() {
			if want := fmt.Sprintf(`"%d:first,second"`, order); exec.Status != storage.StatusCompleted || string(exec.Output) != want {
				f.t.Errorf("%s: expected %s, got %s %s %s", execID, want, exec.Status, exec.Output, exec.Error)
			}
			return
		}
		time.Sleep(chaosLeaseTTL / 100)
	}
	f.t.Errorf("%s never finished", execID)
}

func (f *fleet) awaitParked(execID string) bool {
	deadline := time.Now().Add(chaosDeadline)
	for time.Now().Before(deadline) {
		exec, err := f.store.GetExecution(context.Background(), execID)
		if err != nil {
			f.t.Errorf("GetExecution(%s): %v", execID, err)
			return false
		}
		if exec.WaitingSignal != "" {
			return true
		}
		if exec.Status.IsTerminal() {
			f.t.Errorf("%s became %s before it was signaled: %s", execID, exec.Status, exec.Error)
			return false
		}
		time.Sleep(chaosLeaseTTL / 100)
	}
	f.t.Errorf("%s never waited for a signal", execID)
	return false
}

func TestWorkersOnSeparatePoolsLoseNothing(t *testing.T) {
	t.Parallel()
	mild := storagetest.Chaos{Seed: 21, ErrorRate: 0.05, DropRate: 0.05, DelayRate: 0.1, MaxDelay: chaosLeaseTTL / 40}
	harsh := storagetest.Chaos{Seed: 34, ErrorRate: 0.15, DropRate: 0.1, DelayRate: 0.2, MaxDelay: chaosLeaseTTL / 10}
	for name, tc := range map[string]struct {
		chaos storagetest.Chaos
		kills bool
	}{
		"seeded chaos":                    {chaos: harsh},
		"killed connections":              {kills: true},
		"killed connections during chaos": {chaos: mild, kills: true},
	} {
		t.Run(name, func(t *testing.T) {
			runChaosInParallel(t)
			testFleet(t, tc.chaos, tc.kills)
		})
	}
}

func testFleet(t *testing.T, chaos storagetest.Chaos, kills bool) {
	const (
		workers        = 3
		minimumOrders  = 60
		ordersInFlight = 12
	)
	observer := postgrestest.NewPool(t)
	fleet := &fleet{t: t, wf: orderWorkflow("", nil), store: postgrestest.NewStoreOn(t, observer, storage.RealClock{})}
	mustExec(t, observer, "CREATE TABLE charges (execution_id TEXT NOT NULL)")
	charge := func(execID string) error {
		_, err := observer.Exec(context.Background(), "INSERT INTO charges VALUES ($1)", execID)
		return err
	}
	killer := &connectionKiller{observer: observer, application: "camille-" + rand.Text()}
	var shutdowns []func()
	for i := range workers {
		pool := openPoolLike(t, observer, func(config *pgxpool.Config) {
			limitConnections(config)
			applicationName(killer.application)(config)
			if kills {
				cut := &commitFault{reachesStore: true}
				cut.intercept(config)
				killer.cuts = append(killer.cuts, cut)
			}
		})
		faults := storagetest.NewFaultyStore(postgres.New(pool))
		seeded := chaos
		seeded.Seed += uint64(i) * 1000
		faults.StartChaos(seeded)
		name := fmt.Sprint("worker-", i)
		client, shutdown := startChaosWorker(t, name, faults, func(eng *engine.Engine) { sdk.Register(eng, orderWorkflow(name, charge)) })
		fleet.clients = append(fleet.clients, client)
		shutdowns = append(shutdowns, shutdown)
	}

	killing, stopKilling := context.WithCancel(context.Background())
	defer stopKilling()
	var killers sync.WaitGroup
	if kills {
		killers.Go(func() {
			if err := killer.run(killing); err != nil {
				t.Errorf("terminate connections: %v", err)
			}
		})
	}

	var placing sync.WaitGroup
	inFlight := make(chan struct{}, ordersInFlight)
	orders := 0
	giveUp := time.Now().Add(chaosDeadline)
	for orders < minimumOrders || kills && !killer.hasKilledEnough() {
		if t.Failed() || time.Now().After(giveUp) {
			t.Errorf("stopped after %d orders and %d terminated connections, %d of them in a transaction",
				orders, killer.terminated.Load(), killer.inTransaction.Load())
			break
		}
		inFlight <- struct{}{}
		order := orders
		placing.Go(func() {
			defer func() { <-inFlight }()
			fleet.placeOrder(order)
		})
		orders++
	}
	placing.Wait()
	stopKilling()
	killers.Wait()
	for _, shutdown := range shutdowns {
		shutdown()
	}
	t.Logf("%d orders, %d connections terminated, %d of them in a transaction", orders, killer.terminated.Load(), killer.inTransaction.Load())

	expectConsistentDatabase(t, observer)
	expectStrings(t, queryStrings(t, observer, `
		SELECT id || ' is ' || status || ' ' || error FROM camille_executions WHERE status <> 'completed'`))
	expectStrings(t, queryStrings(t, observer, `
		SELECT execution_id || '/' || id FROM camille_signals WHERE consumed_seq = 0`))
	expectStrings(t, queryStrings(t, observer, `
		SELECT DISTINCT string_agg(replace(type, 'step_outcome_unknown', 'step_completed') || ':' || step_key, ' ' ORDER BY seq) FROM camille_journal_events GROUP BY execution_id`),
		"step_completed:reserve step_started:charge step_completed:charge sleep_scheduled:sleep:40ms sleep_completed:sleep:40ms step_completed:pack "+
			"wait_signal_scheduled:approval signal_received:approval wait_signal_scheduled:approval signal_received:approval step_completed:ship")
	expectStrings(t, queryStrings(t, observer, `
		SELECT execution_id || ' charged twice' FROM charges GROUP BY execution_id HAVING count(*) > 1
		UNION ALL
		SELECT execution_id || ' completed without a charge' FROM camille_journal_events
		WHERE step_key = 'charge' AND type = 'step_completed' AND execution_id NOT IN (SELECT execution_id FROM charges)`))
	expectStrings(t, queryStrings(t, observer, `
		SELECT 'executions ' || count(*) FROM camille_executions
		UNION ALL SELECT 'journals ' || count(DISTINCT execution_id) FROM camille_journal_events
		UNION ALL SELECT 'signals ' || count(*) FROM camille_signals`),
		fmt.Sprint("executions ", orders), fmt.Sprint("journals ", orders), fmt.Sprint("signals ", 2*orders))
	if active := queryStrings(t, observer, `
		SELECT DISTINCT convert_from(payload, 'UTF8') FROM camille_journal_events WHERE type = 'step_completed'`); len(active) < 2 {
		t.Errorf("expected at least two workers to record steps, got %v", active)
	}
}
