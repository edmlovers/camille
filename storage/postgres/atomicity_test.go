package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
)

func rejectAtCommit(t *testing.T, pool *pgxpool.Pool, table string) {
	t.Helper()
	mustExec(t, pool, `CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = 'XX000'; END $$`)
	mustExec(t, pool, `CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT OR UPDATE ON `+table+`
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()`)
}

func rejectSecondEvent(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `ALTER TABLE camille_journal_events ADD CONSTRAINT reject_second CHECK (seq <> 2)`)
}

func expectOneSignal(t *testing.T, store storage.Store, execID string, want string) {
	t.Helper()
	signals, err := store.ListUnconsumedSignals(context.Background(), execID, "")
	if err != nil || len(signals) != 1 || signals[0].ID != want {
		t.Fatalf("expected only signal %s, got %+v err=%v", want, signals, err)
	}
}

func consumeAndPark(held storage.Execution) storage.CommitTurnRequest {
	request := waitForSignal(held, "commit", "go")
	request.Events = []storage.JournalEvent{{Seq: 1, Type: storage.EventSignalReceived}, {Seq: 2, Type: storage.EventWaitSignal}}
	request.ConsumeSignal = &storage.SignalConsumption{ID: "s1", Seq: 1}
	return request
}

func TestFailedCommitLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, inject := range map[string]func(t *testing.T, pool *pgxpool.Pool){
		"first event":  func(t *testing.T, pool *pgxpool.Pool) { rejectWrites(t, pool, "camille_journal_events", "XX000") },
		"second event": rejectSecondEvent,
		"consumption":  func(t *testing.T, pool *pgxpool.Pool) { rejectWrites(t, pool, "camille_signals", "XX000") },
		"execution":    func(t *testing.T, pool *pgxpool.Pool) { rejectWrites(t, pool, "camille_executions", "XX000") },
		"commit":       func(t *testing.T, pool *pgxpool.Pool) { rejectAtCommit(t, pool, "camille_executions") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pool := postgrestest.NewPool(t)
			store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
			mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
			held := mustClaimOne(t, store)
			if err := store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go"}); err != nil {
				t.Fatal(err)
			}
			inject(t, pool)
			if result, err := store.CommitTurn(ctx, consumeAndPark(held)); err == nil || result != (storage.CommitTurnResult{}) {
				t.Fatalf("expected the commit to fail without a result, got %+v err=%v", result, err)
			}
			expectExecution(t, mustGet(t, store, "exec"), held)
			expectJournal(t, store, "exec")
			expectOneSignal(t, store, "exec", "s1")
		})
	}
}

func TestFailedWakeupDoesNotAcceptTheSignal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := postgrestest.NewPool(t)
	store := postgrestest.NewStoreOn(t, pool, fixedClock(baseTime))
	mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
	if _, err := store.CommitTurn(ctx, waitForSignal(mustClaimOne(t, store), "park", "go")); err != nil {
		t.Fatal(err)
	}
	rejectWrites(t, pool, "camille_executions", "XX000")
	signal := storage.Signal{ID: "s1", Name: "go"}
	expectTransient(t, store.DeliverSignal(ctx, "exec", signal))

	mustExec(t, pool, "DROP TRIGGER reject_write ON camille_executions")
	if err := store.DeliverSignal(ctx, "exec", signal); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, store, "exec"); got.Status != storage.StatusPending {
		t.Fatalf("expected the resent signal to wake the execution, got %s", got.Status)
	}
	expectOneSignal(t, store, "exec", "s1")
}

var errConnectionLost = errors.New("connection lost")

type commitFault struct {
	armed        atomic.Bool
	triggered    atomic.Bool
	reachesStore bool
}

type faultyConn struct {
	net.Conn
	fault       *commitFault
	interrupted *atomic.Bool
}

func (c faultyConn) Write(message []byte) (int, error) {
	if !bytes.Equal(message, []byte("Q\x00\x00\x00\x0bcommit\x00")) || !c.fault.armed.CompareAndSwap(true, false) {
		return c.Conn.Write(message)
	}
	c.fault.triggered.Store(true)
	c.interrupted.Store(true)
	if c.fault.reachesStore {
		return c.Conn.Write(message)
	}
	_ = c.Conn.Close()
	return 0, errConnectionLost
}

func (c faultyConn) Read(buffer []byte) (int, error) {
	n, err := c.Conn.Read(buffer)
	if c.interrupted.Load() {
		_ = c.Conn.Close()
		return 0, errConnectionLost
	}
	return n, err
}

func (f *commitFault) intercept(config *pgxpool.Config) {
	config.ConnConfig.TLSConfig = nil
	config.ConnConfig.Fallbacks = nil
	dial := config.ConnConfig.DialFunc
	config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return faultyConn{conn, f, new(atomic.Bool)}, nil
	}
}

func openPoolLike(t *testing.T, base *pgxpool.Pool, configure func(config *pgxpool.Config)) *pgxpool.Pool {
	t.Helper()
	config := base.Config()
	configure(config)
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestResendAfterConnectionLostDuringCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		applied bool
		request func(held storage.Execution) storage.CommitTurnRequest
	}{
		"applied, lease kept": {true, func(held storage.Execution) storage.CommitTurnRequest {
			return checkpoint(held, "commit", storage.JournalEvent{Seq: 1, Type: storage.EventStepCompleted}, storage.JournalEvent{Seq: 2, Type: storage.EventStepCompleted})
		}},
		"applied, lease released": {true, consumeAndPark},
		"not applied":             {false, consumeAndPark},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fault := &commitFault{reachesStore: tc.applied}
			observing := postgrestest.NewPool(t)
			observer := postgrestest.NewStoreOn(t, observing, fixedClock(baseTime))
			store := postgrestest.NewStoreOn(t, openPoolLike(t, observing, fault.intercept), fixedClock(baseTime))
			mustCreate(t, store, storage.Execution{ID: "exec", WorkflowName: "wf"})
			held := mustClaimOne(t, store)
			if err := store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s1", Name: "go"}); err != nil {
				t.Fatal(err)
			}

			fault.armed.Store(true)
			request := tc.request(held)
			_, err := store.CommitTurn(ctx, request)
			expectTransient(t, err)
			if !fault.triggered.Load() {
				t.Fatalf("expected the COMMIT to be interrupted, got %v", err)
			}
			afterLoss := mustGet(t, observer, "exec")
			if applied := afterLoss.LastCommitID == request.CommitID; applied != tc.applied {
				t.Fatalf("expected applied=%t, got %+v", tc.applied, afterLoss)
			}

			result, err := store.CommitTurn(ctx, request)
			if err != nil || result.NewVersion != held.Version+1 || (result.LeaseExpiresAt != nil) != request.KeepLease {
				t.Fatalf("expected the resend to succeed, got %+v err=%v", result, err)
			}
			got := mustGet(t, observer, "exec")
			if got.Version != held.Version+1 {
				t.Fatalf("expected the commit to apply once, got version %d after %d", got.Version, held.Version)
			}
			if journal, err := observer.LoadJournal(ctx, "exec"); err != nil || len(journal) != len(request.Events) {
				t.Fatalf("expected %d journal events, got %d err=%v", len(request.Events), len(journal), err)
			}
		})
	}
}
