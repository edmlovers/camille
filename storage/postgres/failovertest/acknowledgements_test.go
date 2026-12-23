package failovertest

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/edmlovers/camille/storage"
)

type acknowledgement struct {
	operation   string
	worker      string
	executionID string
	sentAt      time.Time
	receivedAt  time.Time

	version    int64
	leaseToken int64
	outcome    storage.ExecutionStatus
	events     []storage.JournalEvent
	input      []byte
	output     []byte
	signal     *storage.Signal
}

type acknowledgements struct {
	mu   sync.Mutex
	list []acknowledgement
}

func (a *acknowledgements) add(ack acknowledgement) {
	ack.receivedAt = time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.list = append(a.list, ack)
}

func (a *acknowledgements) snapshot() []acknowledgement {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.list[:len(a.list):len(a.list)]
}

func (a *acknowledgements) sentBetween(from, to time.Time) []acknowledgement {
	var found []acknowledgement
	for _, ack := range a.snapshot() {
		if ack.sentAt.After(from) && ack.receivedAt.Before(to) {
			found = append(found, ack)
		}
	}
	return found
}

func countEvents(acks []acknowledgement) int {
	events := 0
	for _, ack := range acks {
		events += len(ack.events)
	}
	return events
}

type recordingStore struct {
	storage.Store
	worker       string
	acknowledged *acknowledgements
}

func (s recordingStore) CreateExecution(ctx context.Context, exec storage.Execution) (storage.Execution, bool, error) {
	sentAt := time.Now()
	stored, created, err := s.Store.CreateExecution(ctx, exec)
	if err == nil {
		s.acknowledged.add(acknowledgement{operation: "create", worker: s.worker, executionID: stored.ID, sentAt: sentAt,
			version: stored.Version, leaseToken: stored.LeaseToken, input: exec.Input})
	}
	return stored, created, err
}

func (s recordingStore) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	sentAt := time.Now()
	claimed, err := s.Store.ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
	if err == nil {
		for _, claim := range claimed {
			s.acknowledged.add(acknowledgement{operation: "claim", worker: s.worker, executionID: claim.Execution.ID, sentAt: sentAt,
				version: claim.Execution.Version, leaseToken: claim.Execution.LeaseToken})
		}
	}
	return claimed, err
}

func (s recordingStore) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	sentAt := time.Now()
	result, err := s.Store.CommitTurn(ctx, req)
	if err == nil {
		s.acknowledged.add(acknowledgement{operation: "commit", worker: s.worker, executionID: req.ExecutionID, sentAt: sentAt,
			version: result.NewVersion, leaseToken: req.LeaseToken, outcome: result.Status, events: req.Events, output: req.Output})
	}
	return result, err
}

func (s recordingStore) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	sentAt := time.Now()
	err := s.Store.DeliverSignal(ctx, execID, sig)
	if err == nil {
		s.acknowledged.add(acknowledgement{operation: "signal", worker: s.worker, executionID: execID, sentAt: sentAt, signal: &sig})
	}
	return err
}

type journalKey struct {
	executionID string
	seq         int64
}

type databaseState struct {
	executions map[string]storage.Execution
	events     map[journalKey]storage.JournalEvent
	signals    map[string]storage.Signal
}

func readDatabase(t *testing.T, conn *pgx.Conn) databaseState {
	t.Helper()
	ctx := context.Background()
	state := databaseState{
		executions: map[string]storage.Execution{},
		events:     map[journalKey]storage.JournalEvent{},
		signals:    map[string]storage.Signal{},
	}
	var exec storage.Execution
	rows, _ := conn.Query(ctx, "SELECT id, status, version, lease_token, input, output, error FROM camille_executions")
	if _, err := pgx.ForEachRow(rows, []any{&exec.ID, &exec.Status, &exec.Version, &exec.LeaseToken, &exec.Input, &exec.Output, &exec.Error}, func() error {
		state.executions[exec.ID] = exec
		exec = storage.Execution{}
		return nil
	}); err != nil {
		t.Fatalf("read executions: %v", err)
	}
	var ev storage.JournalEvent
	rows, _ = conn.Query(ctx, "SELECT execution_id, seq, type, step_key, attempt, payload, error, wakeup_at FROM camille_journal_events")
	if _, err := pgx.ForEachRow(rows, []any{&ev.ExecutionID, &ev.Seq, &ev.Type, &ev.StepKey, &ev.Attempt, &ev.Payload, &ev.Error, &ev.WakeupAt}, func() error {
		state.events[journalKey{ev.ExecutionID, ev.Seq}] = ev
		ev = storage.JournalEvent{}
		return nil
	}); err != nil {
		t.Fatalf("read journal: %v", err)
	}
	var sig storage.Signal
	rows, _ = conn.Query(ctx, "SELECT execution_id, id, name, payload FROM camille_signals")
	if _, err := pgx.ForEachRow(rows, []any{&sig.ExecutionID, &sig.ID, &sig.Name, &sig.Payload}, func() error {
		state.signals[sig.ExecutionID+"/"+sig.ID] = sig
		sig = storage.Signal{}
		return nil
	}); err != nil {
		t.Fatalf("read signals: %v", err)
	}
	return state
}

type losses struct {
	events      []string
	regressions []string
	others      []string
}

func (l losses) total() int { return len(l.events) + len(l.regressions) + len(l.others) }

func (l losses) summary() string {
	return fmt.Sprintf("%d Journal Events lost or changed, %d Versions or Fencing Tokens moved backwards, %d executions, outcomes or signals lost",
		len(l.events), len(l.regressions), len(l.others))
}

func (l losses) examples() []string {
	var examples []string
	for _, group := range [][]string{l.events, l.regressions, l.others} {
		examples = append(examples, group[:min(3, len(group))]...)
	}
	return examples
}

func sameEvent(want, got storage.JournalEvent) bool {
	sameWakeup := (want.WakeupAt == nil) == (got.WakeupAt == nil) &&
		(want.WakeupAt == nil || want.WakeupAt.Truncate(time.Microsecond).Equal(*got.WakeupAt))
	return want.Type == got.Type && want.StepKey == got.StepKey && want.Attempt == got.Attempt &&
		bytes.Equal(want.Payload, got.Payload) && want.Error == got.Error && sameWakeup
}

func (s databaseState) lossesOf(acks []acknowledgement) losses {
	var lost losses
	highest := map[string]acknowledgement{}
	for _, ack := range acks {
		for _, want := range ack.events {
			got, found := s.events[journalKey{ack.executionID, want.Seq}]
			if !found {
				lost.events = append(lost.events, fmt.Sprintf("%s event %d (%s %s) is missing", ack.executionID, want.Seq, want.Type, want.StepKey))
			} else if !sameEvent(want, got) {
				lost.events = append(lost.events, fmt.Sprintf("%s event %d changed from %+v to %+v", ack.executionID, want.Seq, want, got))
			}
		}
		if ack.signal != nil {
			got, found := s.signals[ack.executionID+"/"+ack.signal.ID]
			if !found || got.Name != ack.signal.Name || !bytes.Equal(got.Payload, ack.signal.Payload) {
				lost.others = append(lost.others, fmt.Sprintf("signal %s of %s is missing or changed", ack.signal.ID, ack.executionID))
			}
		}
		exec, found := s.executions[ack.executionID]
		if !found {
			lost.others = append(lost.others, fmt.Sprintf("execution %s is missing after an acknowledged %s", ack.executionID, ack.operation))
			continue
		}
		if ack.operation == "create" && !bytes.Equal(exec.Input, ack.input) {
			lost.others = append(lost.others, fmt.Sprintf("execution %s changed its input", ack.executionID))
		}
		if ack.outcome.IsTerminal() && (exec.Status != ack.outcome || !bytes.Equal(exec.Output, ack.output)) {
			lost.others = append(lost.others, fmt.Sprintf("execution %s was acknowledged as %s but is %s", ack.executionID, ack.outcome, exec.Status))
		}
		best := highest[ack.executionID]
		best.version, best.leaseToken = max(best.version, ack.version), max(best.leaseToken, ack.leaseToken)
		highest[ack.executionID] = best
	}
	for id, best := range highest {
		exec, found := s.executions[id]
		if found && (exec.Version < best.version || exec.LeaseToken < best.leaseToken) {
			lost.regressions = append(lost.regressions, fmt.Sprintf("%s moved from version %d, token %d back to version %d, token %d",
				id, best.version, best.leaseToken, exec.Version, exec.LeaseToken))
		}
	}
	return lost
}
