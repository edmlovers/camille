package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/edmlovers/camille/internal/postgrestest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

type operation struct {
	name string
	run  func(store storage.Store) (any, error)
}

type operationSource struct {
	random *rand.Rand
	clock  *storagetest.ManualClock
	model  storage.Store
	recent []storage.CommitTurnRequest
	issued int
}

func pick[T any](random *rand.Rand, values ...T) T {
	return values[random.IntN(len(values))]
}

func (s *operationSource) executionID() string {
	return fmt.Sprintf("exec-%d", s.random.IntN(6))
}

func (s *operationSource) leasedExecutionID() string {
	running, _ := s.model.ListExecutions(context.Background(), storage.ListExecutionsFilter{Status: storage.StatusRunning})
	if len(running) == 0 || s.random.IntN(8) == 0 {
		return s.executionID()
	}
	return running[s.random.IntN(len(running))].ID
}

func (s *operationSource) optionalTime() *time.Time {
	if s.random.IntN(2) == 0 {
		return nil
	}
	instant := s.clock.Now().Add(time.Duration(s.random.IntN(8)-2) * time.Second)
	return &instant
}

func (s *operationSource) optionalBytes() []byte {
	return pick(s.random, nil, []byte{}, []byte{0x00, 0xff}, []byte("payload"))
}

func (s *operationSource) commitRequest() storage.CommitTurnRequest {
	if len(s.recent) > 0 && s.random.IntN(5) == 0 {
		return s.recent[s.random.IntN(len(s.recent))]
	}
	ctx := context.Background()
	id := s.leasedExecutionID()
	exec, _ := s.model.GetExecution(ctx, id)
	journal, _ := s.model.LoadJournal(ctx, id)
	s.issued++
	req := storage.CommitTurnRequest{
		ExecutionID: id, CommitID: fmt.Sprintf("commit-%d", s.issued), LeaseToken: exec.LeaseToken, ExpectedVersion: exec.Version,
		NewStatus: pick(s.random, storage.StatusRunning, storage.StatusRunning, storage.StatusPending, storage.StatusWaiting, storage.StatusWaiting,
			storage.StatusCompleted, storage.StatusFailed, storage.StatusCanceled),
		LeaseTTL: 3 * time.Second, WakeupAt: s.optionalTime(), Output: s.optionalBytes(), Error: pick(s.random, "", "boom"),
	}
	req.KeepLease = req.NewStatus == storage.StatusRunning
	if req.NewStatus == storage.StatusWaiting {
		req.WaitingSignal = pick(s.random, "", "go", "stop")
	}
	for i := range s.random.IntN(3) {
		req.Events = append(req.Events, storage.JournalEvent{
			Seq: int64(len(journal) + i + 1), Type: pick(s.random, storage.EventStepCompleted, storage.EventStepStarted, storage.EventStepOutcomeUnknown, storage.EventStepResultLost), StepKey: "step", Attempt: i,
			Payload: s.optionalBytes(), Error: pick(s.random, "", "declined"), WakeupAt: s.optionalTime(),
		})
	}
	req.CountAttempt = req.NewStatus == storage.StatusPending && len(req.Events) == 0 && s.random.IntN(2) == 0
	if s.random.IntN(4) == 0 {
		req.ConsumeSignal = &storage.SignalConsumption{ID: s.signalID(), Seq: int64(len(journal) + 1)}
	}
	switch s.random.IntN(12) {
	case 0:
		req.LeaseToken--
	case 1:
		req.ExpectedVersion--
	case 2:
		req.CommitID = ""
	case 3:
		if len(req.Events) > 0 {
			req.Events[len(req.Events)-1].Seq++
		}
	}
	s.recent = append(s.recent, req)
	return req
}

func (s *operationSource) signalID() string {
	return fmt.Sprintf("signal-%d", s.random.IntN(5))
}

func (s *operationSource) next() operation {
	ctx := context.Background()
	id := s.executionID()
	queue := pick(s.random, "", storage.DefaultQueue, "other")
	switch s.random.IntN(20) {
	case 0, 1:
		exec := storage.Execution{
			ID: id, Queue: queue, WorkflowName: pick(s.random, "a", "b", ""), MaxAttempts: s.random.IntN(4), WakeupAt: s.optionalTime(),
			CancelRequested: s.random.IntN(8) == 0, CreatedAt: baseTime.Add(time.Duration(s.random.IntN(3)) * time.Second),
		}
		return operation{fmt.Sprintf("CreateExecution(%+v)", exec), func(store storage.Store) (any, error) {
			stored, created, err := store.CreateExecution(ctx, exec)
			return []any{stored, created}, err
		}}
	case 2, 3, 4:
		names := pick(s.random, nil, []string{}, []string{"a"}, []string{"b", "a"}, []string{"a", "b", ""}, []string{""}, []string{"a", "a"})
		limit := s.random.IntN(6) - 1
		return operation{fmt.Sprintf("ClaimExecutions(%q, %q, %d)", queue, names, limit), func(store storage.Store) (any, error) {
			return store.ClaimExecutions(ctx, "worker", queue, names, 3*time.Second, limit)
		}}
	case 5:
		limit := s.random.IntN(5) - 1
		return operation{fmt.Sprintf("RecoverExpired(%q, %d)", queue, limit), func(store storage.Store) (any, error) {
			return store.RecoverExpired(ctx, queue, limit)
		}}
	case 6:
		id := s.leasedExecutionID()
		exec, _ := s.model.GetExecution(ctx, id)
		token := exec.LeaseToken - int64(s.random.IntN(4)/3)
		return operation{fmt.Sprintf("RenewLease(%s, %d)", id, token), func(store storage.Store) (any, error) {
			return nil, store.RenewLease(ctx, id, token, 2*time.Second)
		}}
	case 7, 8, 9, 10, 11:
		req := s.commitRequest()
		return operation{fmt.Sprintf("CommitTurn(%+v)", req), func(store storage.Store) (any, error) {
			return store.CommitTurn(ctx, req)
		}}
	case 12, 13:
		sig := storage.Signal{ID: s.signalID(), Name: pick(s.random, "go", "go", "stop", ""), Payload: s.optionalBytes(), ConsumedSeq: int64(s.random.IntN(2))}
		return operation{fmt.Sprintf("DeliverSignal(%s, %+v)", id, sig), func(store storage.Store) (any, error) {
			return nil, store.DeliverSignal(ctx, id, sig)
		}}
	case 14:
		return operation{fmt.Sprintf("CancelExecution(%s)", id), func(store storage.Store) (any, error) {
			return nil, store.CancelExecution(ctx, id)
		}}
	default:
		retry := storage.RetryRequest{ID: pick(s.random, "", "r1", "r2", "r3", "r4", "r5", "r6"), ConfirmedStart: int64(s.random.IntN(4))}
		if s.random.IntN(4) > 0 {
			id, retry = s.resolution(retry.ID)
		}
		return operation{fmt.Sprintf("RetryExecution(%s, %+v, resolution %+v)", id, retry, retry.Resolution), func(store storage.Store) (any, error) {
			return nil, store.RetryExecution(ctx, id, retry)
		}}
	}
}

func (s *operationSource) resolution(retryID string) (execID string, resolution storage.RetryRequest) {
	ctx := context.Background()
	open := &storage.ResolutionRejectedError{ExecutionID: s.executionID(), StartSeq: 1}
	executions, _ := s.model.ListExecutions(ctx, storage.ListExecutionsFilter{})
	for _, exec := range executions {
		journal, _ := s.model.LoadJournal(ctx, exec.ID)
		_, _, err := storage.RetryRequest{Resolution: &storage.StepResolution{}}.Resolve(exec.ID, exec.Status, journal, s.clock.Now())
		if errors.As(err, &open) && s.random.IntN(2) == 0 {
			break
		}
	}
	s.issued++
	return open.ExecutionID, storage.RetryRequest{ID: pick(s.random, retryID, fmt.Sprintf("resolve-%d", s.issued)), Resolution: &storage.StepResolution{
		Start: pick(s.random, open.StartSeq, open.StartSeq, open.StartSeq+1), Replaces: pick(s.random, open.ResolvedSeq, open.ResolvedSeq, 0),
		Result: s.optionalBytes(), Note: pick(s.random, "", "ticket"),
	}}
}

func errorClasses(err error) []any {
	var unconfirmed *storage.RepeatNotConfirmedError
	errors.As(err, &unconfirmed)
	var unresolved *storage.ResolutionRejectedError
	errors.As(err, &unresolved)
	return []any{
		unconfirmed, unresolved,
		err == nil, errors.Is(err, storage.ErrNotFound), errors.Is(err, storage.ErrStaleLease), errors.Is(err, storage.ErrExecutionCanceled),
		errors.Is(err, storage.ErrExecutionFinished), errors.Is(err, storage.ErrPermanent), errors.Is(err, storage.ErrInvalidTransition),
	}
}

func snapshot(t *testing.T, store storage.Store) []any {
	t.Helper()
	ctx := context.Background()
	executions, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	state := []any{len(executions)}
	for _, exec := range executions {
		journal, err := store.LoadJournal(ctx, exec.ID)
		if err != nil {
			t.Fatal(err)
		}
		state = append(state, exec, journal)
		for _, name := range []string{"", "go", "stop"} {
			signals, err := store.ListUnconsumedSignals(ctx, exec.ID, name)
			if err != nil {
				t.Fatal(err)
			}
			state = append(state, signals)
		}
	}
	for _, queue := range []string{"", "other"} {
		for _, limit := range []int{0, 100} {
			backlogs, err := store.MeasureBacklog(ctx, queue, limit)
			if err != nil {
				t.Fatal(err)
			}
			state = append(state, backlogs)
		}
	}
	return state
}

func TestRandomOperationsMatchMemory(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			clock := storagetest.NewManualClock(baseTime)
			reference := memory.New(clock)
			store := postgrestest.NewStore(t, clock)
			source := &operationSource{random: rand.New(rand.NewPCG(seed, 0)), clock: clock, model: reference}
			for step := range 300 {
				clock.Advance(time.Duration(source.random.IntN(1500)) * time.Millisecond)
				op := source.next()
				want, wantErr := op.run(reference)
				got, gotErr := op.run(store)
				if !reflect.DeepEqual(errorClasses(gotErr), errorClasses(wantErr)) || !reflect.DeepEqual(got, want) {
					t.Fatalf("step %d: %s\npostgres: %+v err=%v\n  memory: %+v err=%v", step, op.name, got, gotErr, want, wantErr)
				}
				if got, want := snapshot(t, store), snapshot(t, reference); !reflect.DeepEqual(got, want) {
					t.Fatalf("step %d: state differs after %s\npostgres: %+v\n  memory: %+v", step, op.name, got, want)
				}
			}
		})
	}
}
