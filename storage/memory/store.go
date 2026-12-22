package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

type Store struct {
	mu         *sync.Mutex
	clock      storage.Clock
	executions map[string]*storage.Execution
	journals   map[string][]storage.JournalEvent
	signals    map[string][]storage.Signal
	signalIDs  map[string]map[string]struct{}
}

func New(clock storage.Clock) *Store {
	if clock == nil {
		clock = storage.RealClock{}
	}
	return &Store{
		mu:         new(sync.Mutex),
		clock:      clock,
		executions: make(map[string]*storage.Execution),
		journals:   make(map[string][]storage.JournalEvent),
		signals:    make(map[string][]storage.Signal),
		signalIDs:  make(map[string]map[string]struct{}),
	}
}

func (s *Store) WithClock(clock storage.Clock) *Store {
	shared := *s
	shared.clock = clock
	return &shared
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func cloneExecution(e *storage.Execution) storage.Execution {
	cp := *e
	cp.LeaseExpiresAt = cloneTimePtr(e.LeaseExpiresAt)
	cp.WakeupAt = cloneTimePtr(e.WakeupAt)
	cp.Input = cloneBytes(e.Input)
	cp.Output = cloneBytes(e.Output)
	return cp
}

func cloneEvent(ev storage.JournalEvent) storage.JournalEvent {
	cp := ev
	cp.Payload = cloneBytes(ev.Payload)
	cp.WakeupAt = cloneTimePtr(ev.WakeupAt)
	return cp
}

func cloneSignal(s storage.Signal) storage.Signal {
	cp := s
	cp.Payload = cloneBytes(s.Payload)
	return cp
}

func (s *Store) CreateExecution(ctx context.Context, exec storage.Execution) (storage.Execution, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.Execution{}, false, err
	}
	exec, err := exec.WithResolvedIdentity()
	if err != nil {
		return storage.Execution{}, false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.executions[exec.ID]; ok {
		return cloneExecution(existing), false, nil
	}

	now := s.clock.Now()
	if exec.Status == "" {
		exec.Status = storage.StatusPending
	}
	if exec.Version == 0 {
		exec.Version = 1
	}
	if exec.CreatedAt.IsZero() {
		exec.CreatedAt = now
	}
	exec.UpdatedAt = now
	exec.Input = cloneBytes(exec.Input)
	exec.Output = cloneBytes(exec.Output)
	exec.WakeupAt = cloneTimePtr(exec.WakeupAt)
	exec.LeaseExpiresAt = cloneTimePtr(exec.LeaseExpiresAt)

	stored := exec
	s.executions[exec.ID] = &stored
	return cloneExecution(&stored), true, nil
}

func (s *Store) oldestFirst(queue string) []*storage.Execution {
	executions := make([]*storage.Execution, 0, len(s.executions))
	for _, exec := range s.executions {
		if exec.Queue == queue {
			executions = append(executions, exec)
		}
	}
	sort.Slice(executions, func(i, j int) bool {
		if !executions[i].CreatedAt.Equal(executions[j].CreatedAt) {
			return executions[i].CreatedAt.Before(executions[j].CreatedAt)
		}
		return executions[i].ID < executions[j].ID
	})
	return executions
}

func isReady(exec *storage.Execution, now time.Time) bool {
	switch exec.Status {
	case storage.StatusPending:
		return exec.WakeupAt == nil || !exec.WakeupAt.After(now)
	case storage.StatusWaiting:
		return exec.WakeupAt != nil && !exec.WakeupAt.After(now)
	default:
		return false
	}
}

func isLeaseExpired(exec *storage.Execution, now time.Time) bool {
	return exec.Status == storage.StatusRunning && exec.LeaseExpiresAt != nil && !exec.LeaseExpiresAt.After(now)
}

func attemptsExhausted(exec *storage.Execution) bool {
	return exec.MaxAttempts > 0 && exec.Attempt >= exec.MaxAttempts
}

func (s *Store) ClaimExecutions(ctx context.Context, workerID string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}
	if limit <= 0 || len(workflowNames) == 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	var claimed []storage.ClaimedExecution
	for _, exec := range s.oldestFirst(queue) {
		if len(claimed) >= limit {
			break
		}
		if !isReady(exec, now) || !slices.Contains(workflowNames, exec.WorkflowName) {
			continue
		}

		expires := now.Add(leaseTTL)
		exec.Status = storage.StatusRunning
		exec.LeaseOwner = workerID
		exec.LeaseToken++
		exec.LeaseExpiresAt = &expires
		exec.WakeupAt = nil
		exec.WaitingSignal = ""
		exec.Version++
		exec.UpdatedAt = now

		claimed = append(claimed, storage.ClaimedExecution{
			Execution: cloneExecution(exec),
		})
	}

	return claimed, nil
}

func (s *Store) RecoverExpired(ctx context.Context, queue string, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	recovered := 0
	for _, exec := range s.oldestFirst(queue) {
		if recovered >= limit {
			break
		}
		if !isLeaseExpired(exec, now) {
			continue
		}

		if exec.CancelRequested {
			exec.Status = storage.StatusCanceled
		} else {
			exec.Status = storage.StatusPending
			exec.Attempt++
			if attemptsExhausted(exec) {
				exec.Status = storage.StatusFailed
				exec.Error = fmt.Sprintf("max execution attempts (%d) exceeded after lease expiry", exec.MaxAttempts)
			}
		}
		exec.LeaseOwner = ""
		exec.LeaseExpiresAt = nil
		exec.WakeupAt = nil
		exec.WaitingSignal = ""
		exec.Version++
		exec.UpdatedAt = now
		recovered++
	}

	return recovered, nil
}

func (s *Store) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[execID]
	if !ok {
		return storage.ErrNotFound
	}
	if exec.Status != storage.StatusRunning || exec.LeaseToken != leaseToken {
		return storage.ErrStaleLease
	}
	if exec.CancelRequested {
		return storage.ErrExecutionCanceled
	}

	now := s.clock.Now()
	expires := now.Add(leaseTTL)
	exec.LeaseExpiresAt = &expires
	exec.UpdatedAt = now
	return nil
}

func resendResult(exec *storage.Execution, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	result := storage.CommitTurnResult{NewVersion: req.ExpectedVersion + 1}
	if req.KeepLease {
		if exec.Status != storage.StatusRunning || exec.LeaseToken != req.LeaseToken {
			return storage.CommitTurnResult{}, storage.ErrStaleLease
		}
		result.LeaseExpiresAt = cloneTimePtr(exec.LeaseExpiresAt)
		return result, nil
	}
	result.WokenBySignal = req.WaitingSignal != "" && exec.Status == storage.StatusPending
	return result, nil
}

func (s *Store) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	if err := ctx.Err(); err != nil {
		return storage.CommitTurnResult{}, err
	}
	if err := req.Validate(); err != nil {
		return storage.CommitTurnResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[req.ExecutionID]
	if !ok {
		return storage.CommitTurnResult{}, storage.ErrNotFound
	}
	if exec.LastCommitID == req.CommitID {
		return resendResult(exec, req)
	}
	if exec.Status != storage.StatusRunning || exec.LeaseToken != req.LeaseToken || exec.Version != req.ExpectedVersion {
		return storage.CommitTurnResult{}, storage.ErrStaleLease
	}

	existingEvents := s.journals[req.ExecutionID]
	expectedSeq := int64(len(existingEvents)) + 1
	for _, ev := range req.Events {
		if ev.Seq != expectedSeq {
			return storage.CommitTurnResult{}, fmt.Errorf("%w: expected journal seq %d, got %d", storage.ErrInvalidTransition, expectedSeq, ev.Seq)
		}
		expectedSeq++
	}

	consumeIdx := -1
	if req.ConsumeSignal != nil && req.ConsumeSignal.ID != "" {
		sigs := s.signals[req.ExecutionID]
		for i := range sigs {
			if sigs[i].ID == req.ConsumeSignal.ID && sigs[i].ConsumedSeq == 0 {
				consumeIdx = i
				break
			}
		}
		if consumeIdx < 0 {
			return storage.CommitTurnResult{}, fmt.Errorf("%w: signal %q not found or already consumed", storage.ErrInvalidTransition, req.ConsumeSignal.ID)
		}
	}

	now := s.clock.Now()

	for _, ev := range req.Events {
		cp := cloneEvent(ev)
		cp.ExecutionID = req.ExecutionID
		if cp.CreatedAt.IsZero() {
			cp.CreatedAt = now
		}
		s.journals[req.ExecutionID] = append(s.journals[req.ExecutionID], cp)
	}

	if consumeIdx >= 0 {
		s.signals[req.ExecutionID][consumeIdx].ConsumedSeq = req.ConsumeSignal.Seq
	}

	wokenBySignal := false
	newStatus := req.NewStatus
	wakeupAt := cloneTimePtr(req.WakeupAt)
	waitingSignal := req.WaitingSignal

	if newStatus == storage.StatusWaiting && waitingSignal != "" {
		for _, sig := range s.signals[req.ExecutionID] {
			if sig.Name == waitingSignal && sig.ConsumedSeq == 0 {
				newStatus = storage.StatusPending
				wakeupAt = nil
				waitingSignal = ""
				wokenBySignal = true
				break
			}
		}
	}

	if len(req.Events) > 0 {
		exec.Attempt = 0
	}

	failure := req.Error
	if exec.CancelRequested && !req.KeepLease && !newStatus.IsTerminal() {
		newStatus = storage.StatusCanceled
	} else if req.CountAttempt {
		exec.Attempt++
		if attemptsExhausted(exec) {
			newStatus = storage.StatusFailed
			failure = fmt.Sprintf("max execution attempts (%d) exceeded: %s", exec.MaxAttempts, req.Error)
		}
	}
	if newStatus.IsTerminal() {
		wakeupAt = nil
		waitingSignal = ""
	}

	exec.Status = newStatus
	exec.WakeupAt = wakeupAt
	exec.WaitingSignal = waitingSignal
	if req.Output != nil {
		exec.Output = cloneBytes(req.Output)
	}
	if failure != "" && newStatus.IsTerminal() {
		exec.Error = failure
	}
	exec.LastCommitID = req.CommitID

	var leaseExpires *time.Time
	if req.KeepLease {
		exp := now.Add(req.LeaseTTL)
		exec.LeaseExpiresAt = &exp
		leaseExpires = cloneTimePtr(&exp)
	} else {
		exec.LeaseOwner = ""
		exec.LeaseExpiresAt = nil
	}

	exec.Version++
	exec.UpdatedAt = now

	return storage.CommitTurnResult{
		NewVersion:     exec.Version,
		LeaseExpiresAt: leaseExpires,
		WokenBySignal:  wokenBySignal,
	}, nil
}

func (s *Store) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sig.ID == "" || sig.Name == "" {
		return fmt.Errorf("%w: signal ID and Name are required", storage.ErrInvalidTransition)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[execID]
	if !ok {
		return storage.ErrNotFound
	}
	if _, accepted := s.signalIDs[execID][sig.ID]; accepted {
		return nil
	}
	if exec.Status.IsTerminal() {
		return storage.ErrExecutionFinished
	}
	if s.signalIDs[execID] == nil {
		s.signalIDs[execID] = make(map[string]struct{})
	}

	now := s.clock.Now()
	cp := cloneSignal(sig)
	cp.ExecutionID = execID
	cp.ConsumedSeq = 0
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = now
	}
	s.signals[execID] = append(s.signals[execID], cp)
	s.signalIDs[execID][sig.ID] = struct{}{}

	if exec.Status == storage.StatusWaiting && exec.WaitingSignal != "" && exec.WaitingSignal == sig.Name {
		exec.Status = storage.StatusPending
		exec.WakeupAt = nil
		exec.WaitingSignal = ""
		exec.Version++
		exec.UpdatedAt = now
	}

	return nil
}

func (s *Store) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.executions[execID]; !ok {
		return nil, storage.ErrNotFound
	}

	var out []storage.Signal
	for _, sig := range s.signals[execID] {
		if sig.ConsumedSeq == 0 && (name == "" || sig.Name == name) {
			out = append(out, cloneSignal(sig))
		}
	}
	return out, nil
}

func (s *Store) CancelExecution(ctx context.Context, execID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[execID]
	if !ok {
		return storage.ErrNotFound
	}
	if exec.Status.IsTerminal() {
		return nil
	}

	now := s.clock.Now()
	exec.CancelRequested = true
	if exec.Status == storage.StatusPending || exec.Status == storage.StatusWaiting {
		exec.Status = storage.StatusCanceled
		exec.WakeupAt = nil
		exec.WaitingSignal = ""
		exec.Version++
	}
	exec.UpdatedAt = now
	return nil
}

func (s *Store) RetryExecution(ctx context.Context, execID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[execID]
	if !ok {
		return storage.ErrNotFound
	}
	if exec.Status != storage.StatusFailed && exec.Status != storage.StatusCanceled {
		return fmt.Errorf("%w: can only retry failed or canceled executions (current status: %s)", storage.ErrInvalidTransition, exec.Status)
	}

	now := s.clock.Now()
	s.journals[execID] = append(s.journals[execID], storage.JournalEvent{
		ExecutionID: execID,
		Seq:         int64(len(s.journals[execID])) + 1,
		Type:        storage.EventRetryMarker,
		CreatedAt:   now,
	})
	exec.Status = storage.StatusPending
	exec.Error = ""
	exec.CancelRequested = false
	exec.Attempt = 0
	exec.WakeupAt = nil
	exec.WaitingSignal = ""
	exec.LeaseOwner = ""
	exec.LeaseExpiresAt = nil
	exec.Version++
	exec.UpdatedAt = now
	return nil
}

func (s *Store) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	if err := ctx.Err(); err != nil {
		return storage.Execution{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[execID]
	if !ok {
		return storage.Execution{}, storage.ErrNotFound
	}
	return cloneExecution(exec), nil
}

func (s *Store) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.executions[execID]; !ok {
		return nil, storage.ErrNotFound
	}

	events := s.journals[execID]
	out := make([]storage.JournalEvent, len(events))
	for i, ev := range events {
		out[i] = cloneEvent(ev)
	}
	return out, nil
}

func (s *Store) ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]storage.Execution, 0, len(s.executions))
	for _, exec := range s.executions {
		if filter.Queue != "" && exec.Queue != filter.Queue {
			continue
		}
		if filter.Status != "" && exec.Status != filter.Status {
			continue
		}
		if filter.WorkflowName != "" && exec.WorkflowName != filter.WorkflowName {
			continue
		}
		out = append(out, cloneExecution(exec))
	}

	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})

	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}
