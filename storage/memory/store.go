package memory

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

// Store is a thread-safe in-memory implementation of storage.Store.
type Store struct {
	mu          sync.Mutex
	clock       storage.Clock
	executions  map[string]*storage.Execution
	idempotency map[string]string // "queue\x00key" -> execID
	journals    map[string][]storage.JournalEvent
	signals     map[string][]storage.Signal
	signalIDs   map[string]map[string]struct{} // execID -> set of signal IDs
}

// New creates a new in-memory store using the provided clock (or RealClock if nil).
func New(clock storage.Clock) *Store {
	if clock == nil {
		clock = storage.RealClock{}
	}
	return &Store{
		clock:       clock,
		executions:  make(map[string]*storage.Execution),
		idempotency: make(map[string]string),
		journals:    make(map[string][]storage.JournalEvent),
		signals:     make(map[string][]storage.Signal),
		signalIDs:   make(map[string]map[string]struct{}),
	}
}

func idemKey(queue, key string) string {
	return queue + "\x00" + key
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
	if exec.ID == "" {
		return storage.Execution{}, false, fmt.Errorf("%w: execution ID is required", storage.ErrInvalidTransition)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if exec.Queue == "" {
		exec.Queue = storage.DefaultQueue
	}
	if exec.IdempotencyKey != "" {
		if existingID, ok := s.idempotency[idemKey(exec.Queue, exec.IdempotencyKey)]; ok {
			return cloneExecution(s.executions[existingID]), false, nil
		}
	}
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
	if exec.IdempotencyKey != "" {
		s.idempotency[idemKey(exec.Queue, exec.IdempotencyKey)] = exec.ID
	}
	return cloneExecution(&stored), true, nil
}

func (s *Store) ClaimExecutions(ctx context.Context, workerID string, queue string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if queue == "" {
		queue = storage.DefaultQueue
	}
	if limit <= 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()

	// Collect candidates deterministically by CreatedAt, then ID.
	candidates := make([]*storage.Execution, 0, len(s.executions))
	for _, exec := range s.executions {
		if exec.Queue != queue {
			continue
		}
		candidates = append(candidates, exec)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].CreatedAt.Equal(candidates[j].CreatedAt) {
			return candidates[i].CreatedAt.Before(candidates[j].CreatedAt)
		}
		return candidates[i].ID < candidates[j].ID
	})

	claimed := make([]storage.ClaimedExecution, 0, limit)
	for _, exec := range candidates {
		if len(claimed) >= limit {
			break
		}

		claimable := false
		expiredLease := false

		switch exec.Status {
		case storage.StatusPending:
			if exec.WakeupAt == nil || !exec.WakeupAt.After(now) {
				claimable = true
			}
		case storage.StatusWaiting:
			if exec.WakeupAt != nil && !exec.WakeupAt.After(now) {
				claimable = true
			}
		case storage.StatusRunning:
			if exec.LeaseExpiresAt != nil && !exec.LeaseExpiresAt.After(now) {
				expiredLease = true
				claimable = true
			}
		default:
			continue
		}

		if !claimable {
			continue
		}

		// Handle expired lease on a canceled execution.
		if expiredLease && exec.CancelRequested {
			exec.Status = storage.StatusCanceled
			exec.LeaseOwner = ""
			exec.LeaseExpiresAt = nil
			exec.WakeupAt = nil
			exec.WaitingSignal = ""
			exec.Version++
			exec.UpdatedAt = now
			continue
		}

		// Handle crash / poison-pill detection on expired lease.
		if expiredLease {
			exec.Attempt++
			if exec.MaxAttempts > 0 && exec.Attempt >= exec.MaxAttempts {
				exec.Status = storage.StatusFailed
				exec.Error = fmt.Sprintf("max execution attempts (%d) exceeded after lease expiry", exec.MaxAttempts)
				exec.LeaseOwner = ""
				exec.LeaseExpiresAt = nil
				exec.WakeupAt = nil
				exec.WaitingSignal = ""
				exec.Version++
				exec.UpdatedAt = now
				continue
			}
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
	if exec.Status == storage.StatusCanceled || exec.CancelRequested {
		return storage.ErrExecutionCanceled
	}
	if exec.Status != storage.StatusRunning || exec.LeaseToken != leaseToken {
		return storage.ErrStaleLease
	}

	now := s.clock.Now()
	expires := now.Add(leaseTTL)
	exec.LeaseExpiresAt = &expires
	exec.UpdatedAt = now
	return nil
}

func (s *Store) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	if err := ctx.Err(); err != nil {
		return storage.CommitTurnResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[req.ExecutionID]
	if !ok {
		return storage.CommitTurnResult{}, storage.ErrNotFound
	}
	if exec.Status != storage.StatusRunning || exec.LeaseToken != req.LeaseToken || exec.Version != req.ExpectedVersion {
		return storage.CommitTurnResult{}, storage.ErrStaleLease
	}

	// Validate contiguous journal sequence numbers before mutating anything.
	existingEvents := s.journals[req.ExecutionID]
	expectedSeq := int64(len(existingEvents)) + 1
	for _, ev := range req.Events {
		if ev.Seq != expectedSeq {
			return storage.CommitTurnResult{}, fmt.Errorf("%w: expected journal seq %d, got %d", storage.ErrInvalidTransition, expectedSeq, ev.Seq)
		}
		expectedSeq++
	}

	// Validate signal consumption before mutating any state.
	consumeIdx := -1
	if req.ConsumeSignalID != "" {
		sigs := s.signals[req.ExecutionID]
		for i := range sigs {
			if sigs[i].ID == req.ConsumeSignalID && sigs[i].ConsumedSeq == 0 {
				consumeIdx = i
				break
			}
		}
		if consumeIdx < 0 {
			return storage.CommitTurnResult{}, fmt.Errorf("%w: signal %q not found or already consumed", storage.ErrInvalidTransition, req.ConsumeSignalID)
		}
	}

	now := s.clock.Now()

	// Append journal events.
	for _, ev := range req.Events {
		cp := cloneEvent(ev)
		cp.ExecutionID = req.ExecutionID
		if cp.CreatedAt.IsZero() {
			cp.CreatedAt = now
		}
		s.journals[req.ExecutionID] = append(s.journals[req.ExecutionID], cp)
	}

	// Mark signal consumed if requested.
	if consumeIdx >= 0 {
		s.signals[req.ExecutionID][consumeIdx].ConsumedSeq = req.ConsumeSignalSeq
	}

	// Lost-wakeup prevention: if committing to StatusWaiting for a signal, check
	// whether an unconsumed signal with that name already arrived in the inbox.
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

	// If cancellation was requested and the caller isn't already finalizing to a terminal state,
	// honor cancellation when releasing the lease or transitioning to canceled.
	if exec.CancelRequested && newStatus != storage.StatusCompleted && newStatus != storage.StatusFailed {
		if newStatus == storage.StatusCanceled || !req.KeepLease {
			newStatus = storage.StatusCanceled
			wakeupAt = nil
			waitingSignal = ""
		}
	}

	exec.Status = newStatus
	exec.WakeupAt = wakeupAt
	exec.WaitingSignal = waitingSignal
	if req.Output != nil {
		exec.Output = cloneBytes(req.Output)
	}
	if req.Error != "" {
		exec.Error = req.Error
	}

	var leaseExpires *time.Time
	if req.KeepLease && newStatus == storage.StatusRunning {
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
	if exec.Status.IsTerminal() {
		return nil
	}

	// Idempotent by Signal.ID.
	if seen, ok := s.signalIDs[execID]; ok {
		if _, dup := seen[sig.ID]; dup {
			return nil
		}
	} else {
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

	// Wake waiting execution if it is waiting on this signal (or any signal).
	if exec.Status == storage.StatusWaiting && (exec.WaitingSignal == sig.Name || exec.WaitingSignal == "") {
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
