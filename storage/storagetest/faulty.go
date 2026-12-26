package storagetest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

type Method string

const (
	MethodProbe                 Method = "Probe"
	MethodCreateExecution       Method = "CreateExecution"
	MethodClaimExecutions       Method = "ClaimExecutions"
	MethodRecoverExpired        Method = "RecoverExpired"
	MethodRenewLease            Method = "RenewLease"
	MethodCommitTurn            Method = "CommitTurn"
	MethodDeliverSignal         Method = "DeliverSignal"
	MethodListUnconsumedSignals Method = "ListUnconsumedSignals"
	MethodCancelExecution       Method = "CancelExecution"
	MethodRetryExecution        Method = "RetryExecution"
	MethodGetExecution          Method = "GetExecution"
	MethodLoadJournal           Method = "LoadJournal"
	MethodListExecutions        Method = "ListExecutions"
	MethodMeasureBacklog        Method = "MeasureBacklog"
)

var (
	ErrInjected = errors.New("storagetest: injected transient fault")

	errCallRejected       = fmt.Errorf("%w: call rejected", ErrInjected)
	errResponseDropped    = fmt.Errorf("%w: response dropped", ErrInjected)
	errStorageUnavailable = fmt.Errorf("%w: storage unavailable", ErrInjected)
	errWritesUnavailable  = fmt.Errorf("%w: storage accepts no writes", ErrInjected)
)

type FaultyStore struct {
	inner storage.Store

	mu       sync.Mutex
	faults   []*Fault
	recorded chan struct{}
}

var _ storage.Store = (*FaultyStore)(nil)

func NewFaultyStore(inner storage.Store) *FaultyStore {
	return &FaultyStore{inner: inner, recorded: make(chan struct{})}
}

func (m Method) isRead() bool {
	switch m {
	case MethodGetExecution, MethodLoadJournal, MethodListExecutions, MethodListUnconsumedSignals, MethodMeasureBacklog:
		return true
	default:
		return false
	}
}

type Target struct {
	Method      Method
	ExecutionID string
	Skip        int
	Times       int
}

func (t Target) matches(call storeCall) bool {
	return (t.Method == "" || t.Method == call.method) && (t.ExecutionID == "" || t.ExecutionID == call.executionID)
}

type faultKind int

const (
	faultFail faultKind = iota
	faultDrop
	faultHold
	faultDelay
	faultOutage
	faultWriteOutage
	faultChaos
)

type Chaos struct {
	Seed      uint64
	ErrorRate float64
	DropRate  float64
	DelayRate float64
	MaxDelay  time.Duration
}

func (c Chaos) mustBeValid() {
	for _, rate := range []float64{c.ErrorRate, c.DropRate, c.DelayRate, c.ErrorRate + c.DropRate} {
		if !(rate >= 0 && rate <= 1) {
			panic("storagetest: Chaos rates, and ErrorRate plus DropRate, must be between 0 and 1")
		}
	}
	if c.MaxDelay < 0 || (c.DelayRate > 0 && c.MaxDelay == 0) {
		panic("storagetest: Chaos.DelayRate needs a positive MaxDelay")
	}
}

type chaosSource struct {
	Chaos
	streams map[storeCall]*rand.Rand
}

type chaosDraw struct {
	fault  *Fault
	delay  time.Duration
	reject bool
	drop   bool
}

func (c *chaosSource) stream(call storeCall) *rand.Rand {
	if stream, ok := c.streams[call]; ok {
		return stream
	}
	digest := fnv.New64a()
	fmt.Fprintf(digest, "%s/%s", call.method, call.executionID)
	stream := rand.New(rand.NewPCG(c.Seed, digest.Sum64()))
	c.streams[call] = stream
	return stream
}

func (c *chaosSource) draw(call storeCall) chaosDraw {
	stream := c.stream(call)
	outcome, delayed, delayShare := stream.Float64(), stream.Float64(), stream.Float64()
	draw := chaosDraw{
		reject: outcome < c.ErrorRate,
		drop:   outcome >= c.ErrorRate && outcome < c.ErrorRate+c.DropRate,
	}
	if delayed < c.DelayRate {
		draw.delay = max(1, time.Duration(delayShare*float64(c.MaxDelay)))
	}
	return draw
}

type Fault struct {
	store    *FaultyStore
	kind     faultKind
	target   Target
	err      error
	delay    time.Duration
	chaos    *chaosSource
	seen     int
	injected map[storeCall]int
	released chan struct{}
}

func (s *FaultyStore) Fail(target Target) *Fault {
	return s.FailWith(target, errCallRejected)
}

func (s *FaultyStore) FailWith(target Target, err error) *Fault {
	if err == nil {
		panic("storagetest: FailWith needs an error")
	}
	return s.install(&Fault{kind: faultFail, target: target, err: err})
}

func (s *FaultyStore) DropResponse(target Target) *Fault {
	return s.install(&Fault{kind: faultDrop, target: target})
}

func (s *FaultyStore) Hold(target Target) *Fault {
	return s.install(&Fault{kind: faultHold, target: target})
}

func (s *FaultyStore) Delay(target Target, delay time.Duration) *Fault {
	if delay <= 0 {
		panic("storagetest: Delay needs a positive duration")
	}
	return s.install(&Fault{kind: faultDelay, target: target, delay: delay})
}

func (s *FaultyStore) StartOutage() *Fault {
	return s.install(&Fault{kind: faultOutage, err: errStorageUnavailable})
}

func (s *FaultyStore) StartWriteOutage() *Fault {
	return s.install(&Fault{kind: faultWriteOutage, err: errWritesUnavailable})
}

func (s *FaultyStore) StartChaos(chaos Chaos) *Fault {
	chaos.mustBeValid()
	return s.install(&Fault{kind: faultChaos, chaos: &chaosSource{Chaos: chaos, streams: make(map[storeCall]*rand.Rand)}})
}

func (s *FaultyStore) install(fault *Fault) *Fault {
	if fault.target.Skip < 0 || fault.target.Times < 0 {
		panic("storagetest: Target.Skip and Target.Times must not be negative")
	}
	fault.store = s
	fault.injected = make(map[storeCall]int)
	fault.released = make(chan struct{})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, fault)
	return fault
}

func (f *Fault) Release() {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if index := slices.Index(f.store.faults, f); index >= 0 {
		f.store.faults = slices.Delete(f.store.faults, index, index+1)
		close(f.released)
	}
}

func (f *Fault) Wait(ctx context.Context, calls int) error {
	return f.WaitFor(ctx, "", "", calls)
}

func (f *Fault) WaitFor(ctx context.Context, method Method, executionID string, calls int) error {
	target := Target{Method: method, ExecutionID: executionID}
	for {
		count, recorded := f.countInjected(target)
		if count >= calls {
			return nil
		}
		select {
		case <-recorded:
		case <-ctx.Done():
			return fmt.Errorf("storagetest: fault reached %d of %d calls: %w", count, calls, ctx.Err())
		}
	}
}

func (f *Fault) countInjected(target Target) (int, <-chan struct{}) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	count := 0
	for call, injected := range f.injected {
		if target.matches(call) {
			count += injected
		}
	}
	return count, f.store.recorded
}

func (f *Fault) recordLocked(call storeCall) {
	f.injected[call]++
	close(f.store.recorded)
	f.store.recorded = make(chan struct{})
}

func (f *Fault) selectsLocked(call storeCall) bool {
	if !f.target.matches(call) {
		return false
	}
	f.seen++
	return f.seen > f.target.Skip && (f.target.Times == 0 || f.seen <= f.target.Skip+f.target.Times)
}

func (s *FaultyStore) firstFaultLocked(kind faultKind, call storeCall) *Fault {
	for _, fault := range s.faults {
		if fault.kind == kind && fault.selectsLocked(call) {
			return fault
		}
	}
	return nil
}

func (f *Fault) record(call storeCall) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.recordLocked(call)
}

type pause struct {
	fault *Fault
	delay time.Duration
}

func (s *FaultyStore) rejectDuringOutageLocked(call storeCall) error {
	if err := s.rejectLocked(faultOutage, call); err != nil || call.method.isRead() {
		return err
	}
	return s.rejectLocked(faultWriteOutage, call)
}

func (s *FaultyStore) rejectLocked(kind faultKind, call storeCall) error {
	fault := s.firstFaultLocked(kind, call)
	if fault == nil {
		return nil
	}
	fault.recordLocked(call)
	return call.wrap(fault.err)
}

func (s *FaultyStore) enter(call storeCall) ([]pause, []chaosDraw, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.rejectDuringOutageLocked(call); err != nil {
		return nil, nil, err
	}
	var pauses []pause
	var draws []chaosDraw
	for _, fault := range s.faults {
		switch fault.kind {
		case faultHold, faultDelay:
			if fault.selectsLocked(call) {
				pauses = append(pauses, pause{fault, fault.delay})
			}
		case faultChaos:
			draw := fault.chaos.draw(call)
			draw.fault = fault
			draws = append(draws, draw)
			if draw.delay > 0 {
				pauses = append(pauses, pause{fault, draw.delay})
			}
		}
	}
	return pauses, draws, nil
}

func (p pause) wait(ctx context.Context, call storeCall) error {
	p.fault.record(call)
	var elapsed <-chan time.Time
	if p.delay > 0 {
		timer := time.NewTimer(p.delay)
		defer timer.Stop()
		elapsed = timer.C
	}
	select {
	case <-elapsed:
	case <-p.fault.released:
	case <-ctx.Done():
	}
	return ctx.Err()
}

func (s *FaultyStore) admit(call storeCall, draws []chaosDraw) (dropped *Fault, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.rejectDuringOutageLocked(call); err != nil {
		return nil, err
	}
	if err := s.rejectLocked(faultFail, call); err != nil {
		return nil, err
	}
	for _, draw := range draws {
		if draw.reject {
			draw.fault.recordLocked(call)
			return nil, call.wrap(errCallRejected)
		}
	}
	if fault := s.firstFaultLocked(faultDrop, call); fault != nil {
		return fault, nil
	}
	for _, draw := range draws {
		if draw.drop {
			return draw.fault, nil
		}
	}
	return nil, nil
}

type storeCall struct {
	method      Method
	executionID string
}

func (c storeCall) wrap(err error) error {
	return fmt.Errorf("%s: %w", c.method, err)
}

func invoke[T any](ctx context.Context, s *FaultyStore, call storeCall, inner func() (T, error)) (T, error) {
	var none T
	if err := ctx.Err(); err != nil {
		return none, err
	}
	pauses, draws, err := s.enter(call)
	if err != nil {
		return none, err
	}
	for _, pause := range pauses {
		if err := pause.wait(ctx, call); err != nil {
			return none, err
		}
	}
	dropped, err := s.admit(call, draws)
	if err != nil {
		return none, err
	}
	result, err := inner()
	if dropped != nil {
		dropped.record(call)
		return none, call.wrap(errResponseDropped)
	}
	return result, err
}

func invokeWithoutResult(ctx context.Context, s *FaultyStore, call storeCall, inner func() error) error {
	_, err := invoke(ctx, s, call, func() (struct{}, error) {
		return struct{}{}, inner()
	})
	return err
}

func (s *FaultyStore) Probe(ctx context.Context) error {
	return invokeWithoutResult(ctx, s, storeCall{method: MethodProbe}, func() error {
		return s.inner.Probe(ctx)
	})
}

func (s *FaultyStore) CreateExecution(ctx context.Context, exec storage.Execution) (storage.Execution, bool, error) {
	type creation struct {
		stored  storage.Execution
		created bool
	}
	executionID := exec.ID
	if resolved, err := exec.WithResolvedIdentity(); err == nil {
		executionID = resolved.ID
	}
	result, err := invoke(ctx, s, storeCall{MethodCreateExecution, executionID}, func() (creation, error) {
		stored, created, err := s.inner.CreateExecution(ctx, exec)
		return creation{stored, created}, err
	})
	return result.stored, result.created, err
}

func (s *FaultyStore) ClaimExecutions(ctx context.Context, leaseOwner string, queue string, workflowNames []string, leaseTTL time.Duration, limit int) ([]storage.ClaimedExecution, error) {
	return invoke(ctx, s, storeCall{method: MethodClaimExecutions}, func() ([]storage.ClaimedExecution, error) {
		return s.inner.ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit)
	})
}

func (s *FaultyStore) RecoverExpired(ctx context.Context, queue string, limit int) ([]storage.RecoveredExecution, error) {
	return invoke(ctx, s, storeCall{method: MethodRecoverExpired}, func() ([]storage.RecoveredExecution, error) {
		return s.inner.RecoverExpired(ctx, queue, limit)
	})
}

func (s *FaultyStore) RenewLease(ctx context.Context, execID string, leaseToken int64, leaseTTL time.Duration) error {
	return invokeWithoutResult(ctx, s, storeCall{MethodRenewLease, execID}, func() error {
		return s.inner.RenewLease(ctx, execID, leaseToken, leaseTTL)
	})
}

func (s *FaultyStore) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	return invoke(ctx, s, storeCall{MethodCommitTurn, req.ExecutionID}, func() (storage.CommitTurnResult, error) {
		return s.inner.CommitTurn(ctx, req)
	})
}

func (s *FaultyStore) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	return invokeWithoutResult(ctx, s, storeCall{MethodDeliverSignal, execID}, func() error {
		return s.inner.DeliverSignal(ctx, execID, sig)
	})
}

func (s *FaultyStore) ListUnconsumedSignals(ctx context.Context, execID string, name string) ([]storage.Signal, error) {
	return invoke(ctx, s, storeCall{MethodListUnconsumedSignals, execID}, func() ([]storage.Signal, error) {
		return s.inner.ListUnconsumedSignals(ctx, execID, name)
	})
}

func (s *FaultyStore) CancelExecution(ctx context.Context, execID string) error {
	return invokeWithoutResult(ctx, s, storeCall{MethodCancelExecution, execID}, func() error {
		return s.inner.CancelExecution(ctx, execID)
	})
}

func (s *FaultyStore) RetryExecution(ctx context.Context, execID string, retry storage.RetryRequest) error {
	return invokeWithoutResult(ctx, s, storeCall{MethodRetryExecution, execID}, func() error {
		return s.inner.RetryExecution(ctx, execID, retry)
	})
}

func (s *FaultyStore) GetExecution(ctx context.Context, execID string) (storage.Execution, error) {
	return invoke(ctx, s, storeCall{MethodGetExecution, execID}, func() (storage.Execution, error) {
		return s.inner.GetExecution(ctx, execID)
	})
}

func (s *FaultyStore) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	return invoke(ctx, s, storeCall{MethodLoadJournal, execID}, func() ([]storage.JournalEvent, error) {
		return s.inner.LoadJournal(ctx, execID)
	})
}

func (s *FaultyStore) ListExecutions(ctx context.Context, filter storage.ListExecutionsFilter) ([]storage.Execution, error) {
	return invoke(ctx, s, storeCall{method: MethodListExecutions}, func() ([]storage.Execution, error) {
		return s.inner.ListExecutions(ctx, filter)
	})
}

func (s *FaultyStore) MeasureBacklog(ctx context.Context, queue string, limit int) ([]storage.WorkflowBacklog, error) {
	return invoke(ctx, s, storeCall{method: MethodMeasureBacklog}, func() ([]storage.WorkflowBacklog, error) {
		return s.inner.MeasureBacklog(ctx, queue, limit)
	})
}
