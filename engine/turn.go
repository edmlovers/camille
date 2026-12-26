package engine

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

const unrecordableFailure = "camille: the store permanently rejected this execution's result and its error text"

var (
	errShutdown  = errors.New("camille: worker is shutting down")
	errAbandoned = errors.New("camille: worker stopped before the execution was settled")

	errLeaseExpired = errors.New("camille: the lease expired without progress")
)

func interruptionOf(ctx context.Context) error {
	cause := context.Cause(ctx)
	if errors.Is(cause, context.DeadlineExceeded) {
		return nil
	}
	return cause
}

type ending struct {
	commit *storage.CommitTurnRequest
	err    error
}

func completedEnding(output []byte) ending {
	return ending{commit: &storage.CommitTurnRequest{NewStatus: storage.StatusCompleted, Output: output}}
}

func failedEnding(err error) ending {
	return ending{
		commit: &storage.CommitTurnRequest{NewStatus: storage.StatusFailed, Error: recordableText(err.Error())},
		err:    err,
	}
}

func canceledEnding() ending {
	return ending{commit: &storage.CommitTurnRequest{NewStatus: storage.StatusCanceled}}
}

func releasedEnding() ending {
	return ending{commit: &storage.CommitTurnRequest{NewStatus: storage.StatusPending}, err: errShutdown}
}

func unrecordedEnding(err error) ending {
	return ending{err: err}
}

func endingFor(err error) ending {
	switch {
	case errors.Is(err, storage.ErrPermanent):
		return failedEnding(err)
	case errors.Is(err, storage.ErrExecutionCanceled):
		return canceledEnding()
	case errors.Is(err, errShutdown):
		return releasedEnding()
	default:
		return unrecordedEnding(err)
	}
}

func (e ending) afterRejection(err error) ending {
	switch {
	case errors.Is(err, storage.ErrPermanent) && e.commit.NewStatus == storage.StatusFailed:
		if e.commit.Error == unrecordableFailure {
			return unrecordedEnding(err)
		}
		fallback := failedEnding(errors.New(unrecordableFailure))
		fallback.err = e.err
		return fallback
	case errors.Is(err, storage.ErrExecutionCanceled) && e.commit.NewStatus == storage.StatusCanceled:
		return unrecordedEnding(err)
	default:
		return endingFor(err)
	}
}

func infoOf(exec storage.Execution) ExecutionInfo {
	return ExecutionInfo{ID: exec.ID, WorkflowName: exec.WorkflowName, Queue: exec.Queue}
}

type turn struct {
	exec     storage.Execution
	version  int64
	attempt  int
	agedAt   time.Time
	ctx      context.Context
	finish   func()
	draining <-chan struct{}
	worker   *worker
	lease    *heldLease
	logger   *slog.Logger
	canceled bool
}

func (t *turn) isDraining() bool {
	select {
	case <-t.draining:
		return true
	default:
		return false
	}
}

func (t *turn) commit(req storage.CommitTurnRequest) (storage.ExecutionStatus, error) {
	req.ExecutionID = t.exec.ID
	req.CommitID = rand.Text()
	req.LeaseToken = t.exec.LeaseToken
	req.ExpectedVersion = t.version
	if !req.KeepLease {
		t.lease.releasing.Store(true)
	}
	sentAt := time.Now()
	result, err := t.worker.checkpointer.submit(req, t.logger)
	if err != nil {
		return "", err
	}
	if req.KeepLease {
		t.lease.extendedSince(sentAt)
	}
	t.version = result.NewVersion
	if result.CancelRequested {
		t.canceled = true
		t.lease.interrupt(storage.ErrExecutionCanceled)
	}
	if len(req.Events) > 0 {
		t.attempt = 0
		t.warnAboutJournal(req.Events)
	}
	t.warnAboutAge()
	if result.WokenBySignal {
		t.worker.wake()
	}
	return result.Status, nil
}

func (t *turn) warnAboutJournal(added []storage.JournalEvent) {
	limits := t.worker.cfg.Limits
	before, after := added[0].Seq-1, added[len(added)-1].Seq
	if limits.journalWarningLevel(after) > limits.journalWarningLevel(before) {
		t.logger.Warn("camille: the execution's journal is approaching its limit, at which the execution fails", "events", after, "limit", limits.MaxJournalEvents)
	}
}

func (t *turn) warnAboutAge() {
	limits, now := t.worker.cfg.Limits, t.worker.cfg.Clock.Now()
	age, agedBefore := now.Sub(t.exec.CreatedAt), t.agedAt.Sub(t.exec.CreatedAt)
	if limits.durationWarningLevel(age) > limits.durationWarningLevel(agedBefore) {
		t.logger.Warn("camille: the execution is older than its intended duration, it keeps running", "age", age, "limit", limits.WarnDuration, "created_at", t.exec.CreatedAt)
	}
	t.agedAt = now
}

func lastProgress(exec storage.Execution, journal []storage.JournalEvent) time.Time {
	for _, ev := range slices.Backward(journal) {
		if ev.Type != storage.EventRetryMarker {
			return ev.CreatedAt
		}
	}
	return exec.CreatedAt
}

func (t *turn) checkpoint(events []storage.JournalEvent, consume *storage.SignalConsumption) error {
	_, err := t.commit(storage.CommitTurnRequest{
		NewStatus:     storage.StatusRunning,
		KeepLease:     true,
		LeaseTTL:      t.worker.cfg.LeaseTTL,
		Events:        events,
		ConsumeSignal: consume,
	})
	return err
}

func (t *turn) isCanceled() bool {
	return t.canceled || errors.Is(interruptionOf(t.ctx), storage.ErrExecutionCanceled)
}

func (t *turn) confirmLease() error {
	return t.worker.heartbeater.confirm(t.ctx, t.lease)
}

func (t *turn) loadJournal() ([]storage.JournalEvent, error) {
	return untilAnswered(t.ctx, t.worker.storage, t.logger, "LoadJournal", func(ctx context.Context) ([]storage.JournalEvent, error) {
		return t.worker.storage.proto.LoadJournal(ctx, t.exec.ID)
	})
}

func (t *turn) unconsumedSignals(name string) ([]storage.Signal, error) {
	return untilAnswered(t.ctx, t.worker.storage, t.logger, "ListUnconsumedSignals", func(ctx context.Context) ([]storage.Signal, error) {
		return t.worker.storage.proto.ListUnconsumedSignals(ctx, t.exec.ID, name)
	})
}

func (t *turn) mismatchEnding(err error) ending {
	attempt := t.attempt + 1
	wakeupAt := t.worker.cfg.Clock.Now().Add(t.worker.cfg.MismatchBackoff.Backoff(attempt))
	t.logger.Error("camille: worker code does not match the execution, releasing it", "error", err, "attempt", attempt, "retry_at", wakeupAt)
	t.worker.observer.mismatchFound(Mismatch{Execution: infoOf(t.exec), Attempt: attempt, RetryAt: wakeupAt, Err: err})
	return ending{
		commit: &storage.CommitTurnRequest{
			NewStatus:    storage.StatusPending,
			CountAttempt: true,
			WakeupAt:     &wakeupAt,
			Error:        recordableText(err.Error()),
		},
		err: err,
	}
}

func (t *turn) endingForPanic(wctx *WorkflowContext, recovered any) ending {
	switch v := recovered.(type) {
	case suspendWait:
		return ending{commit: &storage.CommitTurnRequest{
			NewStatus:     storage.StatusWaiting,
			WakeupAt:      v.wakeupAt,
			WaitingSignal: v.waitingSignal,
			Events:        v.events,
		}}
	case suspendRetry:
		return ending{commit: &storage.CommitTurnRequest{
			NewStatus: storage.StatusPending,
			WakeupAt:  &v.wakeupAt,
			Events:    []storage.JournalEvent{v.event},
		}}
	case interrupted:
		return endingFor(v.cause)
	case abortDeterminism:
		return t.mismatchEnding(v.err)
	}
	if cause := interruptionOf(t.ctx); cause != nil {
		return endingFor(cause)
	}
	failure := failureFromPanic(recovered)
	if mismatch := wctx.mismatchBeforeJournalEnd(failure); mismatch != nil {
		return t.mismatchEnding(mismatch)
	}
	return failedEnding(failure)
}

func (t *turn) play() ending {
	if cause := interruptionOf(t.ctx); cause != nil {
		return endingFor(cause)
	}
	if t.isDraining() {
		return releasedEnding()
	}
	workflow, registered := t.worker.lookup(t.exec.WorkflowName)
	if !registered {
		return t.mismatchEnding(fmt.Errorf("%w: %q", ErrWorkflowNotRegistered, t.exec.WorkflowName))
	}
	journal, err := t.loadJournal()
	if err != nil {
		return endingFor(err)
	}
	t.agedAt = lastProgress(t.exec, journal)
	t.warnAboutAge()

	cfg := t.worker.cfg
	wctx := &WorkflowContext{
		ctx:     t.ctx,
		exec:    t.exec,
		journal: journal,
		turn:    t,
		clock:   cfg.Clock,
		codec:   cfg.Codec,
		logger:  t.logger,
		limits:  cfg.Limits,
	}
	output, err, unwound := wctx.runWorkflow(workflow, t.exec.Input)
	return t.endingOfWorkflow(wctx, output, err, unwound).afterRefusedCall(wctx.guard.callNotRepeatedByTheNextTurn())
}

func (t *turn) endingOfWorkflow(wctx *WorkflowContext, output []byte, err error, unwound any) ending {
	if unwound != nil {
		return t.endingForPanic(wctx, unwound)
	}
	cause := interruptionOf(t.ctx)
	if cause != nil && (err != nil || !errors.Is(cause, errShutdown)) {
		return endingFor(cause)
	}
	if mismatch := wctx.mismatchBeforeJournalEnd(err); mismatch != nil {
		return t.mismatchEnding(mismatch)
	}
	if err != nil {
		return failedEnding(err)
	}
	if err := t.worker.cfg.Limits.CheckPayload(PayloadOutput, t.exec.WorkflowName, output); err != nil {
		return failedEnding(err)
	}
	return completedEnding(output)
}

func (t *turn) settle(end ending) (storage.ExecutionStatus, error) {
	for end.commit != nil {
		status, err := t.commit(*end.commit)
		if err == nil {
			if end.commit.CountAttempt && status == storage.StatusFailed {
				t.worker.observer.poisonPillFound(PoisonPill{Execution: infoOf(t.exec), Attempt: t.attempt + 1, Err: end.err})
			}
			return status, end.err
		}
		t.logger.Error("camille: the store rejected the end of a turn", "status", end.commit.NewStatus, "rejection", err, "error", end.commit.Error)
		end = end.afterRejection(err)
	}
	t.logger.Warn("camille: turn ended without recording anything", "error", end.err)
	return t.exec.Status, end.err
}

func (t *turn) run() (leaseGone bool) {
	defer t.finish()
	observer, clock := t.worker.observer, t.worker.cfg.Clock
	start := clock.Now()
	observer.turnStarted(TurnStart{Execution: infoOf(t.exec)})
	status, err := t.settle(t.play())
	observer.turnEnded(TurnEnd{Execution: infoOf(t.exec), Status: status, Duration: clock.Now().Sub(start), Err: err})
	if status != storage.StatusRunning {
		return true
	}
	if isLeaseLoss(err) {
		t.lease.reportLoss(err)
		return true
	}
	return false
}

func (w *worker) beginTurn(claimed claimedExecution) *turn {
	exec := claimed.Execution
	logger := w.cfg.Logger.With("execution_id", exec.ID, "workflow", exec.WorkflowName, "lease_token", exec.LeaseToken)
	turnCtx, interrupt := context.WithCancelCause(w.working)
	leaseCtx, releaseLease := context.WithCancel(w.heartbeater.ctx)
	lease := &heldLease{
		ctx:         leaseCtx,
		executionID: exec.ID,
		token:       exec.LeaseToken,
		interrupt:   interrupt,
		logger:      logger,
		renewing:    make(chan struct{}, 1),
		extendedAt:  claimed.sentAt,
	}
	var reported sync.Once
	lease.reportLoss = func(err error) {
		reported.Do(func() { w.observer.leaseLost(LeaseLost{Execution: infoOf(exec), Err: err}) })
	}
	w.active.Add(1)
	w.heartbeater.watch(lease)
	return &turn{
		exec:     exec,
		version:  exec.Version,
		attempt:  exec.Attempt,
		agedAt:   exec.CreatedAt,
		ctx:      turnCtx,
		draining: w.accepting.Done(),
		worker:   w,
		lease:    lease,
		logger:   logger,
		finish: func() {
			w.active.Add(-1)
			releaseLease()
			interrupt(nil)
		},
	}
}

func waitWithin(done <-chan struct{}, limit time.Duration) bool {
	if limit > 0 {
		timer := time.NewTimer(limit)
		defer timer.Stop()
		select {
		case <-done:
			return true
		case <-timer.C:
		}
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}
