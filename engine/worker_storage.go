package engine

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

type storageHealth struct {
	gapLimit   time.Duration
	settleTime time.Duration
	observer   *observer

	mu           sync.Mutex
	lastWrite    time.Time
	healthySince time.Time
	acknowledged time.Time
	failingSince time.Time
	reported     bool
}

func (h *storageHealth) recordDurableWrite(sentAt time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.reported {
		h.observer.storageRestored(now.Sub(h.failingSince))
	}
	h.acknowledged, h.failingSince, h.reported = now, time.Time{}, false
	if h.isInterruptedLocked(now) {
		h.healthySince = now
	}
	if sentAt.After(h.lastWrite) {
		h.lastWrite = sentAt
	}
}

func (h *storageHealth) recordFailedWrite(sentAt time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failingSince.IsZero() {
		h.failingSince = sentAt
		if h.acknowledged.After(sentAt) {
			h.failingSince = h.acknowledged
		}
	}
	if unavailableFor := h.unavailableForLocked(time.Now()); unavailableFor > 0 && !h.reported {
		h.reported = true
		h.observer.storageUnavailable(unavailableFor)
	}
}

func (h *storageHealth) unavailableFor() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unavailableForLocked(time.Now())
}

func (h *storageHealth) unavailableForLocked(now time.Time) time.Duration {
	if h.failingSince.IsZero() || now.Sub(h.failingSince) <= h.gapLimit {
		return 0
	}
	return now.Sub(h.failingSince)
}

func (h *storageHealth) isInterruptedLocked(now time.Time) bool {
	return h.lastWrite.IsZero() || now.Sub(h.lastWrite) > h.gapLimit
}

func (h *storageHealth) untilProbeIsDue(interval time.Duration) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lastWrite.IsZero() {
		return 0
	}
	return max(0, interval-time.Since(h.lastWrite))
}

func (h *storageHealth) untilSettled() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.isInterruptedLocked(now) {
		return h.settleTime
	}
	return max(0, h.settleTime-now.Sub(h.healthySince))
}

type workerStorage struct {
	proto      protocol.EngineProtocol
	leaseOwner string
	queue      string
	leaseTTL   time.Duration
	health     *storageHealth
	timing     storageTiming
	observer   *observer
}

func (c Config) newLeaseOwner() string {
	return c.WorkerID + "-" + rand.Text()
}

func newWorkerStorage(proto protocol.EngineProtocol, cfg Config, observer *observer) *workerStorage {
	return &workerStorage{
		proto:      proto,
		leaseOwner: cfg.newLeaseOwner(),
		queue:      cfg.Queue,
		leaseTTL:   cfg.LeaseTTL,
		health:     &storageHealth{gapLimit: cfg.LeaseTTL / 3, settleTime: cfg.LeaseTTL, observer: observer},
		timing:     newStorageTiming(cfg.LeaseTTL),
		observer:   observer,
	}
}

func callStorage[T any](ctx context.Context, timeout time.Duration, call func(context.Context) (T, error)) (T, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(callCtx)
}

func recordingWrites[T any](s *workerStorage, wrote func(T) bool, call func(context.Context) (T, error)) func(context.Context) (T, error) {
	return func(ctx context.Context) (T, error) {
		sentAt := time.Now()
		result, err := call(ctx)
		canceledByCaller := errors.Is(ctx.Err(), context.Canceled)
		if err == nil && wrote(result) {
			s.health.recordDurableWrite(sentAt)
		} else if storage.IsTransient(err) && !canceledByCaller {
			s.health.recordFailedWrite(sentAt)
		}
		return result, err
	}
}

func always[T any](T) bool { return true }

func untilAnswered[T any](ctx context.Context, s *workerStorage, logger *slog.Logger, operation string, call func(context.Context) (T, error)) (T, error) {
	var none T
	for try := 1; ; try++ {
		if ctx.Err() != nil {
			return none, context.Cause(ctx)
		}
		result, err := callStorage(ctx, s.timing.callTimeoutFor(try), call)
		if !storage.IsTransient(err) {
			return result, err
		}
		if ctx.Err() != nil {
			return none, context.Cause(ctx)
		}
		logger.Warn("camille: storage call failed, retrying", "operation", operation, "try", try, "error", err)
		if err := pause(ctx, s.timing.backoffAfter(try)); err != nil {
			return none, err
		}
	}
}

func (s *workerStorage) recoverExpired(ctx context.Context) ([]storage.RecoveredExecution, error) {
	recoveredAny := func(recovered []storage.RecoveredExecution) bool { return len(recovered) > 0 }
	recovered, err := callStorage(ctx, s.timing.callTimeout, recordingWrites(s, recoveredAny, func(ctx context.Context) ([]storage.RecoveredExecution, error) {
		return s.proto.RecoverExpired(ctx, s.queue, recoverBatchSize)
	}))
	s.observer.leasesRecovered(recovered)
	return recovered, err
}

func (s *workerStorage) measureBacklog(ctx context.Context) ([]storage.WorkflowBacklog, error) {
	return callStorage(ctx, s.timing.callTimeout, func(ctx context.Context) ([]storage.WorkflowBacklog, error) {
		return s.proto.MeasureBacklog(ctx, s.queue, BacklogCountLimit)
	})
}

type claimedExecution struct {
	storage.Execution
	sentAt time.Time
}

func (s *workerStorage) claim(ctx context.Context, workflows []string, limit int) ([]claimedExecution, error) {
	if len(workflows) == 0 {
		return nil, nil
	}
	sentAt := time.Now()
	claimedAny := func(claimed []storage.ClaimedExecution) bool { return len(claimed) > 0 }
	claimed, err := callStorage(ctx, max(s.leaseTTL, minStorageCallTimeout), recordingWrites(s, claimedAny, func(ctx context.Context) ([]storage.ClaimedExecution, error) {
		return s.proto.ClaimExecutions(ctx, s.leaseOwner, s.queue, workflows, s.leaseTTL, limit)
	}))
	executions := make([]claimedExecution, len(claimed))
	for i, claim := range claimed {
		executions[i] = claimedExecution{Execution: claim.Execution, sentAt: sentAt}
	}
	return executions, err
}

func (s *workerStorage) commit(ctx context.Context, logger *slog.Logger, req storage.CommitTurnRequest, unanswered func()) (storage.CommitTurnResult, error) {
	return untilAnswered(ctx, s, logger, "CommitTurn", recordingWrites(s, always, func(ctx context.Context) (storage.CommitTurnResult, error) {
		result, err := s.proto.CommitTurn(ctx, req)
		if storage.IsTransient(err) {
			unanswered()
		}
		return result, err
	}))
}

func (s *workerStorage) renew(ctx context.Context, execID string, token int64) error {
	_, err := callStorage(ctx, s.timing.renewTimeout, recordingWrites(s, always, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.proto.RenewLease(ctx, execID, token, s.leaseTTL)
	}))
	return err
}

func (s *workerStorage) probe(ctx context.Context) error {
	_, err := callStorage(ctx, s.timing.probeTimeout, recordingWrites(s, always, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.proto.Probe(ctx)
	}))
	return err
}
