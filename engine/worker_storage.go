package engine

import (
	"context"
	"crypto/rand"
	"log/slog"
	"sync"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
)

type storageHealth struct {
	gapLimit   time.Duration
	settleTime time.Duration

	mu           sync.Mutex
	lastWrite    time.Time
	healthySince time.Time
}

func (h *storageHealth) recordDurableWrite(sentAt time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.isInterruptedLocked(now) {
		h.healthySince = now
	}
	if sentAt.After(h.lastWrite) {
		h.lastWrite = sentAt
	}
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
}

func (c Config) newLeaseOwner() string {
	return c.WorkerID + "-" + rand.Text()
}

func newWorkerStorage(proto protocol.EngineProtocol, cfg Config) *workerStorage {
	return &workerStorage{
		proto:      proto,
		leaseOwner: cfg.newLeaseOwner(),
		queue:      cfg.Queue,
		leaseTTL:   cfg.LeaseTTL,
		health:     &storageHealth{gapLimit: cfg.LeaseTTL / 3, settleTime: cfg.LeaseTTL},
		timing:     newStorageTiming(cfg.LeaseTTL),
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
		if err == nil && wrote(result) {
			s.health.recordDurableWrite(sentAt)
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

func (s *workerStorage) recoverExpired(ctx context.Context) (int, error) {
	recoveredAny := func(recovered int) bool { return recovered > 0 }
	return callStorage(ctx, s.timing.callTimeout, recordingWrites(s, recoveredAny, func(ctx context.Context) (int, error) {
		return s.proto.RecoverExpired(ctx, s.queue, recoverBatchSize)
	}))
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

func (s *workerStorage) commit(ctx context.Context, logger *slog.Logger, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	return untilAnswered(ctx, s, logger, "CommitTurn", recordingWrites(s, always, func(ctx context.Context) (storage.CommitTurnResult, error) {
		return s.proto.CommitTurn(ctx, req)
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
