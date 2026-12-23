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

const probeExecutionID = "camille-storage-probe"

type storageHealth struct {
	gapLimit   time.Duration
	settleTime time.Duration

	mu           sync.Mutex
	lastSuccess  time.Time
	healthySince time.Time
}

func (h *storageHealth) observe(err error) {
	if storage.IsTransient(err) || errors.Is(err, storage.ErrPermanent) {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.lastSuccess.IsZero() || now.Sub(h.lastSuccess) > h.gapLimit {
		h.healthySince = now
	}
	h.lastSuccess = now
}

func (h *storageHealth) untilSettled() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.lastSuccess.IsZero() || now.Sub(h.lastSuccess) > h.gapLimit {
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

func callStorage[T any](ctx context.Context, s *workerStorage, timeout time.Duration, call func(context.Context) (T, error)) (T, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := call(callCtx)
	s.health.observe(err)
	return result, err
}

func untilAnswered[T any](ctx context.Context, s *workerStorage, logger *slog.Logger, operation string, call func(context.Context) (T, error)) (T, error) {
	var none T
	for try := 1; ; try++ {
		if ctx.Err() != nil {
			return none, context.Cause(ctx)
		}
		result, err := callStorage(ctx, s, s.timing.callTimeoutFor(try), call)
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
	return callStorage(ctx, s, s.timing.callTimeout, func(ctx context.Context) (int, error) {
		return s.proto.RecoverExpired(ctx, s.queue, recoverBatchSize)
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
	claimed, err := callStorage(ctx, s, max(s.leaseTTL, minStorageCallTimeout), func(ctx context.Context) ([]storage.ClaimedExecution, error) {
		return s.proto.ClaimExecutions(ctx, s.leaseOwner, s.queue, workflows, s.leaseTTL, limit)
	})
	executions := make([]claimedExecution, len(claimed))
	for i, claim := range claimed {
		executions[i] = claimedExecution{Execution: claim.Execution, sentAt: sentAt}
	}
	return executions, err
}

func (s *workerStorage) probe(ctx context.Context) error {
	_, err := callStorage(ctx, s, s.timing.renewTimeout, func(ctx context.Context) (storage.Execution, error) {
		return s.proto.GetExecution(ctx, probeExecutionID)
	})
	if storage.IsTransient(err) {
		return err
	}
	return nil
}
