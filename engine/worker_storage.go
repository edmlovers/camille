package engine

import (
	"context"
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
	proto  protocol.EngineProtocol
	health *storageHealth
	timing storageTiming
}

func newWorkerStorage(proto protocol.EngineProtocol, leaseTTL time.Duration) *workerStorage {
	return &workerStorage{
		proto:  proto,
		health: &storageHealth{gapLimit: leaseTTL / 3, settleTime: leaseTTL},
		timing: newStorageTiming(leaseTTL),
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

func (s *workerStorage) probe(ctx context.Context) error {
	_, err := callStorage(ctx, s, s.timing.renewTimeout, func(ctx context.Context) (storage.Execution, error) {
		return s.proto.GetExecution(ctx, probeExecutionID)
	})
	if storage.IsTransient(err) {
		return err
	}
	return nil
}
