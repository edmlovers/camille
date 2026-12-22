package engine

import (
	"context"
	"log/slog"
	"time"
)

const recoverBatchSize = 100

type recoverer struct {
	storage *workerStorage
	queue   string
	logger  *slog.Logger
	wake    func()
}

func (r *recoverer) run(ctx context.Context) {
	failures := 0
	for {
		delay, err := r.advance(ctx)
		if err != nil {
			failures++
			delay = r.storage.timing.backoffAfter(failures)
			if ctx.Err() == nil {
				r.logger.Warn("camille: recovering expired leases failed", "error", err)
			}
		} else {
			failures = 0
		}
		if pause(ctx, delay) != nil {
			return
		}
	}
}

func (r *recoverer) advance(ctx context.Context) (time.Duration, error) {
	interval := r.storage.timing.recoverInterval
	if r.storage.health.untilSettled() > 0 {
		if err := r.storage.probe(ctx); err != nil {
			return 0, err
		}
		return min(interval, r.storage.health.untilSettled()), nil
	}
	recovered, err := r.recoverBatch(ctx)
	if err != nil {
		return 0, err
	}
	if recovered > 0 {
		r.wake()
	}
	if recovered >= recoverBatchSize {
		return 0, nil
	}
	return interval, nil
}

func (r *recoverer) recoverBatch(ctx context.Context) (int, error) {
	return callStorage(ctx, r.storage, r.storage.timing.renewTimeout, func(ctx context.Context) (int, error) {
		return r.storage.proto.RecoverExpired(ctx, r.queue, recoverBatchSize)
	})
}
