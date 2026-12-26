package engine

import (
	"context"
	"log/slog"
	"time"
)

const recoverBatchSize = 100

type recoverer struct {
	storage *workerStorage
	logger  *slog.Logger
	wake    func()

	nextRecovery time.Time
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
	timing, health := r.storage.timing, r.storage.health
	if health.untilProbeIsDue(timing.probeInterval) == 0 {
		if err := r.storage.probe(ctx); err != nil {
			return 0, err
		}
	}
	wait := max(health.untilSettled(), time.Until(r.nextRecovery))
	if wait > 0 {
		return min(wait, max(health.untilProbeIsDue(timing.probeInterval), time.Millisecond)), nil
	}
	recovered, err := r.storage.recoverExpired(ctx)
	if err != nil {
		return 0, err
	}
	if len(recovered) > 0 {
		r.wake()
	}
	if len(recovered) >= recoverBatchSize {
		return 0, nil
	}
	r.nextRecovery = time.Now().Add(timing.recoverInterval)
	return health.untilProbeIsDue(timing.probeInterval), nil
}
