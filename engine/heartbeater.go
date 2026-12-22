package engine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

type heldLease struct {
	ctx         context.Context
	executionID string
	token       int64
	interrupt   context.CancelCauseFunc
	logger      *slog.Logger
}

type heartbeater struct {
	ctx      context.Context
	storage  *workerStorage
	leaseTTL time.Duration
	starting chan heldLease
}

func newHeartbeater(ctx context.Context, store *workerStorage, leaseTTL time.Duration) *heartbeater {
	return &heartbeater{
		ctx:      ctx,
		storage:  store,
		leaseTTL: leaseTTL,
		starting: make(chan heldLease),
	}
}

func (h *heartbeater) run() {
	var renewals sync.WaitGroup
	defer renewals.Wait()
	for {
		select {
		case lease := <-h.starting:
			renewals.Go(func() { h.keepAlive(lease) })
		case <-h.ctx.Done():
			return
		}
	}
}

func (h *heartbeater) watch(lease heldLease) {
	select {
	case h.starting <- lease:
	case <-h.ctx.Done():
	}
}

func (h *heartbeater) keepAlive(lease heldLease) {
	timing := h.storage.timing
	delay := timing.renewInterval
	failures := 0
	for pause(lease.ctx, delay) == nil {
		_, err := callStorage(lease.ctx, h.storage, timing.renewTimeout, func(ctx context.Context) (struct{}, error) {
			return struct{}{}, h.storage.proto.RenewLease(ctx, lease.executionID, lease.token, h.leaseTTL)
		})
		switch {
		case lease.ctx.Err() != nil:
			return
		case err == nil:
			failures = 0
			delay = timing.renewInterval
		case storage.IsTransient(err) || errors.Is(err, storage.ErrPermanent):
			failures++
			delay = timing.backoffAfter(failures)
			lease.logger.Warn("camille: lease renewal failed, retrying", "error", err)
		default:
			lease.interrupt(err)
			return
		}
	}
}
