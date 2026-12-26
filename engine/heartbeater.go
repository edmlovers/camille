package engine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/edmlovers/camille/storage"
)

type heldLease struct {
	ctx         context.Context
	executionID string
	token       int64
	interrupt   context.CancelCauseFunc
	logger      *slog.Logger
	renewing    chan struct{}
	reportLoss  func(error)
	releasing   atomic.Bool

	mu         sync.Mutex
	extendedAt time.Time
}

func (l *heldLease) extendedSince(sentAt time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sentAt.After(l.extendedAt) {
		l.extendedAt = sentAt
	}
}

func (l *heldLease) refused(err error) {
	l.interrupt(err)
	if isLeaseLoss(err) && !l.releasing.Load() {
		l.reportLoss(err)
	}
}

func isLeaseLoss(err error) bool {
	return errors.Is(err, storage.ErrStaleLease) || errors.Is(err, storage.ErrNotFound)
}

func (l *heldLease) age() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Since(l.extendedAt)
}

type heartbeater struct {
	ctx      context.Context
	storage  *workerStorage
	leaseTTL time.Duration
	starting chan *heldLease
}

func newHeartbeater(ctx context.Context, store *workerStorage, leaseTTL time.Duration) *heartbeater {
	return &heartbeater{
		ctx:      ctx,
		storage:  store,
		leaseTTL: leaseTTL,
		starting: make(chan *heldLease),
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

func (h *heartbeater) watch(lease *heldLease) {
	select {
	case h.starting <- lease:
	case <-h.ctx.Done():
	}
}

func (h *heartbeater) renew(ctx context.Context, lease *heldLease, olderThan time.Duration) error {
	select {
	case lease.renewing <- struct{}{}:
		defer func() { <-lease.renewing }()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	if lease.age() < olderThan {
		return nil
	}
	sentAt := time.Now()
	err := h.storage.renew(ctx, lease.executionID, lease.token)
	if err == nil {
		lease.extendedSince(sentAt)
	}
	return err
}

func (h *heartbeater) keepAlive(lease *heldLease) {
	timing := h.storage.timing
	delay := timing.renewInterval - lease.age()
	failures := 0
	for pause(lease.ctx, delay) == nil {
		err := h.renew(lease.ctx, lease, 0)
		switch {
		case lease.ctx.Err() != nil:
			return
		case err == nil:
			failures = 0
			delay = timing.renewInterval
		case mayStillBeRenewed(err):
			failures++
			delay = timing.renewBackoffAfter(failures)
			lease.logger.Warn("camille: lease renewal failed, retrying", "error", err)
		default:
			lease.refused(err)
			return
		}
	}
}

func (h *heartbeater) confirm(ctx context.Context, lease *heldLease) error {
	timing := h.storage.timing
	for failures := 0; lease.age() >= timing.confirmAfter; {
		err := h.renew(ctx, lease, timing.confirmAfter)
		switch {
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case err == nil:
		case mayStillBeRenewed(err):
			failures++
			lease.logger.Warn("camille: waiting to renew an old lease before running a step", "error", err)
			if err := pause(ctx, timing.renewBackoffAfter(failures)); err != nil {
				return err
			}
		default:
			lease.refused(err)
			return err
		}
	}
	return nil
}

func mayStillBeRenewed(err error) bool {
	return storage.IsTransient(err) || errors.Is(err, storage.ErrPermanent)
}
