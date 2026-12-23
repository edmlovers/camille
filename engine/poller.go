package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/edmlovers/camille/storage"
)

type poller struct {
	storage      *workerStorage
	pollInterval time.Duration
	workflows    func() []string
	logger       *slog.Logger
	wake         <-chan struct{}
	slots        chan struct{}
	held         *heldLeases
	claimed      chan<- claimedExecution

	claimOutcomeUnknown bool
	nextCleanup         time.Time
}

func (p *poller) run(accepting, working context.Context) {
	defer close(p.claimed)
	p.pollUntilStopped(accepting, working)
	if p.claimOutcomeUnknown {
		if _, err := p.dispatch(p.reserveSlots(working), func(limit int) ([]claimedExecution, error) {
			return p.unansweredClaims(working, limit)
		}); err != nil {
			p.logger.Warn("camille: could not release executions claimed during shutdown", "error", err)
		}
	}
}

func (p *poller) pollUntilStopped(accepting, working context.Context) {
	failures := 0
	for {
		reserved := p.reserveSlots(accepting)
		if reserved == 0 {
			return
		}
		p.forgetLostClaims(working)
		dispatched, err := p.dispatch(reserved, func(limit int) ([]claimedExecution, error) {
			return p.acquire(working, limit)
		})
		if err != nil {
			failures++
			p.logger.Warn("camille: claiming executions failed", "error", err)
			if pause(accepting, p.storage.timing.backoffAfter(failures)) != nil {
				return
			}
			continue
		}
		failures = 0
		if dispatched < reserved && !p.waitForWork(accepting) {
			return
		}
	}
}

func (p *poller) dispatch(reserved int, acquire func(limit int) ([]claimedExecution, error)) (int, error) {
	executions, err := acquire(reserved)
	for range reserved - len(executions) {
		p.slots <- struct{}{}
	}
	for _, exec := range executions {
		p.held.add(exec.Execution)
		p.claimed <- exec
	}
	return len(executions), err
}

func (p *poller) acquire(ctx context.Context, limit int) ([]claimedExecution, error) {
	if p.claimOutcomeUnknown {
		executions, err := p.unansweredClaims(ctx, limit)
		if err != nil || len(executions) > 0 {
			return executions, err
		}
	}
	return p.claim(ctx, limit)
}

func (p *poller) claim(ctx context.Context, limit int) ([]claimedExecution, error) {
	executions, err := p.storage.claim(ctx, p.workflows(), limit)
	p.claimOutcomeUnknown = storage.IsTransient(err)
	return executions, err
}

func (p *poller) unansweredClaims(ctx context.Context, limit int) ([]claimedExecution, error) {
	if limit == 0 {
		return nil, context.Cause(ctx)
	}
	running, err := callStorage(ctx, p.storage, p.storage.timing.callTimeout, func(ctx context.Context) ([]storage.Execution, error) {
		return p.storage.proto.ListExecutions(ctx, storage.ListExecutionsFilter{Queue: p.storage.queue, Status: storage.StatusRunning})
	})
	if err != nil {
		return nil, err
	}
	var unanswered []claimedExecution
	for _, candidate := range running {
		if candidate.LeaseOwner != p.storage.leaseOwner || p.held.contains(candidate) {
			continue
		}
		if len(unanswered) == limit {
			return unanswered, nil
		}
		claim, confirmed, err := p.confirmClaim(ctx, candidate)
		if storage.IsTransient(err) {
			return unanswered, err
		}
		if confirmed {
			unanswered = append(unanswered, claim)
		}
	}
	p.claimOutcomeUnknown = false
	return unanswered, nil
}

func (p *poller) confirmClaim(ctx context.Context, candidate storage.Execution) (claim claimedExecution, confirmed bool, err error) {
	sentAt := time.Now()
	_, err = callStorage(ctx, p.storage, p.storage.timing.renewTimeout, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, p.storage.proto.RenewLease(ctx, candidate.ID, candidate.LeaseToken, p.storage.leaseTTL)
	})
	if err != nil && !errors.Is(err, storage.ErrExecutionCanceled) {
		return claimedExecution{}, false, err
	}
	current, err := callStorage(ctx, p.storage, p.storage.timing.callTimeout, func(ctx context.Context) (storage.Execution, error) {
		return p.storage.proto.GetExecution(ctx, candidate.ID)
	})
	confirmed = err == nil && current.IsLeasedUnder(candidate.LeaseToken) && current.LeaseOwner == p.storage.leaseOwner
	return claimedExecution{Execution: current, sentAt: sentAt}, confirmed, err
}

func (p *poller) forgetLostClaims(ctx context.Context) {
	if time.Now().Before(p.nextCleanup) {
		return
	}
	p.nextCleanup = time.Now().Add(p.storage.leaseTTL)
	for _, exec := range p.held.unsettled() {
		current, err := callStorage(ctx, p.storage, p.storage.timing.callTimeout, func(ctx context.Context) (storage.Execution, error) {
			return p.storage.proto.GetExecution(ctx, exec.ID)
		})
		if storage.IsTransient(err) {
			return
		}
		if errors.Is(err, storage.ErrNotFound) || err == nil && !current.IsLeasedUnder(exec.LeaseToken) {
			p.held.remove(exec)
		}
	}
}

func (p *poller) reserveSlots(ctx context.Context) int {
	if ctx.Err() != nil {
		return 0
	}
	select {
	case <-p.slots:
	case <-ctx.Done():
		return 0
	}
	reserved := 1
	for {
		select {
		case <-p.slots:
			reserved++
		default:
			return reserved
		}
	}
}

func (p *poller) waitForWork(ctx context.Context) bool {
	timer := time.NewTimer(p.pollInterval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-p.wake:
		return true
	case <-ctx.Done():
		return false
	}
}
