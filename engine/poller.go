package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/edmlovers/camille/storage"
)

type poller struct {
	storage      *workerStorage
	workerID     string
	queue        string
	leaseTTL     time.Duration
	pollInterval time.Duration
	workflows    func() []string
	logger       *slog.Logger
	wake         <-chan struct{}
	slots        chan struct{}
	claimed      chan<- storage.Execution
}

func (p *poller) run(accepting, working context.Context) {
	defer close(p.claimed)
	failures := 0
	for {
		reserved := p.reserveSlots(accepting)
		if reserved == 0 {
			return
		}
		claimed, err := p.claim(working, reserved)
		for range reserved - len(claimed) {
			p.slots <- struct{}{}
		}
		for _, claim := range claimed {
			p.claimed <- claim.Execution
		}
		if err != nil {
			failures++
			p.logger.Warn("camille: claiming executions failed", "error", err)
			if pause(accepting, p.storage.timing.backoffAfter(failures)) != nil {
				return
			}
			continue
		}
		failures = 0
		if len(claimed) < reserved && !p.waitForWork(accepting) {
			return
		}
	}
}

func (p *poller) claim(ctx context.Context, limit int) ([]storage.ClaimedExecution, error) {
	workflows := p.workflows()
	if len(workflows) == 0 {
		return nil, nil
	}
	return callStorage(ctx, p.storage, max(p.leaseTTL, minStorageCallTimeout), func(ctx context.Context) ([]storage.ClaimedExecution, error) {
		return p.storage.proto.ClaimExecutions(ctx, p.workerID, p.queue, workflows, p.leaseTTL, limit)
	})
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
