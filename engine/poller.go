package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

type heldLeases struct {
	mu     sync.Mutex
	tokens map[string]int64
}

func (h *heldLeases) add(exec storage.Execution) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tokens[exec.ID] = exec.LeaseToken
}

func (h *heldLeases) remove(exec storage.Execution) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tokens[exec.ID] == exec.LeaseToken {
		delete(h.tokens, exec.ID)
	}
}

func (h *heldLeases) contains(exec storage.Execution) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	token, held := h.tokens[exec.ID]
	return held && token == exec.LeaseToken
}

type poller struct {
	storage      *workerStorage
	leaseOwner   string
	queue        string
	leaseTTL     time.Duration
	pollInterval time.Duration
	workflows    func() []string
	logger       *slog.Logger
	wake         <-chan struct{}
	slots        chan struct{}
	held         *heldLeases
	claimed      chan<- storage.Execution

	claimOutcomeUnknown bool
}

func (p *poller) run(accepting, working context.Context) {
	defer close(p.claimed)
	p.pollUntilStopped(accepting, working)
	if p.claimOutcomeUnknown {
		if _, err := p.dispatch(p.reserveSlots(working), func(limit int) ([]storage.Execution, error) {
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
		dispatched, err := p.dispatch(reserved, func(limit int) ([]storage.Execution, error) {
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

func (p *poller) dispatch(reserved int, acquire func(limit int) ([]storage.Execution, error)) (int, error) {
	executions, err := acquire(reserved)
	for range reserved - len(executions) {
		p.slots <- struct{}{}
	}
	for _, exec := range executions {
		p.held.add(exec)
		p.claimed <- exec
	}
	return len(executions), err
}

func (p *poller) acquire(ctx context.Context, limit int) ([]storage.Execution, error) {
	if p.claimOutcomeUnknown {
		executions, err := p.unansweredClaims(ctx, limit)
		if err != nil || len(executions) > 0 {
			return executions, err
		}
	}
	return p.claim(ctx, limit)
}

func (p *poller) claim(ctx context.Context, limit int) ([]storage.Execution, error) {
	workflows := p.workflows()
	if len(workflows) == 0 {
		return nil, nil
	}
	claimed, err := callStorage(ctx, p.storage, max(p.leaseTTL, minStorageCallTimeout), func(ctx context.Context) ([]storage.ClaimedExecution, error) {
		return p.storage.proto.ClaimExecutions(ctx, p.leaseOwner, p.queue, workflows, p.leaseTTL, limit)
	})
	p.claimOutcomeUnknown = storage.IsTransient(err)
	executions := make([]storage.Execution, len(claimed))
	for i, claim := range claimed {
		executions[i] = claim.Execution
	}
	return executions, err
}

func (p *poller) unansweredClaims(ctx context.Context, limit int) ([]storage.Execution, error) {
	if limit == 0 {
		return nil, context.Cause(ctx)
	}
	running, err := callStorage(ctx, p.storage, p.storage.timing.callTimeout, func(ctx context.Context) ([]storage.Execution, error) {
		return p.storage.proto.ListExecutions(ctx, storage.ListExecutionsFilter{Queue: p.queue, Status: storage.StatusRunning})
	})
	if err != nil {
		return nil, err
	}
	var unanswered []storage.Execution
	for _, candidate := range running {
		if candidate.LeaseOwner != p.leaseOwner || p.held.contains(candidate) {
			continue
		}
		if len(unanswered) == limit {
			return unanswered, nil
		}
		current, err := callStorage(ctx, p.storage, p.storage.timing.callTimeout, func(ctx context.Context) (storage.Execution, error) {
			return p.storage.proto.GetExecution(ctx, candidate.ID)
		})
		if storage.IsTransient(err) {
			return unanswered, err
		}
		if err == nil && current.Status == storage.StatusRunning && current.LeaseToken == candidate.LeaseToken {
			unanswered = append(unanswered, current)
		}
	}
	p.claimOutcomeUnknown = false
	return unanswered, nil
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
