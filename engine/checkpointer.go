package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/edmlovers/camille/storage"
)

type checkpointReply struct {
	result storage.CommitTurnResult
	err    error
}

type checkpointRequest struct {
	commit storage.CommitTurnRequest
	logger *slog.Logger
	reply  chan checkpointReply
}

type retryingCheckpoints struct {
	mu     sync.Mutex
	sentAt map[string]time.Time
}

func (r *retryingCheckpoints) add(commitID string, sentAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sentAt[commitID] = sentAt
}

func (r *retryingCheckpoints) remove(commitID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sentAt, commitID)
}

func (r *retryingCheckpoints) summary() (count int, oldest time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, sentAt := range r.sentAt {
		oldest = max(oldest, time.Since(sentAt))
	}
	return len(r.sentAt), oldest
}

type checkpointer struct {
	ctx      context.Context
	retrying *retryingCheckpoints
	storage  *workerStorage
	requests chan checkpointRequest
	stop     chan struct{}
}

func newCheckpointer(ctx context.Context, store *workerStorage) *checkpointer {
	return &checkpointer{
		ctx:      ctx,
		retrying: &retryingCheckpoints{sentAt: make(map[string]time.Time)},
		storage:  store,
		requests: make(chan checkpointRequest),
		stop:     make(chan struct{}),
	}
}

func (c *checkpointer) run() {
	var writes sync.WaitGroup
	defer writes.Wait()
	for {
		select {
		case req := <-c.requests:
			writes.Go(func() { c.persist(req) })
		case <-c.stop:
			return
		}
	}
}

func (c *checkpointer) persist(req checkpointRequest) {
	sentAt := time.Now()
	defer c.retrying.remove(req.commit.CommitID)
	result, err := c.storage.commit(c.ctx, req.logger, req.commit, func() { c.retrying.add(req.commit.CommitID, sentAt) })
	req.reply <- checkpointReply{result: result, err: err}
}

func (c *checkpointer) submit(commit storage.CommitTurnRequest, logger *slog.Logger) (storage.CommitTurnResult, error) {
	req := checkpointRequest{commit: commit, logger: logger, reply: make(chan checkpointReply, 1)}
	select {
	case c.requests <- req:
	case <-c.ctx.Done():
		return storage.CommitTurnResult{}, context.Cause(c.ctx)
	}
	reply := <-req.reply
	return reply.result, reply.err
}
