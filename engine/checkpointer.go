package engine

import (
	"context"
	"log/slog"
	"sync"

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

type checkpointer struct {
	ctx      context.Context
	storage  *workerStorage
	requests chan checkpointRequest
	stop     chan struct{}
}

func newCheckpointer(ctx context.Context, store *workerStorage) *checkpointer {
	return &checkpointer{
		ctx:      ctx,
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
	result, err := untilAnswered(c.ctx, c.storage, req.logger, "CommitTurn", func(ctx context.Context) (storage.CommitTurnResult, error) {
		return c.storage.proto.CommitTurn(ctx, req.commit)
	})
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
