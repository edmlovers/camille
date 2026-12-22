package engine

import (
	"sync"

	"github.com/edmlovers/camille/storage"
)

type runner struct {
	worker  *worker
	slots   chan<- struct{}
	claimed <-chan storage.Execution
}

func (r *runner) run() {
	var turns sync.WaitGroup
	defer turns.Wait()
	for exec := range r.claimed {
		turns.Go(func() {
			defer func() { r.slots <- struct{}{} }()
			r.worker.beginTurn(exec).run()
		})
	}
}
