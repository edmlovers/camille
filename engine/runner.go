package engine

import "sync"

type runner struct {
	worker  *worker
	slots   chan<- struct{}
	held    *heldLeases
	claimed <-chan claimedExecution
}

func (r *runner) run() {
	var turns sync.WaitGroup
	defer turns.Wait()
	for exec := range r.claimed {
		turns.Go(func() {
			leaseGone := false
			defer func() {
				if leaseGone {
					r.held.remove(exec.Execution)
				} else {
					r.held.endUnsettled(exec.Execution)
				}
				r.slots <- struct{}{}
			}()
			leaseGone = r.worker.beginTurn(exec).run()
		})
	}
}
