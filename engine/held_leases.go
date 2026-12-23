package engine

import (
	"sync"

	"github.com/edmlovers/camille/storage"
)

type heldClaim struct {
	token     int64
	unsettled bool
}

type heldLeases struct {
	mu     sync.Mutex
	claims map[string]heldClaim
}

func (h *heldLeases) add(exec storage.Execution) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.claims[exec.ID] = heldClaim{token: exec.LeaseToken}
}

func (h *heldLeases) remove(exec storage.Execution) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.claims[exec.ID].token == exec.LeaseToken {
		delete(h.claims, exec.ID)
	}
}

func (h *heldLeases) endUnsettled(exec storage.Execution) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.claims[exec.ID].token == exec.LeaseToken {
		h.claims[exec.ID] = heldClaim{token: exec.LeaseToken, unsettled: true}
	}
}

func (h *heldLeases) unsettled() []storage.Execution {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ended []storage.Execution
	for id, claim := range h.claims {
		if claim.unsettled {
			ended = append(ended, storage.Execution{ID: id, LeaseToken: claim.token})
		}
	}
	return ended
}

func (h *heldLeases) contains(exec storage.Execution) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	claim, held := h.claims[exec.ID]
	return held && claim.token == exec.LeaseToken
}
