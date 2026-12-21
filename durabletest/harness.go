package durabletest

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage/memory"
)

// Harness is a deterministic in-memory test environment with a VirtualClock.
type Harness struct {
	T      testing.TB
	Clock  *VirtualClock
	Store  *memory.Store
	Engine *engine.Engine
	Client *sdk.Client
}

// New creates a Harness wired with a VirtualClock, memory.Store, embedded Engine, and Client.
func New(t testing.TB) *Harness {
	t.Helper()
	clock := NewVirtualClock(time.Time{})
	store := memory.New(clock)
	eng := engine.NewEmbedded(store, engine.Config{
		WorkerID:     "test-worker",
		Clock:        clock,
		LeaseTTL:     30 * time.Second,
		PollInterval: 10 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	client := sdk.NewClientFromEngine(eng)
	return &Harness{
		T:      t,
		Clock:  clock,
		Store:  store,
		Engine: eng,
		Client: client,
	}
}

// Register registers a typed workflow with the Harness's Engine.
func Register[In any, Out any](h *Harness, wf sdk.WorkflowDef[In, Out]) {
	sdk.Register(h.Engine, wf)
}

// Start starts a typed workflow execution via the Harness's Client.
func Start[In any, Out any](h *Harness, wf sdk.WorkflowDef[In, Out], input In, opts ...sdk.StartOption) sdk.ExecutionHandle[Out] {
	h.T.Helper()
	handle, err := sdk.Start(context.Background(), h.Client, wf, input, opts...)
	if err != nil {
		h.T.Fatalf("durabletest.Start(%s): %v", wf.Name(), err)
	}
	return handle
}

// Signal delivers a typed signal to execID via the Harness's Client.
func Signal[T any](h *Harness, execID string, signalID string, name string, payload T) {
	h.T.Helper()
	if err := sdk.Signal(context.Background(), h.Client, execID, signalID, name, payload); err != nil {
		h.T.Fatalf("durabletest.Signal(%s, %s): %v", execID, name, err)
	}
}

// Drain processes all currently runnable turns synchronously until idle.
func (h *Harness) Drain() int {
	h.T.Helper()
	total := 0
	for range 1000 {
		n, err := h.Engine.ProcessOnce(context.Background(), 16)
		if err != nil {
			h.T.Fatalf("durabletest.Drain: %v", err)
		}
		if n == 0 {
			return total
		}
		total += n
	}
	h.T.Fatalf("durabletest.Drain exceeded 1000 iterations (possible infinite loop)")
	return total
}

// Advance moves the VirtualClock forward by d and drains all newly runnable turns.
func (h *Harness) Advance(d time.Duration) int {
	h.T.Helper()
	h.Clock.Advance(d)
	return h.Drain()
}

// ExportJSON serializes an execution and its journal into the portable JSON format
// shared with `camille inspect --export` and ReplayFromJSON.
func (h *Harness) ExportJSON(execID string) []byte {
	h.T.Helper()
	ctx := context.Background()
	exec, err := h.Client.GetExecution(ctx, execID)
	if err != nil {
		h.T.Fatalf("ExportJSON GetExecution: %v", err)
	}
	journal, err := h.Client.LoadJournal(ctx, execID)
	if err != nil {
		h.T.Fatalf("ExportJSON LoadJournal: %v", err)
	}
	data, err := json.MarshalIndent(ExportedExecution{
		Execution: exec,
		Journal:   journal,
	}, "", "  ")
	if err != nil {
		h.T.Fatalf("ExportJSON marshal: %v", err)
	}
	return data
}
