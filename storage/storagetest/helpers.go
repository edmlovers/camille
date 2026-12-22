package storagetest

import (
	"context"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

const (
	testWorkflow = "wf"
	testLeaseTTL = 10 * time.Second
)

func createExecution(t *testing.T, store storage.Store, exec storage.Execution) storage.Execution {
	t.Helper()
	if exec.WorkflowName == "" {
		exec.WorkflowName = testWorkflow
	}
	stored, created, err := store.CreateExecution(context.Background(), exec)
	if err != nil || !created {
		t.Fatalf("CreateExecution(%q): created=%v err=%v", exec.ID, created, err)
	}
	return stored
}

func claimOne(t *testing.T, store storage.Store, workerID string) storage.Execution {
	t.Helper()
	claimed, err := store.ClaimExecutions(context.Background(), workerID, storage.DefaultQueue, []string{testWorkflow}, testLeaseTTL, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected %s to claim 1 execution, got %d err=%v", workerID, len(claimed), err)
	}
	return claimed[0].Execution
}

func expectNothingClaimable(t *testing.T, store storage.Store) {
	t.Helper()
	claimed, err := store.ClaimExecutions(context.Background(), "idle-worker", storage.DefaultQueue, []string{testWorkflow}, testLeaseTTL, 1)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("expected nothing claimable, got %d err=%v", len(claimed), err)
	}
}

func recoverExpired(t *testing.T, store storage.Store, want int) {
	t.Helper()
	recovered, err := store.RecoverExpired(context.Background(), storage.DefaultQueue, 100)
	if err != nil || recovered != want {
		t.Fatalf("expected RecoverExpired to recover %d, got %d err=%v", want, recovered, err)
	}
}

func getExecution(t *testing.T, store storage.Store, execID string) storage.Execution {
	t.Helper()
	exec, err := store.GetExecution(context.Background(), execID)
	if err != nil {
		t.Fatalf("GetExecution(%q): %v", execID, err)
	}
	return exec
}

func loadJournal(t *testing.T, store storage.Store, execID string) []storage.JournalEvent {
	t.Helper()
	journal, err := store.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatalf("LoadJournal(%q): %v", execID, err)
	}
	return journal
}
