package storagetest

import (
	"context"
	"errors"
	"fmt"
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

func claimOne(t *testing.T, store storage.Store, leaseOwner string) storage.Execution {
	t.Helper()
	claimed, err := store.ClaimExecutions(context.Background(), leaseOwner, storage.DefaultQueue, []string{testWorkflow}, testLeaseTTL, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected %s to claim 1 execution, got %d err=%v", leaseOwner, len(claimed), err)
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
	if err != nil || len(recovered) != want {
		t.Fatalf("expected RecoverExpired to recover %d, got %+v err=%v", want, recovered, err)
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

func stepCompleted(seq int64) storage.JournalEvent {
	return storage.JournalEvent{Seq: seq, Type: storage.EventStepCompleted, StepKey: fmt.Sprintf("step-%d", seq), Payload: []byte(`1`)}
}

func checkpointRequest(held storage.Execution, commitID string, events ...storage.JournalEvent) storage.CommitTurnRequest {
	return storage.CommitTurnRequest{
		ExecutionID:     held.ID,
		CommitID:        commitID,
		LeaseToken:      held.LeaseToken,
		ExpectedVersion: held.Version,
		NewStatus:       storage.StatusRunning,
		KeepLease:       true,
		LeaseTTL:        testLeaseTTL,
		Events:          events,
	}
}

func releaseRequest(held storage.Execution, commitID string) storage.CommitTurnRequest {
	return storage.CommitTurnRequest{
		ExecutionID:     held.ID,
		CommitID:        commitID,
		LeaseToken:      held.LeaseToken,
		ExpectedVersion: held.Version,
		NewStatus:       storage.StatusPending,
	}
}

func mustCommit(t *testing.T, store storage.Store, req storage.CommitTurnRequest) storage.CommitTurnResult {
	t.Helper()
	res, err := store.CommitTurn(context.Background(), req)
	if err != nil {
		t.Fatalf("CommitTurn(%s): %v", req.CommitID, err)
	}
	return res
}

func mustDeliver(t *testing.T, store storage.Store, execID string, sig storage.Signal) {
	t.Helper()
	if err := store.DeliverSignal(context.Background(), execID, sig); err != nil {
		t.Fatalf("DeliverSignal(%s): %v", sig.ID, err)
	}
}

func mustCancel(t *testing.T, store storage.Store, execID string) {
	t.Helper()
	if err := store.CancelExecution(context.Background(), execID); err != nil {
		t.Fatalf("CancelExecution(%s): %v", execID, err)
	}
}

func expectCommitError(t *testing.T, store storage.Store, req storage.CommitTurnRequest, want error) {
	t.Helper()
	if _, err := store.CommitTurn(context.Background(), req); !errors.Is(err, want) {
		t.Fatalf("CommitTurn(%s): expected %v, got %v", req.CommitID, want, err)
	}
}

func sameInstant(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func sameCommitResult(a, b storage.CommitTurnResult) bool {
	return a.NewVersion == b.NewVersion && a.Status == b.Status && a.WokenBySignal == b.WokenBySignal && a.CancelRequested == b.CancelRequested && sameInstant(a.LeaseExpiresAt, b.LeaseExpiresAt)
}

func sameLease(a, b storage.Execution) bool {
	return a.Status == b.Status && a.Version == b.Version && a.Attempt == b.Attempt &&
		a.LeaseOwner == b.LeaseOwner && a.LeaseToken == b.LeaseToken && a.LastCommitID == b.LastCommitID &&
		sameInstant(a.LeaseExpiresAt, b.LeaseExpiresAt)
}
