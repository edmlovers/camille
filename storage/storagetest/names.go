package storagetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func incompressibleName(length int) string {
	random := make([]byte, length)
	_, _ = rand.Read(random)
	return hex.EncodeToString(random)[:length]
}

func runNameCases(t *testing.T, newStore Factory, baseTime time.Time) {
	t.Helper()
	ctx := context.Background()

	calls := map[string]func(store storage.Store, held storage.Execution, name string) error{
		"CreateExecution/ID": func(store storage.Store, _ storage.Execution, name string) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: name, WorkflowName: testWorkflow})
			return err
		},
		"CreateExecution/IdempotencyKey": func(store storage.Store, _ storage.Execution, name string) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{IdempotencyKey: name, WorkflowName: testWorkflow})
			return err
		},
		"CreateExecution/Queue": func(store storage.Store, _ storage.Execution, name string) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: "new", Queue: name, WorkflowName: testWorkflow})
			return err
		},
		"CreateExecution/WorkflowName": func(store storage.Store, _ storage.Execution, name string) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: "new", WorkflowName: name})
			return err
		},
		"ClaimExecutions/LeaseOwner": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ClaimExecutions(ctx, name, storage.DefaultQueue, []string{testWorkflow}, testLeaseTTL, 1)
			return err
		},
		"ClaimExecutions/Queue": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ClaimExecutions(ctx, "w", name, []string{testWorkflow}, testLeaseTTL, 1)
			return err
		},
		"ClaimExecutions/WorkflowNames": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ClaimExecutions(ctx, "w", storage.DefaultQueue, []string{testWorkflow, name}, testLeaseTTL, 1)
			return err
		},
		"RecoverExpired/Queue": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.RecoverExpired(ctx, name, 1)
			return err
		},
		"RenewLease/ID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.RenewLease(ctx, name, 1, testLeaseTTL)
		},
		"CommitTurn/ID": func(store storage.Store, held storage.Execution, name string) error {
			held.ID = name
			_, err := store.CommitTurn(ctx, releaseRequest(held, "commit"))
			return err
		},
		"CommitTurn/CommitID": func(store storage.Store, held storage.Execution, name string) error {
			_, err := store.CommitTurn(ctx, releaseRequest(held, name))
			return err
		},
		"CommitTurn/StepKey": func(store storage.Store, held storage.Execution, name string) error {
			ev := stepCompleted(1)
			ev.StepKey = name
			_, err := store.CommitTurn(ctx, checkpointRequest(held, "commit", ev))
			return err
		},
		"CommitTurn/WaitingSignal": func(store storage.Store, held storage.Execution, name string) error {
			_, err := store.CommitTurn(ctx, waitRequest(held, "commit", name))
			return err
		},
		"CommitTurn/ConsumedSignal": func(store storage.Store, held storage.Execution, name string) error {
			consume := checkpointRequest(held, "commit", stepCompleted(1))
			consume.ConsumeSignal = &storage.SignalConsumption{ID: name, Seq: 1}
			_, err := store.CommitTurn(ctx, consume)
			return err
		},
		"DeliverSignal/ExecutionID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.DeliverSignal(ctx, name, storage.Signal{ID: "s", Name: "go"})
		},
		"DeliverSignal/ID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.DeliverSignal(ctx, "exec", storage.Signal{ID: name, Name: "go"})
		},
		"DeliverSignal/Name": func(store storage.Store, _ storage.Execution, name string) error {
			return store.DeliverSignal(ctx, "exec", storage.Signal{ID: "s", Name: name})
		},
		"ListUnconsumedSignals/ExecutionID": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ListUnconsumedSignals(ctx, name, "go")
			return err
		},
		"ListUnconsumedSignals/Name": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ListUnconsumedSignals(ctx, "exec", name)
			return err
		},
		"CancelExecution/ID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.CancelExecution(ctx, name)
		},
		"RetryExecution/ExecutionID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.RetryExecution(ctx, name, storage.RetryRequest{ID: "r"})
		},
		"RetryExecution/ID": func(store storage.Store, _ storage.Execution, name string) error {
			return store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: name})
		},
		"RetryExecution/ResolutionNote": func(store storage.Store, _ storage.Execution, name string) error {
			return store.RetryExecution(ctx, "exec", storage.RetryRequest{ID: "r", Resolution: &storage.StepResolution{Start: 1, Note: name}})
		},
		"GetExecution/ID": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.GetExecution(ctx, name)
			return err
		},
		"LoadJournal/ID": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.LoadJournal(ctx, name)
			return err
		},
		"MeasureBacklog/Queue": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.MeasureBacklog(ctx, name, 1)
			return err
		},
		"ListExecutions/Queue": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{Queue: name})
			return err
		},
		"ListExecutions/WorkflowName": func(store storage.Store, _ storage.Execution, name string) error {
			_, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{WorkflowName: name})
			return err
		},
	}
	t.Run("InvalidNamesAreRejectedWithoutAnyChange", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		createExecution(t, store, storage.Execution{ID: "exec"})
		held := claimOne(t, store, "w1")
		for defect, name := range map[string]string{
			"InvalidUTF8": "Nguy\xe1\xbb",
			"NUL":         "charge\x00",
			"TooLong":     strings.Repeat("n", storage.MaxNameBytes+1),
		} {
			for call, run := range calls {
				var invalid *storage.InvalidNameError
				if err := run(store, held, name); !errors.As(err, &invalid) || !errors.Is(err, storage.ErrPermanent) || invalid.Name != name {
					t.Errorf("%s with %s: expected a permanent InvalidNameError, got %v", call, defect, err)
				}
			}
		}
		if all, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{}); err != nil || len(all) != 1 || !reflect.DeepEqual(all[0], held) {
			t.Fatalf("expected the rejected calls to change nothing, got %+v err=%v", all, err)
		}
		if journal := loadJournal(t, store, "exec"); len(journal) != 0 {
			t.Fatalf("expected no events, got %+v", journal)
		}
		expectUnconsumed(t, store, "exec", "")
	})

	t.Run("NamesOfTheMaximumLengthAreAccepted", func(t *testing.T) {
		store := newStore(t, NewManualClock(baseTime))
		longest := func() string { return incompressibleName(storage.MaxNameBytes) }
		queue, workflow, signal := longest(), longest(), longest()
		byKey := createExecution(t, store, storage.Execution{Queue: queue, WorkflowName: workflow, IdempotencyKey: longest()})
		exec := createExecution(t, store, storage.Execution{ID: longest(), Queue: queue, WorkflowName: workflow})
		for _, id := range []string{byKey.ID, exec.ID} {
			mustDeliver(t, store, id, storage.Signal{ID: longest(), Name: signal})
		}
		claimed, err := store.ClaimExecutions(ctx, longest(), queue, []string{workflow}, testLeaseTTL, 2)
		if err != nil || len(claimed) != 2 {
			t.Fatalf("expected 2 claims, got %d err=%v", len(claimed), err)
		}
		for _, claim := range claimed {
			ev := stepCompleted(1)
			ev.StepKey = longest()
			fail := releaseRequest(claim.Execution, longest())
			fail.NewStatus, fail.Events = storage.StatusFailed, []storage.JournalEvent{ev}
			mustCommit(t, store, fail)
			if err := store.RetryExecution(ctx, claim.Execution.ID, storage.RetryRequest{ID: longest()}); err != nil {
				t.Fatal(err)
			}
		}
	})
}
