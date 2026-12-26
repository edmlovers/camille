package sdk_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

var greeting = sdk.NewWorkflow("greeting", func(*sdk.Context, struct{}) (string, error) { return "hi", nil })

func withFaultyClient(t *testing.T, scenario func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client)) {
	synctest.Test(t, func(t *testing.T) {
		store := memory.New(storage.RealClock{})
		faults := storagetest.NewFaultyStore(store)
		scenario(t, faults, store, sdk.NewClient(protocol.NewInProcessTransport(faults, nil), nil))
	})
}

func TestStartRetriedAfterDroppedResponseCreatesOneExecution(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
		faults.Fail(storagetest.Target{Method: storagetest.MethodCreateExecution, Times: 1})
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodCreateExecution, Times: 2})
		handle, err := sdk.Start(context.Background(), client, greeting, struct{}{})
		if err != nil || !handle.Created {
			t.Fatalf("Start: created=%v err=%v", handle.Created, err)
		}
		all, err := store.ListExecutions(context.Background(), storage.ListExecutionsFilter{})
		if err != nil || len(all) != 1 || all[0].ID != handle.ID {
			t.Fatalf("expected one execution %s, got %+v err=%v", handle.ID, all, err)
		}
	})
}

func TestSignalRetriedAfterDroppedResponseIsDeliveredOnce(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
		handle, err := sdk.Start(context.Background(), client, greeting, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodDeliverSignal, Times: 2})
		if err := sdk.Signal(context.Background(), client, handle.ID, "", "go", 1); err != nil {
			t.Fatalf("Signal: %v", err)
		}
		signals, err := store.ListUnconsumedSignals(context.Background(), handle.ID, "go")
		if err != nil || len(signals) != 1 {
			t.Fatalf("expected one signal, got %+v err=%v", signals, err)
		}
	})
}

func failedExecution(t *testing.T, store storage.Store) {
	t.Helper()
	if _, _, err := store.CreateExecution(context.Background(), storage.Execution{ID: "failed", WorkflowName: "greeting", Status: storage.StatusFailed}); err != nil {
		t.Fatal(err)
	}
}

func expectRetryMarkers(t *testing.T, store storage.Store, want int) {
	t.Helper()
	journal, err := store.LoadJournal(context.Background(), "failed")
	if err != nil || len(journal) != want {
		t.Fatalf("expected %d retry markers, got %+v err=%v", want, journal, err)
	}
}

func TestRetryRetriedAfterDroppedResponseIsAppliedOnce(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
		failedExecution(t, store)
		faults.Fail(storagetest.Target{Method: storagetest.MethodRetryExecution, Times: 1})
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution, Times: 2})
		if err := client.Retry(context.Background(), "failed"); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		expectRetryMarkers(t, store, 1)
	})
}

func TestCallerCanResendARetryByItsID(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
		ctx := context.Background()
		failedExecution(t, store)
		lost := faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution})
		if err := client.Retry(ctx, "failed", sdk.WithRetryID("incident-7")); err == nil {
			t.Fatal("expected an error while every response is lost")
		}
		lost.Release()
		claimed, err := store.ClaimExecutions(ctx, "worker", "", []string{"greeting"}, time.Minute, 1)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("ClaimExecutions: %+v err=%v", claimed, err)
		}
		held := claimed[0].Execution
		if _, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
			ExecutionID: held.ID, CommitID: "fail", LeaseToken: held.LeaseToken, ExpectedVersion: held.Version, NewStatus: storage.StatusFailed,
		}); err != nil {
			t.Fatal(err)
		}
		if err := client.Retry(ctx, "failed", sdk.WithRetryID("incident-7")); err != nil {
			t.Fatalf("expected the resent retry to succeed, got %v", err)
		}
		expectRetryMarkers(t, store, 1)
		if err := client.Retry(ctx, "failed"); err != nil {
			t.Fatalf("expected a new retry to be applied, got %v", err)
		}
		expectRetryMarkers(t, store, 2)
	})
}

func TestClientCallsGiveUpDuringAnOutage(t *testing.T) {
	calls := map[string]func(ctx context.Context, client *sdk.Client) error{
		"Start": func(ctx context.Context, client *sdk.Client) error {
			_, err := sdk.Start(ctx, client, greeting, struct{}{})
			return err
		},
		"Signal": func(ctx context.Context, client *sdk.Client) error {
			return sdk.Signal(ctx, client, "any", "sig", "go", 1)
		},
		"Retry": func(ctx context.Context, client *sdk.Client) error {
			return client.Retry(ctx, "any")
		},
		"ResolveStepEncoded": func(ctx context.Context, client *sdk.Client) error {
			return client.ResolveStepEncoded(ctx, "any", 1, []byte("1"))
		},
	}
	faultsByName := map[string]func(*storagetest.FaultyStore){
		"Rejecting": func(faults *storagetest.FaultyStore) { faults.StartOutage() },
		"Hanging":   func(faults *storagetest.FaultyStore) { faults.Hold(storagetest.Target{}) },
	}
	for callName, call := range calls {
		for faultName, inject := range faultsByName {
			t.Run(callName+"/"+faultName, func(t *testing.T) {
				withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
					inject(faults)
					began := time.Now()
					if err := call(context.Background(), client); err == nil {
						t.Fatal("expected an error during an outage")
					}
					if elapsed := time.Since(began); elapsed == 0 || elapsed > 10*time.Second {
						t.Fatalf("expected a brief retry, took %s", elapsed)
					}

					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
					defer cancel()
					began = time.Now()
					if err := call(ctx, client); !errors.Is(err, context.DeadlineExceeded) || time.Since(began) != 20*time.Millisecond {
						t.Fatalf("expected the caller's deadline to be honoured, got %v after %s", err, time.Since(began))
					}
				})
			})
		}
	}
}

func TestClientDoesNotRetryDefiniteAnswers(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, _ *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
		began := time.Now()
		if err := sdk.Signal(context.Background(), client, "missing", "sig", "go", 1); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
		if elapsed := time.Since(began); elapsed != 0 {
			t.Fatalf("retried a definite answer for %s", elapsed)
		}
	})
}

func TestStartUnderAnIdentityOfAnotherWorkflowIsRejected(t *testing.T) {
	for name, identity := range map[string]sdk.StartOption{"IdempotencyKey": sdk.WithIdempotencyKey("order-1"), "ExecutionID": sdk.WithExecutionID("order-1")} {
		t.Run(name, func(t *testing.T) {
			withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
				ctx := context.Background()
				faults.DropResponse(storagetest.Target{Method: storagetest.MethodCreateExecution, Times: 1})
				first, err := sdk.Start(ctx, client, greeting, struct{}{}, identity)
				if err != nil {
					t.Fatalf("expected the resent start to succeed, got %v", err)
				}
				farewell := sdk.NewWorkflow("farewell", func(*sdk.Context, struct{}) (string, error) { return "bye", nil })
				_, err = sdk.Start(ctx, client, farewell, struct{}{}, identity)
				var conflict *sdk.WorkflowConflictError
				if !errors.As(err, &conflict) || conflict.ExistingWorkflow != "greeting" || conflict.RequestedWorkflow != "farewell" || conflict.ExecutionID != first.ID || !errors.Is(err, storage.ErrPermanent) {
					t.Fatalf("expected a conflict naming both workflows, got %v", err)
				}
			})
		})
	}
}

func TestClientRejectsInvalidNamesWithoutCallingStorage(t *testing.T) {
	ctx := context.Background()
	start := func(name string, opts ...sdk.StartOption) func(*sdk.Client) error {
		return func(client *sdk.Client) error {
			_, err := sdk.Start(ctx, client, sdk.NewWorkflow(name, func(*sdk.Context, struct{}) (string, error) { return "", nil }), struct{}{}, opts...)
			return err
		}
	}
	const bad = "Nguy\xe1\xbb"
	for name, call := range map[string]func(*sdk.Client) error{
		"WorkflowName":      start(bad),
		"ExecutionID":       start("wf", sdk.WithExecutionID(bad)),
		"IdempotencyKey":    start("wf", sdk.WithIdempotencyKey(bad)),
		"Queue":             start("wf", sdk.WithQueue(bad)),
		"SignalID":          func(client *sdk.Client) error { return sdk.Signal(ctx, client, "exec", bad, "go", 1) },
		"SignalName":        func(client *sdk.Client) error { return sdk.Signal(ctx, client, "exec", "s", bad, 1) },
		"SignaledExecution": func(client *sdk.Client) error { return sdk.Signal(ctx, client, bad, "s", "go", 1) },
		"RetryID":           func(client *sdk.Client) error { return client.Retry(ctx, "exec", sdk.WithRetryID(bad)) },
		"RetriedExecution":  func(client *sdk.Client) error { return client.Retry(ctx, bad) },
		"ResolveID": func(client *sdk.Client) error {
			return sdk.ResolveStep(ctx, client, greeting, "exec", 1, "paid", sdk.WithResolveID(bad))
		},
		"ResolveNote": func(client *sdk.Client) error {
			return client.ResolveStepEncoded(ctx, "exec", 1, []byte("1"), sdk.WithResolveNote(bad))
		},
		"ResolvedExecution": func(client *sdk.Client) error { return sdk.ResolveStep(ctx, client, greeting, bad, 1, "paid") },
	} {
		t.Run(name, func(t *testing.T) {
			withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
				faults.StartOutage()
				var invalid *sdk.InvalidNameError
				if err := call(client); !errors.As(err, &invalid) || invalid.Name != bad {
					t.Fatalf("expected an InvalidNameError during an outage, got %v", err)
				}
			})
		})
	}
}

func TestSignalIDReusedForAnotherSignalIsRejected(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
		ctx := context.Background()
		handle, err := sdk.Start(ctx, client, greeting, struct{}{})
		if err != nil {
			t.Fatal(err)
		}
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodDeliverSignal, Times: 1})
		if err := sdk.Signal(ctx, client, handle.ID, "1", "approve", "yes"); err != nil {
			t.Fatalf("expected the resent signal to succeed, got %v", err)
		}
		var conflict *sdk.SignalConflictError
		if err := sdk.Signal(ctx, client, handle.ID, "1", "cancel", "yes"); !errors.As(err, &conflict) || conflict.StoredName != "approve" || conflict.RequestedName != "cancel" {
			t.Fatalf("expected a conflict naming both signals, got %v", err)
		}
		if err := sdk.Signal(ctx, client, handle.ID, "1", "approve", "no"); !errors.As(err, &conflict) {
			t.Fatalf("expected a conflict for another payload, got %v", err)
		}
	})
}
