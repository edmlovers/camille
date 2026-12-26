package sdk_test

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

var charging = sdk.NewWorkflow("charging", func(ctx *sdk.Context, _ struct{}) (string, error) {
	return sdk.Step(ctx, "charge", func(context.Context) (string, error) { return "charged", nil }, sdk.WithAtMostOnce())
})

func stoppedCharge(t *testing.T, store storage.Store) (execID string) {
	t.Helper()
	ctx := context.Background()
	if _, _, err := store.CreateExecution(ctx, storage.Execution{ID: "stopped", WorkflowName: "charging"}); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimExecutions(ctx, "worker", "", []string{"charging"}, time.Minute, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimExecutions: %+v err=%v", claimed, err)
	}
	held := claimed[0].Execution
	if _, err := store.CommitTurn(ctx, storage.CommitTurnRequest{
		ExecutionID: held.ID, CommitID: "fail", LeaseToken: held.LeaseToken, ExpectedVersion: held.Version, NewStatus: storage.StatusFailed,
		Events: []storage.JournalEvent{{Seq: 1, Type: storage.EventStepStarted, StepKey: "charge", Attempt: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	return held.ID
}

func expectResults(t *testing.T, store storage.Store, execID string, want ...string) {
	t.Helper()
	journal, err := store.LoadJournal(context.Background(), execID)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range journal {
		if ev.Type == storage.EventStepResolved {
			got = append(got, string(ev.Payload))
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("expected the results %v, got %v", want, got)
	}
}

func TestResolutionResentAfterDroppedResponseIsAppliedOnce(t *testing.T) {
	for name, resolve := range map[string]func(*sdk.Client, string) error{
		"Typed": func(client *sdk.Client, id string) error {
			return sdk.ResolveStep(context.Background(), client, charging, id, 1, "paid", sdk.WithResolveID("incident-7"))
		},
		"Encoded": func(client *sdk.Client, id string) error {
			return client.ResolveStepEncoded(context.Background(), id, 1, []byte(`"paid"`), sdk.WithResolveID("incident-7"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
				id := stoppedCharge(t, store)
				lost := faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution})
				if err := resolve(client, id); err == nil {
					t.Fatal("expected an error while every response is lost")
				}
				lost.Release()
				if err := resolve(client, id); err != nil {
					t.Fatalf("expected the resent resolution to succeed, got %v", err)
				}
				expectResults(t, store, id, `"paid"`)
			})
		})
	}
}

func TestResolutionWithoutAnIDSurvivesDroppedResponses(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, store storage.Store, client *sdk.Client) {
		id := stoppedCharge(t, store)
		faults.DropResponse(storagetest.Target{Method: storagetest.MethodRetryExecution, Times: 2})
		if err := sdk.ResolveStep(context.Background(), client, charging, id, 1, "paid"); err != nil {
			t.Fatal(err)
		}
		expectResults(t, store, id, `"paid"`)
	})
}

func TestTypedResolutionGivesUpWhenStorageHangs(t *testing.T) {
	withFaultyClient(t, func(t *testing.T, faults *storagetest.FaultyStore, _ storage.Store, client *sdk.Client) {
		faults.Hold(storagetest.Target{})
		began := time.Now()
		if err := sdk.ResolveStep(context.Background(), client, charging, "any", 1, "paid"); err == nil || time.Since(began) > 10*time.Second {
			t.Fatalf("expected an error within 10 seconds, got %v after %s", err, time.Since(began))
		}
	})
}

func TestOversizedResolutionIsRejectedBeforeAnythingChanges(t *testing.T) {
	ctx := context.Background()
	store := memory.New(nil)
	id := stoppedCharge(t, store)
	client := sdk.NewClient(protocol.NewInProcessTransport(store, nil), nil, sdk.WithMaxPayloadBytes(20))
	want := sdk.PayloadTooLargeError{Kind: engine.PayloadResolution, Name: "1", Size: 21, Limit: 20}
	expectTooLarge(t, sdk.ResolveStep(ctx, client, charging, id, 1, jsonOfSize(21)), want)
	expectTooLarge(t, client.ResolveStepEncoded(ctx, id, 1, []byte(`"`+jsonOfSize(21)+`"`)), want)
	if exec, err := store.GetExecution(ctx, id); err != nil || exec.Status != storage.StatusFailed {
		t.Fatalf("expected the execution to stay failed, got %+v err=%v", exec, err)
	}
	expectResults(t, store, id)
	if err := sdk.ResolveStep(ctx, client, charging, id, 1, jsonOfSize(20)); err != nil {
		t.Fatalf("result at the limit: %v", err)
	}
}

type base64Codec struct{ engine.JSONCodec }

func (c base64Codec) Marshal(v any) ([]byte, error) {
	plain, err := c.JSONCodec.Marshal(v)
	return []byte(base64.StdEncoding.EncodeToString(plain)), err
}

func (c base64Codec) Unmarshal(data []byte, v any) error {
	plain, err := base64.StdEncoding.DecodeString(string(data))
	return errors.Join(err, c.JSONCodec.Unmarshal(plain, v))
}

func TestResolutionUsesTheCodecOfTheClient(t *testing.T) {
	const paid = "InBhaWQi"
	for name, resolve := range map[string]func(*sdk.Client, string) error{
		"Typed": func(client *sdk.Client, id string) error {
			return sdk.ResolveStep(context.Background(), client, charging, id, 1, "paid")
		},
		"Encoded": func(client *sdk.Client, id string) error {
			return client.ResolveStepEncoded(context.Background(), id, 1, []byte(paid))
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := memory.New(nil)
			id := stoppedCharge(t, store)
			if err := resolve(sdk.NewClient(protocol.NewInProcessTransport(store, nil), base64Codec{}), id); err != nil {
				t.Fatal(err)
			}
			expectResults(t, store, id, paid)
		})
	}
}
