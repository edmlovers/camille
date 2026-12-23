package sdk_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
)

type countingStore struct {
	storage.Store
	creates, signals int
}

func (s *countingStore) CreateExecution(ctx context.Context, exec storage.Execution) (storage.Execution, bool, error) {
	s.creates++
	return s.Store.CreateExecution(ctx, exec)
}

func (s *countingStore) DeliverSignal(ctx context.Context, execID string, sig storage.Signal) error {
	s.signals++
	return s.Store.DeliverSignal(ctx, execID, sig)
}

func jsonOfSize(encodedBytes int) string {
	return strings.Repeat("x", encodedBytes-len(`""`))
}

func expectTooLarge(t *testing.T, err error, want sdk.PayloadTooLargeError, wantText ...string) {
	t.Helper()
	var tooLarge *sdk.PayloadTooLargeError
	if !errors.As(err, &tooLarge) || *tooLarge != want {
		t.Fatalf("expected %+v, got %v", want, err)
	}
	if storage.IsTransient(err) {
		t.Fatalf("an oversized payload must not look worth retrying: %v", err)
	}
	for _, text := range wantText {
		if !strings.Contains(err.Error(), text) {
			t.Fatalf("expected %q in %q", text, err)
		}
	}
}

func TestClientRejectsOversizedPayloadsBeforeCallingTheStore(t *testing.T) {
	const defaultLimit = 262144
	inProcess := func(store storage.Store) protocol.EngineProtocol { return protocol.NewInProcessTransport(store, nil) }
	clients := map[string]struct {
		limit  int
		client func(storage.Store) *sdk.Client
	}{
		"Default": {defaultLimit, func(s storage.Store) *sdk.Client { return sdk.NewClient(inProcess(s), nil) }},
		"Zero":    {defaultLimit, func(s storage.Store) *sdk.Client { return sdk.NewClient(inProcess(s), nil, sdk.WithMaxPayloadBytes(0)) }},
		"Negative": {defaultLimit, func(s storage.Store) *sdk.Client {
			return sdk.NewClient(inProcess(s), nil, sdk.WithMaxPayloadBytes(-1))
		}},
		"Custom": {100, func(s storage.Store) *sdk.Client {
			return sdk.NewClient(inProcess(s), nil, sdk.WithMaxPayloadBytes(100))
		}},
		"FromEngine": {50, func(s storage.Store) *sdk.Client {
			return sdk.NewClientFromEngine(engine.NewEmbedded(s, engine.Config{Limits: engine.Limits{MaxPayloadBytes: 50}}))
		}},
	}
	wf := sdk.NewWorkflow("import", func(*sdk.Context, string) (string, error) { return "", nil })
	for name, tc := range clients {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := &countingStore{Store: memory.New(nil)}
			client := tc.client(store)

			handle, err := sdk.Start(ctx, client, wf, jsonOfSize(tc.limit))
			if err != nil {
				t.Fatalf("input at the limit: %v", err)
			}
			if err := sdk.Signal(ctx, client, handle.ID, "", "approval", jsonOfSize(tc.limit)); err != nil {
				t.Fatalf("signal at the limit: %v", err)
			}

			_, err = sdk.Start(ctx, client, wf, jsonOfSize(tc.limit+1))
			expectTooLarge(t, err, sdk.PayloadTooLargeError{Kind: engine.PayloadInput, Name: "import", Size: tc.limit + 1, Limit: tc.limit}, `"import"`)
			err = sdk.Signal(ctx, client, handle.ID, "", "approval", jsonOfSize(tc.limit+1))
			expectTooLarge(t, err, sdk.PayloadTooLargeError{Kind: engine.PayloadSignal, Name: "approval", Size: tc.limit + 1, Limit: tc.limit}, `"approval"`)
			if store.creates != 1 || store.signals != 1 {
				t.Fatalf("oversized payloads reached the store: %d creates, %d signals", store.creates, store.signals)
			}
		})
	}
}

func TestClientMeasuresEncodedBytes(t *testing.T) {
	client := sdk.NewClient(protocol.NewInProcessTransport(memory.New(nil), nil), nil, sdk.WithMaxPayloadBytes(8))
	wf := sdk.NewWorkflow("encoded", func(*sdk.Context, string) (string, error) { return "", nil })
	if _, err := sdk.Start(context.Background(), client, wf, "ééé"); err != nil {
		t.Fatalf("6 bytes and 2 quotes fit in 8: %v", err)
	}
	_, err := sdk.Start(context.Background(), client, wf, "<>")
	expectTooLarge(t, err, sdk.PayloadTooLargeError{Kind: engine.PayloadInput, Name: "encoded", Size: 14, Limit: 8}, "14", "8")
}
