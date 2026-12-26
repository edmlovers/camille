package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type chargeReceipt struct {
	ID    string
	Cents int
}

type chargeRun struct {
	*durabletest.Harness
	wf      sdk.WorkflowDef[struct{}, string]
	id      string
	charges int
	shipped []string
	charge  func(stepCtx context.Context) (chargeReceipt, error)
}

func chargeThenShip(t *testing.T, charge func(context.Context) (chargeReceipt, error), opts ...sdk.StartOption) *chargeRun {
	t.Helper()
	run := &chargeRun{Harness: durabletest.New(t), charge: charge}
	run.wf = sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		receipt, err := sdk.Step(ctx, "charge", func(stepCtx context.Context) (chargeReceipt, error) {
			run.charges++
			return run.charge(stepCtx)
		}, sdk.WithAtMostOnce(), sdk.WithRetry(sdk.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Second}))
		if err != nil {
			return "", err
		}
		return sdk.Step(ctx, "ship", func(context.Context) (string, error) {
			run.shipped = append(run.shipped, receipt.ID)
			return fmt.Sprintf("shipped for %s (%d)", receipt.ID, receipt.Cents), nil
		})
	})
	durabletest.Register(run.Harness, run.wf)
	run.id = durabletest.Start(run.Harness, run.wf, struct{}{}, opts...).ID
	run.Drain()
	run.Advance(crashRecovery)
	return run
}

func (r *chargeRun) resolve(start int64, result chargeReceipt, opts ...sdk.ResolveOption) error {
	return sdk.ResolveStep(context.Background(), r.Client, r.wf, r.id, start, result, opts...)
}

func (r *chargeRun) expectShippedOnce(t *testing.T, receiptID string, charges int) {
	t.Helper()
	exec := expectStatus(t, r.Harness, r.id, storage.StatusCompleted)
	if len(r.shipped) != 1 || r.shipped[0] != receiptID || r.charges != charges {
		t.Fatalf("expected one shipment for %s after %d charges, got %v after %d (%s)", receiptID, charges, r.shipped, r.charges, exec.Output)
	}
	expectSameReplay(t, r.Harness, r.wf, r.id)
}

func (r *chargeRun) expectUnchangedBy(t *testing.T, action func() error) error {
	t.Helper()
	before := r.ExportJSON(r.id)
	err := action()
	if err == nil {
		t.Fatal("expected a rejection")
	}
	if r.Drain() != 0 || string(r.ExportJSON(r.id)) != string(before) {
		t.Fatalf("the rejected resolution (%v) changed the execution", err)
	}
	return err
}

func unknownCharge(context.Context) (chargeReceipt, error) {
	return chargeReceipt{}, sdk.ErrOutcomeUnknown
}

func crashedCharge(context.Context) (chargeReceipt, error) {
	runtime.Goexit()
	return chargeReceipt{}, nil
}

func TestResolvedChargeContinuesWithTheSuppliedResult(t *testing.T) {
	busyThenUnknown := 0
	for name, tc := range map[string]struct {
		charge      func(context.Context) (chargeReceipt, error)
		maxAttempts int
		start       int64
		charges     int
		journal     []storage.EventType
	}{
		"OutcomeUnknown":      {unknownCharge, 5, 1, 1, []storage.EventType{storage.EventStepStarted, storage.EventStepOutcomeUnknown}},
		"StartWithoutOutcome": {crashedCharge, 1, 1, 1, []storage.EventType{storage.EventStepStarted}},
		"LaterAttempt": {func(ctx context.Context) (chargeReceipt, error) {
			if busyThenUnknown++; busyThenUnknown == 1 {
				return chargeReceipt{}, errors.New("busy")
			}
			return unknownCharge(ctx)
		}, 5, 3, 2, []storage.EventType{storage.EventStepStarted, storage.EventStepRetryScheduled, storage.EventStepStarted, storage.EventStepOutcomeUnknown}},
	} {
		t.Run(name, func(t *testing.T) {
			run := chargeThenShip(t, tc.charge, sdk.WithMaxAttempts(tc.maxAttempts))
			expectStatus(t, run.Harness, run.id, storage.StatusFailed)
			expectEvents(t, run.Harness, run.id, tc.journal...)
			if unconfirmed := expectNeedsConfirmation(t, run.Harness, run.id); unconfirmed.StartSeq != tc.start {
				t.Fatalf("expected start %d, got %+v", tc.start, unconfirmed)
			}

			if err := run.resolve(tc.start, chargeReceipt{ID: "ch_9", Cents: 500}, sdk.WithResolveID("incident-42"), sdk.WithResolveNote("ticket 7")); err != nil {
				t.Fatal(err)
			}
			expectSameReplay(t, run.Harness, run.wf, run.id)
			run.Drain()
			run.expectShippedOnce(t, "ch_9", tc.charges)
			journal := expectEvents(t, run.Harness, run.id, append(tc.journal, storage.EventRetryMarker, storage.EventStepResolved, storage.EventStepCompleted)...)
			marker, resolved := journal[len(tc.journal)], journal[len(tc.journal)+1]
			if marker.StepKey != "incident-42" || marker.ResolvedStart() != tc.start || marker.ResolutionNote() != "ticket 7" || resolved.StepKey != "charge" || string(resolved.Payload) != `{"ID":"ch_9","Cents":500}` {
				t.Fatalf("expected the journal to show the operator's decision, got %+v and %+v", marker, resolved)
			}
			if err := run.resolve(tc.start, chargeReceipt{ID: "ch_9", Cents: 500}, sdk.WithResolveID("incident-42"), sdk.WithResolveNote("ticket 7")); err != nil || run.Drain() != 0 {
				t.Fatalf("expected the resent resolution to change nothing, got %v", err)
			}
		})
	}
}

func TestLostResultIsSuppliedByTheOperator(t *testing.T) {
	h := durabletest.New(t)
	calls := 0
	wf := sdk.NewWorkflow("convert", func(ctx *sdk.Context, _ struct{}) (float64, error) {
		return sdk.Step(ctx, "charge", func(context.Context) (float64, error) { calls++; return math.NaN(), nil }, sdk.WithAtMostOnce())
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepResultLost)
	if err := sdk.ResolveStep(context.Background(), h.Client, wf, handle.ID, 1, 2.5); err != nil {
		t.Fatal(err)
	}
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != 2.5 || calls != 1 {
		t.Fatalf("expected the supplied result, got %v after %d calls err=%v", out, calls, err)
	}
	expectSameReplay(t, h, wf, handle.ID)
}

func TestResolutionAfterConfirmedRepeats(t *testing.T) {
	t.Run("RepeatIsAlsoUnknown", func(t *testing.T) {
		run := chargeThenShip(t, unknownCharge)
		mustRetry(t, run.Harness, run.id, sdk.WithConfirmedRepeat(1))
		mustRetry(t, run.Harness, run.id, sdk.WithConfirmedRepeat(4))
		var rejected *sdk.ResolutionRejectedError
		err := run.expectUnchangedBy(t, func() error { return run.resolve(4, chargeReceipt{ID: "ch_2"}) })
		if !errors.As(err, &rejected) || rejected.StartSeq != 7 || rejected.StepKey != "charge" {
			t.Fatalf("expected the rejection to name the last start, got %v", err)
		}
		if err := run.resolve(7, chargeReceipt{ID: "ch_3"}); err != nil {
			t.Fatal(err)
		}
		run.Drain()
		run.expectShippedOnce(t, "ch_3", 3)
	})
	for name, charge := range map[string]func(context.Context) (chargeReceipt, error){"OutcomeUnknown": unknownCharge, "StartWithoutOutcome": crashedCharge} {
		t.Run("RepeatNeverRan/"+name, func(t *testing.T) {
			run := chargeThenShip(t, charge, sdk.WithMaxAttempts(1))
			for _, opts := range [][]sdk.RetryOption{{sdk.WithConfirmedRepeat(1)}, nil, nil} {
				if err := run.Client.Retry(context.Background(), run.id, opts...); err != nil {
					t.Fatal(err)
				}
				mustCancel(t, run.Harness, run.id)
			}
			if err := run.resolve(1, chargeReceipt{ID: "ch_1"}); err != nil {
				t.Fatal(err)
			}
			mustCancel(t, run.Harness, run.id)
			mustRetry(t, run.Harness, run.id)
			run.expectShippedOnce(t, "ch_1", 1)
		})
	}
}

func TestResultOfTheWrongTypeIsRejectedBeforeAnythingChanges(t *testing.T) {
	type lookalike struct{ ID string }
	run := chargeThenShip(t, unknownCharge)
	ctx := context.Background()
	for name, attempt := range map[string]func() error{
		"Lookalike": func() error { return sdk.ResolveStep(ctx, run.Client, run.wf, run.id, 1, lookalike{ID: "ch_1"}) },
		"String":    func() error { return sdk.ResolveStep(ctx, run.Client, run.wf, run.id, 1, "ch_1") },
	} {
		t.Run(name, func(t *testing.T) {
			var wrong *sdk.ResultTypeError
			if err := run.expectUnchangedBy(t, attempt); !errors.As(err, &wrong) || wrong.StepKey != "charge" || !strings.HasSuffix(wrong.Expected, "chargeReceipt") || storage.IsTransient(err) {
				t.Fatalf("expected the error to name the step's type, got %v", err)
			}
		})
	}
	t.Run("Unencodable", func(t *testing.T) {
		run.expectUnchangedBy(t, func() error { return sdk.ResolveStep(ctx, run.Client, run.wf, run.id, 1, math.NaN()) })
	})
	t.Run("AnotherWorkflow", func(t *testing.T) {
		other := sdk.NewWorkflow("refund", func(ctx *sdk.Context, _ struct{}) (chargeReceipt, error) {
			return sdk.Step(ctx, "charge", unknownCharge, sdk.WithAtMostOnce())
		})
		if err := run.expectUnchangedBy(t, func() error { return sdk.ResolveStep(ctx, run.Client, other, run.id, 1, chargeReceipt{}) }); !strings.Contains(err.Error(), `"refund"`) {
			t.Fatalf("expected the error to name the workflow, got %v", err)
		}
	})
	t.Run("OutdatedCode", func(t *testing.T) {
		renamed := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return sdk.Step(ctx, "pay", func(context.Context) (string, error) { return "", nil }, sdk.WithAtMostOnce())
		})
		var mismatch *sdk.DeterminismError
		if err := run.expectUnchangedBy(t, func() error { return sdk.ResolveStep(ctx, run.Client, renamed, run.id, 1, "ch_1") }); !errors.As(err, &mismatch) {
			t.Fatalf("expected a mismatch, got %v", err)
		}
	})
	t.Run("EncodedButNotJSON", func(t *testing.T) {
		for _, encoded := range []string{"", "ch_1", `{"ID":`} {
			run.expectUnchangedBy(t, func() error { return run.Client.ResolveStepEncoded(ctx, run.id, 1, []byte(encoded)) })
		}
	})
	if run.charges != 1 {
		t.Fatalf("the charge ran %d times", run.charges)
	}
}

func TestResolutionIsRejectedOnceTheWorkflowHandledTheUnknownOutcome(t *testing.T) {
	h := durabletest.New(t)
	wf := sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		_, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) { return "", sdk.ErrOutcomeUnknown }, sdk.WithAtMostOnce())
		if err != nil {
			return sdk.Step(ctx, "look-up", func(context.Context) (string, error) { panic("provider offline") })
		}
		return "charged", nil
	})
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{})
	h.Drain()
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventStepOutcomeUnknown, storage.EventFailureHandled)
	before := h.ExportJSON(handle.ID)
	for name, err := range map[string]error{
		"Typed":   sdk.ResolveStep(context.Background(), h.Client, wf, handle.ID, 1, "ch_1"),
		"Encoded": h.Client.ResolveStepEncoded(context.Background(), handle.ID, 1, []byte(`"ch_1"`)),
	} {
		if !errors.Is(err, storage.ErrInvalidTransition) || string(h.ExportJSON(handle.ID)) != string(before) {
			t.Fatalf("%s: expected a rejection without changes, got %v", name, err)
		}
	}
}

func TestUndecodableEncodedResultIsCorrectedWithoutRepeatingTheCharge(t *testing.T) {
	run := chargeThenShip(t, unknownCharge, sdk.WithMaxAttempts(2))
	ctx := context.Background()
	if err := run.Client.ResolveStepEncoded(ctx, run.id, 1, []byte(`"ch_9"`), sdk.WithResolveID("first")); err != nil {
		t.Fatal(err)
	}
	run.Drain()
	if released := expectStatus(t, run.Harness, run.id, storage.StatusPending); released.Attempt != 1 || released.WakeupAt == nil {
		t.Fatalf("expected a mismatch with a delay, got %+v", released)
	}
	run.Advance(time.Hour)
	if failed := expectStatus(t, run.Harness, run.id, storage.StatusFailed); !strings.Contains(failed.Error, "cannot decode") || !strings.Contains(failed.Error, "step_resolved") {
		t.Fatalf("expected the failure to name the supplied result, got %q", failed.Error)
	}
	expectEvents(t, run.Harness, run.id, storage.EventStepStarted, storage.EventStepOutcomeUnknown, storage.EventRetryMarker, storage.EventStepResolved)

	var rejected *sdk.ResolutionRejectedError
	if err := run.expectUnchangedBy(t, func() error { return run.resolve(1, chargeReceipt{ID: "ch_9"}) }); !errors.As(err, &rejected) || rejected.ResolvedSeq != 4 {
		t.Fatalf("expected the rejection to name the recorded result, got %v", err)
	}
	run.expectUnchangedBy(t, func() error { return run.Client.Retry(ctx, run.id, sdk.WithConfirmedRepeat(1)) })
	if err := run.resolve(1, chargeReceipt{ID: "ch_9"}, sdk.WithReplacedResult(rejected.ResolvedSeq)); err != nil {
		t.Fatal(err)
	}
	if err := run.Client.ResolveStepEncoded(ctx, run.id, 1, []byte(`"ch_9"`), sdk.WithResolveID("first")); err != nil {
		t.Fatalf("expected the resent first resolution to change nothing, got %v", err)
	}
	run.Drain()
	run.expectShippedOnce(t, "ch_9", 1)
}

func TestLateChargeOfAStalledWorkerDoesNotChangeTheResolvedResult(t *testing.T) {
	inCharge, finishCharge := make(chan struct{}), make(chan struct{})
	h := durabletest.New(t)
	received := make(chan string, 1)
	wf := sdk.NewWorkflow("pay", func(ctx *sdk.Context, _ struct{}) (string, error) {
		receipt, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
			close(inCharge)
			<-finishCharge
			return "late", nil
		}, sdk.WithAtMostOnce())
		if err == nil {
			received <- receipt
		}
		return receipt, err
	})
	stalled := engine.NewEmbedded(h.Store, engine.Config{Clock: h.Clock, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	sdk.Register(stalled, wf)
	durabletest.Register(h, wf)
	handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(1))
	stopped := make(chan error, 1)
	go func() {
		_, err := stalled.ProcessOnce(context.Background(), 1)
		stopped <- err
	}()
	<-inCharge
	h.Advance(crashRecovery)
	expectStatus(t, h, handle.ID, storage.StatusFailed)
	if err := h.Client.ResolveStepEncoded(context.Background(), handle.ID, 1, []byte(`"supplied"`)); err != nil {
		t.Fatal(err)
	}
	close(finishCharge)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	h.Drain()
	if out, err := handle.Result(context.Background()); err != nil || out != "supplied" || <-received != "supplied" || len(received) != 0 {
		t.Fatalf("expected only the operator's result, got %q err=%v", out, err)
	}
	expectEvents(t, h, handle.ID, storage.EventStepStarted, storage.EventRetryMarker, storage.EventStepResolved)
	expectSameReplay(t, h, wf, handle.ID)
}

type storeOfOldWorker struct{ storage.Store }

func (s storeOfOldWorker) LoadJournal(ctx context.Context, execID string) ([]storage.JournalEvent, error) {
	journal, err := s.Store.LoadJournal(ctx, execID)
	for i := range journal {
		if journal[i].Type == storage.EventStepResolved {
			journal[i].Type = "unknown_to_this_worker"
		}
	}
	return journal, err
}

func TestWorkerThatDoesNotKnowResolutionsReleasesTheExecution(t *testing.T) {
	for name, tc := range map[string]struct {
		charge func(context.Context) (chargeReceipt, error)
		retry  []sdk.RetryOption
	}{
		"OutcomeUnknown":        {unknownCharge, nil},
		"StartWithoutOutcome":   {crashedCharge, nil},
		"ConfirmedBeforeResult": {unknownCharge, []sdk.RetryOption{sdk.WithConfirmedRepeat(1)}},
		"ConfirmedStart":        {crashedCharge, []sdk.RetryOption{sdk.WithConfirmedRepeat(1)}},
	} {
		t.Run(name, func(t *testing.T) {
			run := chargeThenShip(t, tc.charge, sdk.WithMaxAttempts(1))
			if tc.retry != nil {
				if err := run.Client.Retry(context.Background(), run.id, tc.retry...); err != nil {
					t.Fatal(err)
				}
				mustCancel(t, run.Harness, run.id)
			}
			if err := run.resolve(1, chargeReceipt{ID: "ch_9"}); err != nil {
				t.Fatal(err)
			}
			old := engine.NewEmbedded(storeOfOldWorker{run.Store}, engine.Config{Clock: run.Clock, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			sdk.Register(old, run.wf)
			if n, err := old.ProcessOnce(context.Background(), 1); n != 1 || err != nil {
				t.Fatalf("ProcessOnce: n=%d err=%v", n, err)
			}
			if exec := expectStatus(t, run.Harness, run.id, storage.StatusFailed); !strings.Contains(exec.Error, "determinism violation") || run.charges != 1 {
				t.Fatalf("expected a mismatch without a second charge, got %q after %d charges", exec.Error, run.charges)
			}
			mustRetry(t, run.Harness, run.id)
			run.expectShippedOnce(t, "ch_9", 1)
		})
	}
}
