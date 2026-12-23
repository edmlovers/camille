package durabletest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func decisionWorkflow() sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("order", func(ctx *sdk.Context, _ struct{}) (string, error) {
		decision, err := sdk.WaitForEvent[string](ctx, "decision", sdk.WithWaitTimeout(time.Hour))
		for err == nil && decision != "cancel" {
			decision, err = sdk.WaitForEvent[string](ctx, "decision", sdk.WithWaitTimeout(0))
		}
		if err == nil {
			return "refunded", nil
		}
		if !errors.Is(err, sdk.ErrTimeout) {
			return "", err
		}
		return "shipped", nil
	})
}

func TestDrainingOneDecisionSignalSeesACancellationBehindAnApproval(t *testing.T) {
	for want, decisions := range map[string][]string{"shipped": {"approve"}, "refunded": {"approve", "approve", "cancel"}} {
		t.Run(want, func(t *testing.T) {
			h := durabletest.New(t)
			wf := decisionWorkflow()
			durabletest.Register(h, wf)
			handle := durabletest.Start(h, wf, struct{}{})
			for i, decision := range decisions {
				durabletest.Signal(h, handle.ID, string(rune('a'+i)), "decision", decision)
			}
			h.Drain()
			mustResult(t, handle, want)
			expectSameReplay(t, h, wf, handle.ID)
		})
	}
}

func TestDeadlineOfAWaitKeepsRunningWhileTheExecutionIsFinished(t *testing.T) {
	for want, buffered := range map[string]bool{"shipped": false, "refunded": true} {
		t.Run(want, func(t *testing.T) {
			h := durabletest.New(t)
			wf := decisionWorkflow()
			handle := durabletest.Start(h, wf, struct{}{}, sdk.WithMaxAttempts(1))
			durabletest.Register(h, wf)
			h.Drain()
			durabletest.Register(h, sdk.NewWorkflow("order", func(*sdk.Context, struct{}) (string, error) { return "", errors.New("bad deploy") }))
			if buffered {
				durabletest.Signal(h, handle.ID, "a", "decision", "cancel")
			}
			h.Advance(time.Hour)
			expectStatus(t, h, handle.ID, storage.StatusFailed)
			if err := sdk.Signal(context.Background(), h.Client, handle.ID, "b", "decision", "cancel"); !errors.Is(err, storage.ErrExecutionFinished) {
				t.Fatalf("expected a failed execution to accept no signal, got %v", err)
			}
			durabletest.Register(h, wf)
			mustRetry(t, h, handle.ID)
			mustResult(t, handle, want)
		})
	}
}
