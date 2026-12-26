package engine

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

func TestUnsettledClaimIsForgottenOnlyOnceItsLeaseIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		faults := storagetest.NewFaultyStore(memory.New(storage.RealClock{}))
		cfg := (&Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).withDefaults()
		held := &heldLeases{claims: make(map[string]heldClaim)}
		p := &poller{storage: newWorkerStorage(protocol.NewInProcessTransport(faults, nil), cfg, &observer{totals: &totals{}}), held: held, logger: cfg.Logger}
		if _, _, err := faults.CreateExecution(ctx, storage.Execution{ID: "exec", WorkflowName: "wf"}); err != nil {
			t.Fatal(err)
		}
		claimed, err := p.storage.claim(ctx, []string{"wf"}, 1)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("claim: %d err=%v", len(claimed), err)
		}
		exec := claimed[0].Execution
		cleanUp := func() {
			time.Sleep(cfg.LeaseTTL)
			p.forgetLostClaims(ctx)
		}

		held.add(exec)
		held.endUnsettled(exec)
		cleanUp()
		p.claimOutcomeUnknown = true
		if again, err := p.unansweredClaims(ctx, 1); err != nil || len(again) != 0 || !held.contains(exec) {
			t.Fatalf("an ended claim that is still leased could be dispatched again: %d err=%v", len(again), err)
		}

		if recovered, err := faults.RecoverExpired(ctx, storage.DefaultQueue, 1); len(recovered) != 1 || err != nil {
			t.Fatalf("RecoverExpired: recovered %+v err=%v", recovered, err)
		}
		outage := faults.Fail(storagetest.Target{Method: storagetest.MethodGetExecution})
		cleanUp()
		if !held.contains(exec) {
			t.Fatal("forgot a claim without an answer from the store")
		}
		outage.Release()
		cleanUp()
		if len(held.claims) != 0 {
			t.Fatalf("expected the lost claim to be forgotten, got %v", held.claims)
		}

		newer := exec
		newer.LeaseToken++
		held.add(newer)
		held.endUnsettled(exec)
		if len(held.unsettled()) != 0 || !held.contains(newer) {
			t.Fatal("an older turn marked a newer claim as ended")
		}
	})
}
