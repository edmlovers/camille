package engine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/protocol"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

const healthTTL = 30 * time.Second

func newObservedStorage(t *testing.T) (*workerStorage, *storagetest.FaultyStore) {
	t.Helper()
	faults := storagetest.NewFaultyStore(memory.New(storage.RealClock{}))
	cfg := Config{LeaseTTL: healthTTL}
	return newWorkerStorage(protocol.NewInProcessTransport(faults, nil), cfg.withDefaults(), &observer{totals: &totals{}}), faults
}

func TestCallsThatWroteNothingDoNotEndAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store, _ := newObservedStorage(t)
		if err := store.probe(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(healthTTL)
		if claimed, err := store.claim(ctx, []string{"order"}, 1); err != nil || len(claimed) != 0 {
			t.Fatalf("expected an empty claim, got %v %v", claimed, err)
		}
		if recovered, err := store.recoverExpired(ctx); err != nil || len(recovered) != 0 {
			t.Fatalf("expected an empty recovery, got %+v %v", recovered, err)
		}
		if err := store.renew(ctx, "missing", 1); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
		time.Sleep(time.Second)
		if wait := store.health.untilSettled(); wait != healthTTL {
			t.Fatalf("expected the full wait of %s, got %s", healthTTL, wait)
		}
		if err := store.probe(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if wait := store.health.untilSettled(); wait != healthTTL-time.Second {
			t.Fatalf("expected the wait to have started with the probe, got %s", wait)
		}
	})
}

func TestWritesThatHungThroughAnOutageRestartTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &storageHealth{gapLimit: healthTTL / 3, settleTime: healthTTL}
		health.recordDurableWrite(time.Now())
		var sent []time.Time
		for range 3 {
			time.Sleep(healthTTL / 4)
			sent = append(sent, time.Now())
		}
		time.Sleep(time.Second)
		for _, sentAt := range sent {
			health.recordDurableWrite(sentAt)
		}
		if wait := health.untilSettled(); wait != healthTTL {
			t.Fatalf("expected live workers to get %s to renew, got %s", healthTTL, wait)
		}
	})
}

func TestIdleWorkerProbesOnlyWhenNoWriteIsRecent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, faults := newObservedStorage(t)
		probes := faults.Delay(storagetest.Target{Method: storagetest.MethodProbe}, time.Nanosecond)
		probed := func(calls int) bool {
			ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
			defer cancel()
			return probes.Wait(ctx, calls) == nil
		}
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		r := &recoverer{storage: store, logger: slog.New(slog.DiscardHandler), wake: func() {}}
		go r.run(ctx)
		time.Sleep(10 * healthTTL)
		if !probed(115) || probed(125) {
			t.Fatal("expected an idle worker to probe about 12 times per lease TTL")
		}
		before := 121
		for range 240 {
			store.health.recordDurableWrite(time.Now())
			time.Sleep(healthTTL / 24)
		}
		if probed(before + 3) {
			t.Fatal("expected no probes while real writes succeed")
		}
	})
}
