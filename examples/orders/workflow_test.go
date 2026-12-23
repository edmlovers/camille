package main

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

var errConnectionReset = errors.New("connection reset")

type testProvider struct {
	done, closed map[string]bool
	charges      int
	shipCalls    int
	beforeCharge func() error
	afterCharge  func() error
	shipError    error
	refundError  error
}

func (p *testProvider) apply(ctx context.Context, key string) error {
	if p.closed[key] {
		return errKeyClosed
	}
	p.done[key] = true
	return ctx.Err()
}

func (p *testProvider) close(key string) error {
	delete(p.done, key)
	p.closed[key] = true
	return nil
}

func (p *testProvider) ReserveStock(ctx context.Context, key, _ string) error {
	return p.apply(ctx, key)
}

func (p *testProvider) Charge(ctx context.Context, key string, _ int) error {
	p.charges++
	if p.beforeCharge != nil {
		return p.beforeCharge()
	}
	if err := p.apply(ctx, key); err != nil || p.afterCharge == nil {
		return err
	}
	return p.afterCharge()
}

func (p *testProvider) Ship(ctx context.Context, key, _ string) (string, error) {
	p.shipCalls++
	return "TRACK-1", errors.Join(p.apply(ctx, key), p.shipError)
}

func (p *testProvider) WasCharged(_ context.Context, key string) (bool, error) {
	return p.done[key], nil
}

func (p *testProvider) Refund(_ context.Context, key string) error {
	if p.refundError != nil {
		return p.refundError
	}
	return p.close(key)
}

func (p *testProvider) ReleaseStock(_ context.Context, key string) error   { return p.close(key) }
func (p *testProvider) CancelShipment(_ context.Context, key string) error { return p.close(key) }

func TestOrder(t *testing.T) {
	const wait = time.Hour
	approve := []Decision{{Approved: true}}
	loseConnection := func() error { return errConnectionReset }
	decline := func() error { return errDeclined }
	crash := func() error { runtime.Goexit(); return nil }

	for name, tc := range map[string]struct {
		decisions    []Decision
		beforeCharge func() error
		afterCharge  func() error
		shipError    error
		want         Result
		shipCalls    int
	}{
		"approved":                  {decisions: approve, want: Result{Status: "shipped", Tracking: "TRACK-1"}, shipCalls: 1},
		"rejected":                  {decisions: []Decision{{Approved: false}}, want: Result{Status: "undone", Reason: "the order was rejected"}},
		"rejected after approval":   {decisions: []Decision{{Approved: true}, {Approved: false}}, want: Result{Status: "undone", Reason: "the order was rejected"}},
		"no decision":               {want: Result{Status: "undone", Reason: "nobody decided in time"}},
		"declined":                  {beforeCharge: decline, want: Result{Status: "undone", Reason: "card declined"}},
		"charged, response lost":    {decisions: approve, afterCharge: loseConnection, want: Result{Status: "shipped", Tracking: "TRACK-1"}, shipCalls: 1},
		"charged, worker crashed":   {decisions: approve, afterCharge: crash, want: Result{Status: "shipped", Tracking: "TRACK-1"}, shipCalls: 1},
		"not charged, request lost": {decisions: approve, beforeCharge: loseConnection, want: Result{Status: "undone", Reason: "the payment did not go through"}},
		"carrier keeps failing":     {decisions: approve, shipError: errConnectionReset, want: Result{Status: "undone", Reason: "connection reset"}, shipCalls: 5},
	} {
		t.Run(name, func(t *testing.T) {
			provider := &testProvider{
				done:         map[string]bool{},
				closed:       map[string]bool{},
				beforeCharge: tc.beforeCharge,
				afterCharge:  tc.afterCharge,
				shipError:    tc.shipError,
			}
			h := durabletest.New(t)
			workflow := newOrderWorkflow(provider, wait)
			durabletest.Register(h, workflow)
			handle := durabletest.Start(h, workflow, Order{ID: "order-1", Item: "book", Cents: 1999}, sdk.WithIdempotencyKey("order-1"))
			for i, decision := range tc.decisions {
				durabletest.Signal(h, handle.ID, string(rune('a'+i)), decisionSignal, decision)
			}
			h.Drain()
			for range 10 {
				h.Advance(time.Minute)
			}
			h.Advance(wait)

			got, err := handle.Result(context.Background())
			if err != nil || got != tc.want {
				t.Fatalf("got %+v, %v; want %+v", got, err, tc.want)
			}
			if provider.charges != 1 || provider.shipCalls != tc.shipCalls {
				t.Fatalf("got %d charges and %d calls to ship; want 1 and %d", provider.charges, provider.shipCalls, tc.shipCalls)
			}
			if tc.want.Status == "undone" && (len(provider.done) != 0 || len(provider.closed) != 3) {
				t.Fatalf("something was not undone: done=%v closed=%v", provider.done, provider.closed)
			}
		})
	}
}

func TestRetryFinishesAnUndoThatFailed(t *testing.T) {
	provider := &testProvider{done: map[string]bool{}, closed: map[string]bool{}, refundError: errConnectionReset}
	h := durabletest.New(t)
	workflow := newOrderWorkflow(provider, time.Hour)
	durabletest.Register(h, workflow)
	handle := durabletest.Start(h, workflow, Order{ID: "order-1", Item: "book", Cents: 1999})
	durabletest.Signal(h, handle.ID, "a", decisionSignal, Decision{Approved: false})
	h.Drain()
	for range 10 {
		h.Advance(time.Minute)
	}
	if execution, err := handle.Get(context.Background()); err != nil || execution.Status != storage.StatusFailed {
		t.Fatalf("got status %s, %v; want failed", execution.Status, err)
	}

	provider.refundError = nil
	if err := h.Client.Retry(context.Background(), handle.ID); err != nil {
		t.Fatal(err)
	}
	h.Drain()
	got, err := handle.Result(context.Background())
	if err != nil || got.Status != "undone" || len(provider.done) != 0 || provider.charges != 1 {
		t.Fatalf("got %+v, %v with done=%v and %d charges", got, err, provider.done, provider.charges)
	}
}
