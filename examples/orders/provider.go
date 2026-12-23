package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	usualDelay          = 500 * time.Millisecond
	chargeResponseDelay = 5 * time.Second
)

var errKeyClosed = errors.New("this idempotency key was already undone")

type fakeProvider struct {
	pool *pgxpool.Pool
}

type providerRecord struct {
	Key   string
	State string
	Calls int
}

func (p *fakeProvider) createTable(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS example_provider (
			key TEXT PRIMARY KEY,
			state TEXT NOT NULL,
			calls INT NOT NULL DEFAULT 1
		)`)
	return err
}

func (p *fakeProvider) ReserveStock(ctx context.Context, key, item string) error {
	log.Printf("provider: reserve %s", item)
	return p.apply(ctx, key)
}

func (p *fakeProvider) ReleaseStock(ctx context.Context, key string) error {
	log.Print("provider: release stock")
	return p.close(ctx, key)
}

func (p *fakeProvider) Charge(ctx context.Context, key string, cents int) error {
	if err := p.apply(ctx, key); err != nil {
		return err
	}
	log.Printf("provider: charged %d cents, the response arrives in %s", cents, chargeResponseDelay)
	return pause(ctx, chargeResponseDelay)
}

func (p *fakeProvider) WasCharged(ctx context.Context, key string) (bool, error) {
	var state string
	err := p.pool.QueryRow(ctx, "SELECT state FROM example_provider WHERE key = $1", key).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	log.Printf("provider: look up charge, found=%t", state == "done")
	return state == "done", err
}

func (p *fakeProvider) Refund(ctx context.Context, key string) error {
	log.Print("provider: refund")
	return p.close(ctx, key)
}

func (p *fakeProvider) Ship(ctx context.Context, key, item string) (string, error) {
	log.Printf("provider: ship %s", item)
	return "TRACK-1", p.apply(ctx, key)
}

func (p *fakeProvider) CancelShipment(ctx context.Context, key string) error {
	log.Print("provider: cancel shipment")
	return p.close(ctx, key)
}

func (p *fakeProvider) records(ctx context.Context, executionID string) ([]providerRecord, error) {
	rows, err := p.pool.Query(ctx, "SELECT key, state, calls FROM example_provider WHERE starts_with(key, $1) ORDER BY key", executionID+"/")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[providerRecord])
}

func (p *fakeProvider) apply(ctx context.Context, key string) error {
	if err := pause(ctx, usualDelay); err != nil {
		return err
	}
	var state string
	err := p.pool.QueryRow(ctx, `
		INSERT INTO example_provider (key, state) VALUES ($1, 'done')
		ON CONFLICT (key) DO UPDATE SET calls = example_provider.calls + 1
		RETURNING state`, key).Scan(&state)
	if err == nil && state == "undone" {
		return errKeyClosed
	}
	return err
}

func (p *fakeProvider) close(ctx context.Context, key string) error {
	if err := pause(ctx, usualDelay); err != nil {
		return err
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO example_provider (key, state) VALUES ($1, 'undone')
		ON CONFLICT (key) DO UPDATE SET state = 'undone', calls = example_provider.calls + 1`, key)
	return err
}

func pause(ctx context.Context, delay time.Duration) error {
	select {
	case <-time.After(delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
