package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/storage"
)

type Store struct {
	pool     *pgxpool.Pool
	ownsPool bool
	clock    storage.Clock
}

var _ storage.Store = (*Store)(nil)

type Option func(*Store)

func WithClock(clock storage.Clock) Option {
	return func(s *Store) {
		if clock != nil {
			s.clock = clock
		}
	}
}

func New(pool *pgxpool.Pool, opts ...Option) *Store {
	store := &Store{pool: pool, clock: storage.RealClock{}}
	for _, opt := range opts {
		opt(store)
	}
	return store
}

func Open(ctx context.Context, dsn string, opts ...Option) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, describe("open", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, describe("open", err)
	}
	store := New(pool, opts...)
	store.ownsPool = true
	return store, nil
}

func (s *Store) Close() {
	if s.ownsPool {
		s.pool.Close()
	}
}
