package engine_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/durabletest/chaostest"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
)

func TestChaosOnMemoryStore(t *testing.T) {
	chaostest.Run(t, chaostest.Backend{
		LeaseTTL: 30 * time.Second,
		Isolate:  synctest.Test,
		Open: func(*testing.T) chaostest.Connect {
			store := memory.New(storage.RealClock{})
			return func(clock storage.Clock) storage.Store { return store.WithClock(clock) }
		},
	})
}
