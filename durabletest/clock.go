package durabletest

import (
	"time"

	"github.com/edmlovers/camille/storage/storagetest"
)

type VirtualClock struct {
	*storagetest.ManualClock
}

func NewVirtualClock(start time.Time) *VirtualClock {
	if start.IsZero() {
		start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &VirtualClock{ManualClock: storagetest.NewManualClock(start)}
}
