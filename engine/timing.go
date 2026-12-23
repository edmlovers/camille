package engine

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	maxStorageBackoff     = 5 * time.Second
	initialStorageBackoff = 100 * time.Millisecond
	minStorageCallTimeout = time.Second
	maxTimeoutGrowth      = 10
)

type storageTiming struct {
	renewInterval   time.Duration
	renewTimeout    time.Duration
	confirmAfter    time.Duration
	recoverInterval time.Duration
	probeInterval   time.Duration
	probeTimeout    time.Duration
	callTimeout     time.Duration
	backoff         RetryPolicy
	renewBackoff    RetryPolicy
}

func newStorageTiming(leaseTTL time.Duration) storageTiming {
	third := max(leaseTTL/3, time.Millisecond)
	sixth := max(leaseTTL/6, time.Millisecond)
	twelfth := max(leaseTTL/12, time.Millisecond)
	initial := max(min(initialStorageBackoff, leaseTTL/30), time.Millisecond)
	return storageTiming{
		renewInterval:   third,
		renewTimeout:    third,
		confirmAfter:    third + third/2,
		recoverInterval: sixth,
		probeInterval:   twelfth,
		probeTimeout:    sixth,
		callTimeout:     max(third, minStorageCallTimeout),
		backoff:         RetryPolicy{InitialInterval: initial, MaxInterval: min(maxStorageBackoff, sixth)},
		renewBackoff:    RetryPolicy{InitialInterval: initial, MaxInterval: min(maxStorageBackoff, twelfth)},
	}
}

func (t storageTiming) callTimeoutFor(try int) time.Duration {
	return t.callTimeout * time.Duration(min(try, maxTimeoutGrowth))
}

func (t storageTiming) backoffAfter(failures int) time.Duration {
	return withJitter(t.backoff.Backoff(failures))
}

func (t storageTiming) renewBackoffAfter(failures int) time.Duration {
	return withJitter(t.renewBackoff.Backoff(failures))
}

func withJitter(delay time.Duration) time.Duration {
	return delay/2 + rand.N(delay/2+1)
}

func pause(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return context.Cause(ctx)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
