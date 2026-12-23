package protocol

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/edmlovers/camille/storage"
)

const (
	clientCallTries    = 6
	clientCallBudget   = 10 * time.Second
	clientInitialDelay = 50 * time.Millisecond
	wakeLookupTimeout  = time.Second
)

func retryBriefly(ctx context.Context, call func(context.Context) error) error {
	budget, cancel := context.WithTimeout(ctx, clientCallBudget)
	defer cancel()
	delay := clientInitialDelay
	for try := 1; ; try++ {
		err := call(budget)
		if !storage.IsTransient(err) {
			return err
		}
		if ctx.Err() == nil && budget.Err() == nil && try < clientCallTries {
			timer := time.NewTimer(delay/2 + rand.N(delay/2+1))
			select {
			case <-timer.C:
				delay *= 2
				continue
			case <-budget.Done():
				timer.Stop()
			}
		}
		if ctx.Err() != nil {
			return fmt.Errorf("camille: gave up waiting for storage: %w (last error: %w)", context.Cause(ctx), err)
		}
		return fmt.Errorf("camille: storage did not accept the request: %w", err)
	}
}
