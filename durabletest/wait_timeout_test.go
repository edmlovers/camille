package durabletest_test

import (
	"errors"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

func TestWaitWithoutTimeLeftOnlyTakesABufferedSignal(t *testing.T) {
	for name, timeout := range map[string]time.Duration{"Zero": 0, "Negative": -time.Hour} {
		for _, buffered := range []bool{false, true} {
			t.Run(name+map[bool]string{true: "/Buffered", false: "/Empty"}[buffered], func(t *testing.T) {
				h := durabletest.New(t)
				wf := sdk.NewWorkflow("payment", func(ctx *sdk.Context, _ struct{}) (string, error) {
					first, err := sdk.WaitForEvent[string](ctx, "paid", sdk.WithWaitTimeout(timeout))
					if errors.Is(err, sdk.ErrTimeout) {
						first = "timeout"
					}
					second, err := sdk.WaitForEvent[string](ctx, "paid")
					return first + "/" + second, err
				})
				durabletest.Register(h, wf)
				handle := durabletest.Start(h, wf, struct{}{})
				first, outcome := "timeout", storage.EventSignalTimedOut
				if buffered {
					first, outcome = "early", storage.EventSignalReceived
					durabletest.Signal(h, handle.ID, "s1", "paid", "early")
				}
				h.Drain()
				expectStatus(t, h, handle.ID, storage.StatusWaiting)
				expectEvents(t, h, handle.ID, storage.EventWaitSignal, outcome, storage.EventWaitSignal)
				h.Advance(1000 * time.Hour)
				expectStatus(t, h, handle.ID, storage.StatusWaiting)
				durabletest.Signal(h, handle.ID, "s2", "paid", "late")
				h.Drain()
				mustResult(t, handle, first+"/late")
				expectSameReplay(t, h, wf, handle.ID)
			})
		}
	}
}
