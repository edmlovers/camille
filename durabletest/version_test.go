package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
)

type versioned struct {
	ran     []string
	failing string
}

func (v *versioned) step(ctx *sdk.Context, key string) error {
	_, err := sdk.Step(ctx, key, func(context.Context) (int, error) {
		v.ran = append(v.ran, key)
		if key == v.failing {
			return 0, errors.New("unavailable")
		}
		return 1, nil
	})
	return err
}

func versionedWorkflow(body func(ctx *sdk.Context) error) sdk.WorkflowDef[struct{}, string] {
	return sdk.NewWorkflow("versioned", func(ctx *sdk.Context, _ struct{}) (string, error) { return "done", body(ctx) })
}

func TestVersionKeepsItsFirstValueForTheWholeExecution(t *testing.T) {
	const rounds = 3
	body := func(v *versioned, newest int) func(ctx *sdk.Context) error {
		return func(ctx *sdk.Context) error {
			for range rounds {
				if err := v.step(ctx, fmt.Sprint("v", sdk.Version(ctx, "auth-capture", 1, newest))); err != nil {
					return err
				}
				sdk.Sleep(ctx, time.Minute)
			}
			return nil
		}
	}
	for name, tc := range map[string]struct {
		first, second int
		want          string
	}{"Upgrade": {1, 2, "v1"}, "Unchanged": {2, 2, "v2"}} {
		t.Run(name, func(t *testing.T) {
			h, v := durabletest.New(t), &versioned{}
			durabletest.Register(h, versionedWorkflow(body(v, tc.first)))
			handle := durabletest.Start(h, versionedWorkflow(body(v, tc.first)), struct{}{})
			h.Drain()
			second := versionedWorkflow(body(v, tc.second))
			durabletest.Register(h, second)
			for range rounds {
				h.Advance(time.Minute)
			}
			mustResult(t, handle, "done")
			if !slices.Equal(v.ran, slices.Repeat([]string{tc.want}, rounds)) {
				t.Fatalf("expected every round to use %s, got %v", tc.want, v.ran)
			}
			expectSameReplay(t, h, second, handle.ID)
		})
	}
}

func TestVersionAddedBeforeRecordedEventsKeepsTheOldPath(t *testing.T) {
	for name, tc := range map[string]struct {
		old, new func(v *versioned, ctx *sdk.Context) error
		want     []string
		fresh    []string
	}{
		"BeforeAStep": {
			old: func(v *versioned, ctx *sdk.Context) error {
				_ = v.step(ctx, "charge")
				sdk.Sleep(ctx, time.Minute)
				return nil
			},
			new: func(v *versioned, ctx *sdk.Context) error {
				if sdk.Version(ctx, "fraud-check", 0, 1) == 1 {
					_ = v.step(ctx, "fraud")
				}
				_ = v.step(ctx, "charge")
				sdk.Sleep(ctx, time.Minute)
				return nil
			},
			want: []string{"charge"}, fresh: []string{"fraud", "charge"},
		},
		"InALoop": {
			old: func(v *versioned, ctx *sdk.Context) error {
				for range 2 {
					_ = v.step(ctx, "charge")
					sdk.Sleep(ctx, time.Minute)
				}
				return nil
			},
			new: func(v *versioned, ctx *sdk.Context) error {
				for range 2 {
					_ = v.step(ctx, []string{"charge", "authorize"}[sdk.Version(ctx, "authorize", 0, 1)])
					sdk.Sleep(ctx, time.Minute)
				}
				return nil
			},
			want: []string{"charge", "charge"}, fresh: []string{"authorize", "authorize"},
		},
		"NextToAnotherChange": {
			old: func(v *versioned, ctx *sdk.Context) error {
				_ = v.step(ctx, fmt.Sprint("tax-", sdk.Version(ctx, "tax", 0, 1)))
				sdk.Sleep(ctx, time.Minute)
				return nil
			},
			new: func(v *versioned, ctx *sdk.Context) error {
				before, tax, after := sdk.Version(ctx, "before", 0, 1), sdk.Version(ctx, "tax", 0, 1), sdk.Version(ctx, "after", 0, 1)
				if before+after > 0 {
					_ = v.step(ctx, fmt.Sprint("extra-", before, after))
				}
				_ = v.step(ctx, fmt.Sprint("tax-", tax))
				sdk.Sleep(ctx, time.Minute)
				_ = v.step(ctx, fmt.Sprint("late-", sdk.Version(ctx, "before", 0, 1), sdk.Version(ctx, "late", 0, 1)))
				return nil
			},
			want: []string{"tax-1", "late-0 1"}, fresh: []string{"extra-1 1", "tax-1", "late-1 1"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, v := durabletest.New(t), &versioned{}
			bind := func(body func(*versioned, *sdk.Context) error) sdk.WorkflowDef[struct{}, string] {
				return versionedWorkflow(func(ctx *sdk.Context) error { return body(v, ctx) })
			}
			durabletest.Register(h, bind(tc.old))
			handle := durabletest.Start(h, bind(tc.old), struct{}{})
			h.Drain()
			current := bind(tc.new)
			durabletest.Register(h, current)
			for range 2 {
				h.Advance(time.Minute)
			}
			if exec := expectStatus(t, h, handle.ID, storage.StatusCompleted); exec.Attempt != 0 || !slices.Equal(v.ran, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, v.ran)
			}
			expectSameReplay(t, h, current, handle.ID)

			v.ran = nil
			fresh := durabletest.Start(h, current, struct{}{})
			h.Drain()
			for range 2 {
				h.Advance(time.Minute)
			}
			mustResult(t, fresh, "done")
			if !slices.Equal(v.ran, tc.fresh) {
				t.Fatalf("expected a new execution to run %v, got %v", tc.fresh, v.ran)
			}
			expectSameReplay(t, h, current, fresh.ID)
		})
	}
}

func TestVersionAcrossRetries(t *testing.T) {
	h, v := durabletest.New(t), &versioned{failing: "charge"}
	old := versionedWorkflow(func(ctx *sdk.Context) error { return v.step(ctx, "charge") })
	current := versionedWorkflow(func(ctx *sdk.Context) error {
		if sdk.Version(ctx, "authorize", 0, 1) == 1 {
			return v.step(ctx, "authorize")
		}
		return v.step(ctx, "charge")
	})
	durabletest.Register(h, old)
	inFlight := durabletest.Start(h, old, struct{}{})
	h.Drain()
	expectStatus(t, h, inFlight.ID, storage.StatusFailed)
	durabletest.Register(h, current)
	mustRetry(t, h, inFlight.ID)
	v.failing = "authorize"
	mustRetry(t, h, inFlight.ID)
	mustResult(t, inFlight, "done")

	fresh := durabletest.Start(h, current, struct{}{})
	h.Drain()
	expectStatus(t, h, fresh.ID, storage.StatusFailed)
	v.failing = ""
	mustRetry(t, h, fresh.ID)
	mustResult(t, fresh, "done")
	if want := []string{"charge", "charge", "charge", "authorize", "authorize"}; !slices.Equal(v.ran, want) {
		t.Fatalf("expected %v, got %v", want, v.ran)
	}
	expectSameReplay(t, h, current, inFlight.ID)
	expectSameReplay(t, h, current, fresh.ID)
}

func TestVersionMismatchesAreStillDetected(t *testing.T) {
	marker := func(changeID string, value string) storage.JournalEvent {
		return storage.JournalEvent{Type: storage.EventVersionMarker, StepKey: changeID, Payload: []byte(value)}
	}
	charge := storage.JournalEvent{Type: storage.EventStepCompleted, StepKey: "charge"}
	version := func(ctx *sdk.Context, changeID string) { sdk.Version(ctx, changeID, 0, 1) }
	for name, tc := range map[string]struct {
		journal []storage.JournalEvent
		body    func(ctx *sdk.Context)
		seq     int64
		detail  string
	}{
		"CallRemoved":           {[]storage.JournalEvent{marker("a", "1"), charge}, func(*sdk.Context) {}, 1, ""},
		"OrderSwapped":          {[]storage.JournalEvent{marker("a", "1"), marker("b", "1"), charge}, func(ctx *sdk.Context) { version(ctx, "b"); version(ctx, "a") }, 2, ""},
		"NewerThanSupported":    {[]storage.JournalEvent{marker("a", "2"), charge}, func(ctx *sdk.Context) { version(ctx, "a") }, 1, "outside supported range"},
		"OlderThanSupported":    {[]storage.JournalEvent{marker("a", "0"), charge}, func(ctx *sdk.Context) { sdk.Version(ctx, "a", 1, 2) }, 1, "outside supported range"},
		"LaterCallUnsupported":  {[]storage.JournalEvent{marker("a", "0"), charge}, func(ctx *sdk.Context) { version(ctx, "a"); sdk.Version(ctx, "a", 1, 2) }, 1, "outside supported range"},
		"MissedCallUnsupported": {[]storage.JournalEvent{charge}, func(ctx *sdk.Context) { version(ctx, "a"); sdk.Version(ctx, "a", 1, 2) }, 1, "outside supported range"},
		"ChangeIDReusedEarlier": {[]storage.JournalEvent{charge, marker("a", "1")}, func(ctx *sdk.Context) {
			version(ctx, "a")
			_, _ = sdk.Step(ctx, "charge", func(context.Context) (int, error) { return 1, nil })
			version(ctx, "a")
		}, 2, "already"},
		"CorruptValue": {[]storage.JournalEvent{marker("a", "{"), charge}, func(ctx *sdk.Context) { version(ctx, "a") }, 1, "corrupt"},
	} {
		t.Run(name, func(t *testing.T) {
			for i := range tc.journal {
				tc.journal[i].Seq = int64(i + 1)
			}
			wf := versionedWorkflow(func(ctx *sdk.Context) error {
				tc.body(ctx)
				_, err := sdk.Step(ctx, "charge", func(context.Context) (int, error) { return 1, nil })
				return err
			})
			_, err := engine.Replay(context.Background(), "replayed", wf.Wrap(), nil, tc.journal, nil, nil)
			var mismatch *sdk.DeterminismError
			if !errors.As(err, &mismatch) || mismatch.Seq != tc.seq || !strings.Contains(err.Error(), tc.detail) {
				t.Fatalf("expected a mismatch at seq %d with %q, got %v", tc.seq, tc.detail, err)
			}
		})
	}
}

func TestOldCodeReleasesAnExecutionThatRecordedANewerVersion(t *testing.T) {
	h, v := durabletest.New(t), &versioned{}
	body := func(newest int) sdk.WorkflowDef[struct{}, string] {
		return versionedWorkflow(func(ctx *sdk.Context) error {
			for range 2 {
				_ = v.step(ctx, fmt.Sprint("v", sdk.Version(ctx, "change", 1, newest)))
				sdk.Sleep(ctx, time.Minute)
			}
			return nil
		})
	}
	durabletest.Register(h, body(2))
	handle := durabletest.Start(h, body(2), struct{}{})
	h.Drain()
	durabletest.Register(h, body(1))
	h.Advance(time.Minute)
	if released := expectStatus(t, h, handle.ID, storage.StatusPending); released.Attempt != 1 {
		t.Fatalf("expected a counted release, got %+v", released)
	}
	durabletest.Register(h, body(2))
	h.Advance(time.Hour)
	h.Advance(time.Hour)
	mustResult(t, handle, "done")
	if !slices.Equal(v.ran, []string{"v2", "v2"}) {
		t.Fatalf("expected only version 2, got %v", v.ran)
	}
}
