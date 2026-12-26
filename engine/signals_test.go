package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/memory"
	"github.com/edmlovers/camille/storage/storagetest"
)

type incidentLog struct {
	mu        sync.Mutex
	incidents []string
}

func (l *incidentLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.incidents = append(l.incidents, fmt.Sprintf(format, args...))
}

func (l *incidentLog) hooks() engine.Hooks {
	return engine.Hooks{
		OnLeaseLost: func(ev engine.LeaseLost) { l.add("lease of %s lost: %v", ev.Execution.ID, ev.Err) },
		OnLeasesRecovered: func(ev engine.LeasesRecovered) {
			for _, exec := range ev.Executions {
				l.add("%s recovered as %s", exec.ID, exec.Status)
			}
		},
		OnMismatch:   func(ev engine.Mismatch) { l.add("%s mismatched on attempt %d", ev.Execution.ID, ev.Attempt) },
		OnPoisonPill: func(ev engine.PoisonPill) { l.add("%s poisoned on attempt %d", ev.Execution.ID, ev.Attempt) },
		OnOutcomeUnknown: func(ev engine.OutcomeUnknown) {
			l.add("outcome of %s/%s started at %d unknown: %s", ev.Execution.ID, ev.StepKey, ev.StartSeq, ev.Reason)
		},
		OnStorageUnavailable: func(ev engine.StorageUnavailable) { l.add("storage unavailable") },
		OnStorageRestored:    func(ev engine.StorageRestored) { l.add("storage restored") },
	}
}

func (l *incidentLog) expect(t *testing.T, want ...string) {
	t.Helper()
	synctest.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Equal(l.incidents, want) {
		t.Fatalf("expected incidents %q, got %q", want, l.incidents)
	}
}

type monitored struct {
	log    incidentLog
	store  *memory.Store
	faults *storagetest.FaultyStore
	engine *engine.Engine
}

func newMonitored(configure ...func(*engine.Config)) *monitored {
	m := &monitored{store: memory.New(storage.RealClock{})}
	m.faults = storagetest.NewFaultyStore(m.store)
	cfg := quietConfig(storage.RealClock{})
	cfg.Hooks = m.log.hooks()
	for _, apply := range configure {
		apply(&cfg)
	}
	m.engine = engine.NewEmbedded(m.faults, cfg)
	return m
}

func (m *monitored) expectTotals(t *testing.T, want engine.Totals) {
	t.Helper()
	if got := m.engine.Snapshot().Totals; got != want {
		t.Fatalf("expected totals %+v, got %+v", want, got)
	}
}

func heldStep(name string, opts ...sdk.StepOption) (wf sdk.WorkflowDef[struct{}, string], proceed chan struct{}) {
	proceed = make(chan struct{})
	return sdk.NewWorkflow(name, func(ctx *sdk.Context, _ struct{}) (string, error) {
		return sdk.Step(ctx, "work", func(context.Context) (string, error) {
			<-proceed
			return "done", nil
		}, opts...)
	}), proceed
}

func TestSnapshotShowsAnOutageWhileItLasts(t *testing.T) {
	for name, begin := range map[string]func(*storagetest.FaultyStore) *storagetest.Fault{
		"Rejecting":  (*storagetest.FaultyStore).StartOutage,
		"OnlyWrites": (*storagetest.FaultyStore).StartWriteOutage,
		"Hanging":    func(faults *storagetest.FaultyStore) *storagetest.Fault { return faults.Hold(storagetest.Target{}) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMonitored()
				wf, proceed := heldStep("paid")
				sdk.Register(m.engine, wf)
				mustStart(t, m.engine, wf, "a")
				defer startRun(t, m.engine)()
				time.Sleep(time.Hour)
				before := m.engine.Snapshot()
				if before.Capacity != 8 || before.ActiveExecutions != 1 || before.StorageUnavailableFor != 0 || before.RetryingCheckpoints != 0 {
					t.Fatalf("unexpected healthy snapshot %+v", before)
				}

				outage := begin(m.faults)
				close(proceed)
				time.Sleep(leaseTTL)
				during := m.engine.Snapshot()
				if during.StorageUnavailableFor < 5*leaseTTL/6 || during.StorageUnavailableFor > leaseTTL {
					t.Fatalf("expected an outage of about %s, got %s", leaseTTL, during.StorageUnavailableFor)
				}
				if during.RetryingCheckpoints != 1 || during.OldestRetryingCheckpoint != leaseTTL || during.ActiveExecutions != 1 {
					t.Fatalf("expected one checkpoint retried for %s, got %+v", leaseTTL, during)
				}
				time.Sleep(time.Second)
				if later := m.engine.Snapshot(); later.StorageUnavailableFor != during.StorageUnavailableFor+time.Second || later.OldestRetryingCheckpoint != leaseTTL+time.Second {
					t.Fatalf("expected both ages to grow with time, got %+v", later)
				}
				m.log.expect(t, "storage unavailable")

				outage.Release()
				time.Sleep(leaseTTL)
				after := m.engine.Snapshot()
				if after.StorageUnavailableFor != 0 || after.RetryingCheckpoints != 0 || after.OldestRetryingCheckpoint != 0 || after.ActiveExecutions != 0 {
					t.Fatalf("expected a healthy snapshot after the outage, got %+v", after)
				}
				m.log.expect(t, "storage unavailable", "storage restored")
				m.expectTotals(t, engine.Totals{StorageOutages: 1})
			})
		})
	}
}

func TestSnapshotShowsStorageThatWasNeverAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored()
		m.faults.StartOutage()
		stop := startRun(t, m.engine)
		time.Sleep(time.Minute)
		if snapshot := m.engine.Snapshot(); snapshot.StorageUnavailableFor != time.Minute || snapshot.Backlog.Measured {
			t.Fatalf("expected an outage since the start, got %+v", snapshot)
		}
		stop()
		if snapshot := m.engine.Snapshot(); snapshot.Capacity != 0 || snapshot.StorageUnavailableFor != 0 {
			t.Fatalf("expected a stopped worker to report no gauges, got %+v", snapshot)
		}
	})
}

func TestIsolatedErrorsAndShutdownAreNoOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored(func(cfg *engine.Config) { cfg.ShutdownGracePeriod = time.Hour })
		m.faults.StartChaos(storagetest.Chaos{Seed: 3, ErrorRate: 0.2})
		wf, proceed := heldStep("slow")
		sdk.Register(m.engine, wf)
		mustStart(t, m.engine, wf, "a")
		stop := startRun(t, m.engine)
		watch := func(stage string) {
			for range 3000 {
				time.Sleep(100 * time.Millisecond)
				if unavailable := m.engine.Snapshot().StorageUnavailableFor; unavailable != 0 {
					t.Fatalf("%s: reported an outage of %s", stage, unavailable)
				}
			}
		}
		watch("running")
		m.expectTotals(t, engine.Totals{})
		stopped := make(chan struct{})
		go func() { stop(); close(stopped) }()
		watch("draining")
		close(proceed)
		<-stopped
		m.log.expect(t)
	})
}

func TestLostLeaseIsReportedOnceAndWhileTheStepStillRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored(func(cfg *engine.Config) { cfg.MaxConcurrency = 1 })
		wf, proceed := heldStep("slow")
		sdk.Register(m.engine, wf)
		mustStart(t, m.engine, wf, "a")
		defer startRun(t, m.engine)()
		time.Sleep(time.Second)
		ahead := m.store.WithClock(skewedBy(time.Hour))
		if recovered, err := ahead.RecoverExpired(context.Background(), storage.DefaultQueue, 1); len(recovered) != 1 || err != nil {
			t.Fatalf("RecoverExpired: recovered %+v err=%v", recovered, err)
		}
		time.Sleep(leaseTTL / 2)
		lost := fmt.Sprintf("lease of a lost: %v", storage.ErrStaleLease)
		m.log.expect(t, lost)
		close(proceed)
		time.Sleep(leaseTTL)
		m.log.expect(t, lost)
		m.expectTotals(t, engine.Totals{LeasesLost: 1})
	})
}

type skewedBy time.Duration

func (s skewedBy) Now() time.Time { return time.Now().UTC().Add(time.Duration(s)) }

type slowRelease struct {
	storage.Store
}

func (s slowRelease) CommitTurn(ctx context.Context, req storage.CommitTurnRequest) (storage.CommitTurnResult, error) {
	result, err := s.Store.CommitTurn(ctx, req)
	if !req.KeepLease {
		time.Sleep(leaseTTL)
	}
	return result, err
}

func TestRenewalRefusedAfterTheReleaseIsNoLostLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log incidentLog
		cfg := quietConfig(storage.RealClock{})
		cfg.Hooks = log.hooks()
		eng := engine.NewEmbedded(slowRelease{memory.New(storage.RealClock{})}, cfg)
		var runs atomic.Int64
		wf := countedStep("quick", &runs)
		sdk.Register(eng, wf)
		handle := mustStart(t, eng, wf, "a")
		defer startRun(t, eng)()
		time.Sleep(2 * leaseTTL)
		if exec := mustGet(t, handle); exec.Status != storage.StatusCompleted {
			t.Fatalf("expected completion, got %s", exec.Status)
		}
		log.expect(t)
	})
}

func TestRecoveredLeasesAndPoisonPillsAreReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored()
		var runs atomic.Int64
		wf := countedStep("crashed", &runs)
		sdk.Register(m.engine, wf)
		mustStart(t, m.engine, wf, "a")
		mustStart(t, m.engine, wf, "b", sdk.WithMaxAttempts(1))
		if claimed, err := m.store.ClaimExecutions(context.Background(), "crashed", storage.DefaultQueue, []string{wf.Name()}, leaseTTL, 2); err != nil || len(claimed) != 2 {
			t.Fatalf("claimed %d err=%v", len(claimed), err)
		}
		defer startRun(t, m.engine)()
		time.Sleep(2 * leaseTTL)
		m.log.expect(t, "a recovered as pending", "b recovered as failed", "b poisoned on attempt 1")
		m.expectTotals(t, engine.Totals{LeasesRecovered: 2, PoisonPills: 1})
	})
}

func TestMismatchesAreReportedUntilTheExecutionIsPoisoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored()
		wf := sdk.NewWorkflow("changed", func(ctx *sdk.Context, _ struct{}) (string, error) {
			return fmt.Sprint(sdk.Version(ctx, "invalid", 2, 1)), nil
		})
		sdk.Register(m.engine, wf)
		mustStart(t, m.engine, wf, "a", sdk.WithMaxAttempts(2))
		defer startRun(t, m.engine)()
		time.Sleep(time.Second)
		m.log.expect(t, "a mismatched on attempt 1")
		time.Sleep(time.Minute)
		m.log.expect(t, "a mismatched on attempt 1", "a mismatched on attempt 2", "a poisoned on attempt 2")
		m.expectTotals(t, engine.Totals{Mismatches: 2, PoisonPills: 1})
	})
}

func TestUnknownOutcomeIsReportedOnceItIsRecorded(t *testing.T) {
	for name, cancelMeanwhile := range map[string]bool{"Handled": false, "ExecutionCanceled": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMonitored()
				wf := sdk.NewWorkflow("payment", func(ctx *sdk.Context, _ struct{}) (string, error) {
					_, err := sdk.Step(ctx, "charge", func(context.Context) (string, error) {
						if cancelMeanwhile {
							if err := m.store.CancelExecution(context.Background(), ctx.ExecutionID()); err != nil {
								t.Error(err)
							}
						}
						return "", fmt.Errorf("connection reset: %w", sdk.ErrOutcomeUnknown)
					}, sdk.WithAtMostOnce())
					if !errors.Is(err, sdk.ErrOutcomeUnknown) {
						return "", err
					}
					return "looked up", nil
				})
				sdk.Register(m.engine, wf)
				m.faults.DropResponse(storagetest.Target{Method: storagetest.MethodCommitTurn, Skip: 1, Times: 1})
				mustStart(t, m.engine, wf, "a")
				defer startRun(t, m.engine)()
				time.Sleep(leaseTTL)
				m.log.expect(t, "outcome of a/charge started at 1 unknown: "+fmt.Errorf("connection reset: %w", sdk.ErrOutcomeUnknown).Error())
				m.expectTotals(t, engine.Totals{OutcomesUnknown: 1})
			})
		})
	}
}

func TestBacklogIsMeasuredAtItsOwnRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored(func(cfg *engine.Config) {
			cfg.MaxConcurrency = 1
			cfg.BacklogInterval = time.Minute
		})
		measurements := m.faults.Delay(storagetest.Target{Method: storagetest.MethodMeasureBacklog}, time.Nanosecond)
		wf, proceed := heldStep("known")
		orphan, _ := heldStep("orphan")
		idle, _ := heldStep("idle")
		sdk.Register(m.engine, wf)
		sdk.Register(m.engine, idle)
		defer startRun(t, m.engine)()
		time.Sleep(time.Second)
		for i := range 3 {
			mustStart(t, m.engine, wf, fmt.Sprint("known-", i))
		}
		mustStart(t, m.engine, orphan, "orphan-0")
		time.Sleep(time.Minute)

		want := []engine.WorkflowBacklog{
			{WorkflowName: "known", Registered: true, Ready: 2, OldestReadyFor: 59 * time.Second},
			{WorkflowName: "orphan", Ready: 1, OldestReadyFor: 59 * time.Second},
			{WorkflowName: "idle", Registered: true},
		}
		backlog := m.engine.Snapshot().Backlog
		if !backlog.Measured || backlog.Age.Round(time.Millisecond) != time.Second || !slices.EqualFunc(backlog.Workflows, want, func(got, want engine.WorkflowBacklog) bool {
			got.OldestReadyFor = got.OldestReadyFor.Round(time.Millisecond)
			return got == want
		}) {
			t.Fatalf("expected %+v, got %+v", want, backlog)
		}
		if unregistered := backlog.Unregistered(); unregistered.Ready != 1 || unregistered.OldestReadyFor.Round(time.Second) != 59*time.Second {
			t.Fatalf("expected one execution without a registered workflow, got %+v", unregistered)
		}

		outage := m.faults.StartOutage()
		time.Sleep(time.Hour)
		if stale := m.engine.Snapshot().Backlog; stale.Age.Round(time.Second) != time.Hour+time.Second || stale.Unregistered().Ready != 1 {
			t.Fatalf("expected the previous measurement with its age, got %+v", stale)
		}
		outage.Release()
		close(proceed)
		time.Sleep(10 * time.Minute)
		if after := m.engine.Snapshot().Backlog; after.Age > time.Minute || after.Workflows[0].WorkflowName != "orphan" || after.Unregistered().Ready != 1 {
			t.Fatalf("expected only the orphan to be left, got %+v", after)
		}
		expired, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
		defer cancel()
		if measurements.Wait(expired, 13) == nil {
			t.Fatal("the backlog was measured more often than once per interval")
		}
	})
}

func TestBacklogMeasurementCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMonitored(func(cfg *engine.Config) { cfg.BacklogInterval = -1 })
		defer startRun(t, m.engine)()
		time.Sleep(time.Hour)
		if backlog := m.engine.Snapshot().Backlog; backlog.Measured || len(backlog.Workflows) != 0 {
			t.Fatalf("expected no measurement, got %+v", backlog)
		}
	})
}
