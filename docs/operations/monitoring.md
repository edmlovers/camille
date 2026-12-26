# Monitoring Camille

Camille reports what happens inside a worker in two ways. Neither needs a dependency, and neither can affect an **Execution**.

| | `Engine.Snapshot()` | `engine.Config.Hooks` |
|---|---|---|
| Gives | The current state and totals since the engine was created | One call per event, with details such as the **Execution** ID |
| Use it for | Metrics and alerts | Logs, step durations, and finding the **Execution** behind an alert |
| Complete? | Yes: gauges are computed when you read them, also during an outage, and totals count every event that this process saw | No: events are dropped when a hook is too slow |

Connect alerts to the snapshot. Problems are also logged through `Config.Logger`.

## Signals in the snapshot

`Snapshot` reads memory only. It never calls the store or blocks on it, so a metrics collector can call it at any rate.

### Gauges

They describe the running `Engine.Run`. All are zero when it is not running. `Engine.ProcessOnce` adds to the totals but not to the gauges.

| Field | Meaning |
|---|---|
| `Capacity` | `MaxConcurrency` of the running worker. |
| `ActiveExecutions` | **Execution**s that hold a slot now, including those that only wait for a **Checkpoint**. |
| `StorageUnavailableFor` | How long this worker's writes have been failing without one success. Zero while storage works. It becomes non-zero after a third of the lease TTL (10 s by default), so isolated errors do not show. A store that answers reads but accepts no write counts as unavailable. |
| `RetryingCheckpoints` | **Checkpoint**s whose first try failed or timed out and that are still not acknowledged. Their results exist only in the memory of this process. |
| `OldestRetryingCheckpoint` | Time since the oldest of them was first sent. |
| `Backlog` | See below. |

### Backlog

`Backlog.Workflows` lists **Execution**s of this worker's **Queue** that could start now but wait for a worker: `pending` ones, and those whose sleep, wait timeout or retry delay is over. **Execution**s that still sleep, back off or wait for a **Signal** are not included.

| Field | Meaning |
|---|---|
| `Measured`, `Age` | Whether there is a measurement yet, and how old it is. If a measurement fails, the previous one stays and its age grows. |
| `WorkflowName`, `Registered` | The workflow, and whether **this** worker has registered it. Every registered workflow is listed, also with a count of 0. |
| `Ready` | Number of ready **Execution**s. Counting stops at `engine.BacklogCountLimit` (10,000) per workflow, so that value means "10,000 or more". |
| `OldestReadyFor` | How long the oldest has been ready, not how long ago it was created. Returning an **Execution** to the queue, for example after a crash, starts this time again. For a workflow over the count limit, it is the oldest of the counted ones. |
| `Backlog.Unregistered()` | The total count and highest age for workflows that this worker has not registered. |

Each worker measures once when it starts and then every `Config.BacklogInterval` (30 s by default; a negative value turns it off). Every worker of a queue measures the same backlog, so combine workers with `max`, never with `sum`.

**Execution**s that no worker has registered a workflow for wait forever. One worker cannot know what the others have registered, so compare them: if **every** worker of a queue reports unregistered **Execution**s, take `min` over the workers. When each worker registers all workflows of its queue, that is exact. If workers of one queue register different workflows, the minimum can also be above zero because each lacks another one; give such workers their own queues, or use the names. The worker logs each such name once, after it has waited for a full interval.

PostgreSQL reads this from its own index: one short lookup per workflow name, plus at most 10,000 rows for each of the two ways to be ready (at once, or at a time that has passed). The number of parked **Execution**s does not matter. At most 1,000 workflow names per queue are examined, in alphabetical order. See [the measurements](#cost-of-the-backlog-query).

### Totals

They only grow, and start at zero in each process.

| Field | Counts | What to do |
|---|---|---|
| `LeasesLost` | **Lease**s that the store took from a **Turn** of this worker, because another worker recovered it or the **Execution** was deleted. | An ordinary step may have run twice. Look for a worker that was paused, starved of CPU, or cut off from the database. |
| `LeasesRecovered` | Expired **Lease**s that this worker returned to the queue. | A worker crashed, was killed before it could stop, or was cut off. |
| `PoisonPills` | **Execution**s failed after `MaxAttempts` **Attempt**s without progress, by repeated crashes or by mismatches. | Find the cause, then **Retry** it. |
| `Mismatches` | **Turn**s released because this worker's code does not match the **Execution**'s journal or input. | Normal for a short time in a rolling deploy. Otherwise, use `Version` or roll back before the **Execution** becomes a poison pill. |
| `OutcomesUnknown` | **At-Most-Once Step**s recorded with an unknown outcome. | [Settle it](#when-the-outcome-of-a-step-is-unknown). Nothing repeats the step by itself. |
| `StorageOutages` | Times that storage became unavailable. It shows outages that begin and end between two scrapes. | |
| `HookEventsDropped` | Hook events that were not delivered. | Make the hook faster. |
| `HookFailures` | Hook calls that panicked or ended their goroutine. | Fix the hook. The stack is in the log. |

A total can miss an event in two cases: the process died, or the store applied a recovery or a commit but its answer never arrived and could not be asked for again. Totals are for alerting, not for accounting. The journal and the status of an **Execution** are always exact.

## Hooks

`engine.Hooks` is a struct with one optional function per event. Set only those you need, by field name. New events and new fields can then be added without breaking your code.

| Hook | Called | Buffer |
|---|---|---|
| `OnTurnStart`, `OnTurnEnd` | A **Turn** starts, or ends with the status that the store recorded. | Activity |
| `OnStepStart`, `OnStepEnd` | One attempt of a step starts or returns. The end comes before its **Checkpoint**. | Activity |
| `OnLeaseLost` | Once per lost **Lease**, as soon as it is known. The step may still be running. | Incidents |
| `OnLeasesRecovered` | Once per batch of up to 100, with the new status of each **Execution**. | Incidents |
| `OnMismatch` | A **Turn** found a mismatch. Includes the error and the time of the next try. | Incidents |
| `OnPoisonPill` | An **Execution** failed because it ran out of **Attempt**s. | Incidents |
| `OnOutcomeUnknown` | An unknown outcome was recorded. Includes the `StartSeq` that a confirmed **Retry** or a **Resolution** needs. | Incidents |
| `OnStorageUnavailable`, `OnStorageRestored` | An outage is noticed, or the first write after it succeeds. | Incidents |

- **All hooks are asynchronous.** The worker puts the event into a buffer and goes on. No event waits for a hook, so a slow hook cannot delay a renewal, a **Checkpoint**, a claim or a step.
- **One goroutine per `Run` calls all hooks, one at a time.** Incidents come first. The order is kept within a buffer, but not between the two. If your hooks share data with other goroutines, protect it.
- **Each buffer holds 1,024 events.** When it is full, the new event is dropped and counted in `HookEventsDropped`. Many step events cannot push out an incident, because it has its own buffer.
- **A panic or `runtime.Goexit` in a hook** is caught, counted and logged. To avoid flooding the log, only the 1st, 2nd, 4th, 8th and so on are logged. It does not affect the step or the **Execution**.
- **When the worker stops**, it gives the hooks up to one second for the remaining events and drops the rest. Allow for this second when you set the time before your process is killed.
- Events do not carry inputs or results. They can carry error texts, which may contain data from your steps.

**Do not use IDs as metric labels.** Execution IDs grow without limit, and step keys often contain data such as an order number. The names of workflows that this worker has registered are safe. Names of unregistered workflows come from whoever starts **Execution**s, so combine them with `Unregistered()`. Put IDs into logs.

## When the outcome of a step is unknown

1. Make sure that the worker that ran the step is really gone. One that is only stalled can still cause the side effect late.
2. Ask the provider whether the side effect happened, by the idempotency key that the step sent.
3. Read the **Execution**. If the workflow handled the unknown outcome and went on, there is nothing to repeat or resolve in Camille.
4. If the **Execution** has stopped (`failed` or `canceled`) at this step, choose one:
   - **It did not happen**: `client.Retry(ctx, execID, sdk.WithConfirmedRepeat(startSeq))` runs the step again.
   - **It did happen**: `sdk.ResolveStep(ctx, client, workflow, execID, startSeq, result)` records the result that you supply, and the workflow continues without running the step again.

`startSeq` is `OutcomeUnknown.StartSeq` in the hook, and `RepeatNotConfirmedError.StartSeq` if you call `client.Retry` without a confirmation.

## Alerts

These are starting points for the default settings: a lease TTL of 30 s and five **Attempt**s. The names are those of [the example below](#prometheus-example).

| Alert | Expression | Severity | Why this value |
|---|---|---|---|
| Storage unavailable | `min by (queue) (camille_storage_unavailable_seconds) > 60` | Page | No worker can write. The gauge ignores the first 10 s. A failover should finish within a minute. Nothing is lost meanwhile, but no work is done and new starts fail. |
| One worker cut off | `camille_storage_unavailable_seconds > 60 unless on (queue) (min by (queue) (camille_storage_unavailable_seconds) > 0)` | Ticket | Other workers can write, so the problem is on this host. Its **Execution**s are taken over after 30 s, and an ordinary step may run twice. |
| Checkpoint stuck | `camille_checkpoint_retry_oldest_seconds > 60 and camille_storage_unavailable_seconds == 0` | Ticket | Other writes work, so this row is locked or this commit fails for its own reason. |
| Lease lost | `sum by (queue) (increase(camille_leases_lost_total[15m])) > 0` | Ticket | Healthy workers renew every 10 s and never lose a **Lease**. |
| Leases recovered | `sum by (queue) (increase(camille_leases_recovered_total[15m])) > 0` | Ticket | A worker that stops properly leaves nothing to recover, also in a deploy. If it fires in every deploy, allow more time before the process is killed. |
| Poison pill | `sum by (queue) (increase(camille_poison_pills_total[15m])) > 0` | Page | The **Execution** has failed and will not continue by itself. |
| Unknown outcome | `sum by (queue) (increase(camille_outcomes_unknown_total[15m])) > 0` | Page, or a ticket if the workflow handles it | Money may have moved, and only the provider knows. Check there, then [retry with confirmation or call `sdk.ResolveStep`](#when-the-outcome-of-a-step-is-unknown). |
| Mismatch | `sum by (queue) (increase(camille_mismatches_total[5m])) > 0` | Ticket; mute during a deploy | With the default delays, an **Execution** fails 7.5 minutes after its first mismatch. |
| Backlog too old | `max by (queue, workflow) (camille_backlog_oldest_seconds) > 60` for 5 minutes | Ticket | A free worker claims ready work within about 0.1 s, so a minute means that there is too little capacity. Replace it with the delay that your users accept. |
| No worker for a workflow | `min by (queue) (camille_backlog_unregistered_oldest_seconds) > 600` | Page | Longer than a deploy should take (7.5 minutes). These **Execution**s wait until a worker registers the workflow. |
| Backlog unknown | `min by (queue) (camille_backlog_measurement_age_seconds) > 120` | Ticket | Four intervals without a result on any worker. The two alerts above are blind. |
| No worker | `absent(camille_capacity{queue="default"})`, once per queue | Page | Without a worker, there is no one to report a backlog. |
| Hook trouble | `sum by (queue) (increase(camille_hook_events_dropped_total[15m]) + increase(camille_hook_failures_total[15m])) > 0` | Ticket | Workflows are fine, but logs and durations have gaps. |

`sum by (queue) (camille_active_executions) / sum by (queue) (camille_capacity)` is useful on a dashboard, but a worker that is full is not a problem in itself. Add capacity when it stays near 1 **and** the backlog gets older.

`increase` misses the first event of a new counter if the series starts with it. The example always exports every total, starting at 0, so only events before the first scrape are missed.

## Prometheus example

Camille has no Prometheus dependency. Copy this into your own module and run `go get github.com/prometheus/client_golang`:

```go
package metrics

import (
	"log/slog"

	"github.com/edmlovers/camille/engine"
	"github.com/prometheus/client_golang/prometheus"
)

type StepMetrics struct {
	durations *prometheus.HistogramVec
}

func NewStepMetrics(registry prometheus.Registerer) *StepMetrics {
	durations := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "camille_step_duration_seconds",
		Help:    "Duration of step attempts.",
		Buckets: prometheus.ExponentialBuckets(0.005, 4, 10),
	}, []string{"queue", "workflow", "result"})
	registry.MustRegister(durations)
	return &StepMetrics{durations: durations}
}

func (m *StepMetrics) Hooks(logger *slog.Logger) engine.Hooks {
	return engine.Hooks{
		OnStepEnd: func(ev engine.StepEnd) {
			result := "ok"
			if ev.Err != nil {
				result = "error"
			}
			m.durations.WithLabelValues(ev.Execution.Queue, ev.Execution.WorkflowName, result).Observe(ev.Duration.Seconds())
		},
		OnPoisonPill: func(ev engine.PoisonPill) {
			logger.Error("poison pill", "execution_id", ev.Execution.ID, "workflow", ev.Execution.WorkflowName, "error", ev.Err)
		},
		OnOutcomeUnknown: func(ev engine.OutcomeUnknown) {
			logger.Error("check this side effect", "execution_id", ev.Execution.ID, "step", ev.StepKey, "start_seq", ev.StartSeq, "reason", ev.Reason)
		},
	}
}

type collector struct{ engine *engine.Engine }

func NewCollector(eng *engine.Engine) prometheus.Collector { return collector{engine: eng} }

func (collector) Describe(chan<- *prometheus.Desc) {}

func (c collector) Collect(out chan<- prometheus.Metric) {
	s := c.engine.Snapshot()
	send := func(kind prometheus.ValueType, name, help string, value float64, workflow ...string) {
		var labels []string
		if len(workflow) > 0 {
			labels = []string{"workflow"}
		}
		desc := prometheus.NewDesc("camille_"+name, help, labels, prometheus.Labels{"queue": s.Queue})
		out <- prometheus.MustNewConstMetric(desc, kind, value, workflow...)
	}
	gauge, counter := prometheus.GaugeValue, prometheus.CounterValue

	if s.Capacity > 0 {
		send(gauge, "capacity", "Executions this worker can run at once.", float64(s.Capacity))
		send(gauge, "active_executions", "Executions running now.", float64(s.ActiveExecutions))
		send(gauge, "storage_unavailable_seconds", "How long writes have failed, 0 if they work.", s.StorageUnavailableFor.Seconds())
		send(gauge, "checkpoints_retrying", "Checkpoints being retried.", float64(s.RetryingCheckpoints))
		send(gauge, "checkpoint_retry_oldest_seconds", "Age of the oldest retried checkpoint.", s.OldestRetryingCheckpoint.Seconds())
	}
	if s.Backlog.Measured {
		for _, w := range s.Backlog.Workflows {
			if w.Registered {
				send(gauge, "backlog_ready", "Ready executions, by registered workflow.", float64(w.Ready), w.WorkflowName)
				send(gauge, "backlog_oldest_seconds", "How long the oldest has been ready.", w.OldestReadyFor.Seconds(), w.WorkflowName)
			}
		}
		orphans := s.Backlog.Unregistered()
		send(gauge, "backlog_unregistered_ready", "Ready executions of workflows this worker lacks.", float64(orphans.Ready))
		send(gauge, "backlog_unregistered_oldest_seconds", "How long the oldest of them has been ready.", orphans.OldestReadyFor.Seconds())
		send(gauge, "backlog_measurement_age_seconds", "Age of the backlog measurement.", s.Backlog.Age.Seconds())
	}

	send(counter, "leases_lost_total", "Leases lost.", float64(s.Totals.LeasesLost))
	send(counter, "leases_recovered_total", "Expired leases recovered.", float64(s.Totals.LeasesRecovered))
	send(counter, "poison_pills_total", "Executions failed after too many attempts.", float64(s.Totals.PoisonPills))
	send(counter, "mismatches_total", "Turns released because the code does not match.", float64(s.Totals.Mismatches))
	send(counter, "outcomes_unknown_total", "At-most-once steps with an unknown outcome.", float64(s.Totals.OutcomesUnknown))
	send(counter, "storage_outages_total", "Times storage became unavailable.", float64(s.Totals.StorageOutages))
	send(counter, "hook_events_dropped_total", "Hook events not delivered.", float64(s.Totals.HookEventsDropped))
	send(counter, "hook_failures_total", "Hook calls that panicked.", float64(s.Totals.HookFailures))
}
```

Connect it where you create the engine:

```go
steps := metrics.NewStepMetrics(prometheus.DefaultRegisterer)
eng := engine.NewEmbedded(store, engine.Config{Hooks: steps.Hooks(slog.Default())})
prometheus.MustRegister(metrics.NewCollector(eng))
http.Handle("/metrics", promhttp.Handler())
```

A process with several engines needs one collector per engine, each with its own **Queue**.

## Cost of the backlog query

Measured on PostgreSQL 17 in Docker on a laptop that was busy with other work, so the times are upper estimates. The table held 2.6 million **Execution**s: 1 million finished, 1 million waiting for a **Signal** and 0.5 million sleeping. The query reads the same pages with a plan for these parameters and with a generic plan.

| Ready **Execution**s | Pages read | Time |
|---|---|---|
| 120,005 of 3 workflows (30,005 rows read) | 2,733, all cached | 16 to 60 ms; 120 ms the first time |
| 1, after a vacuum | 59 | under 1 ms |
| 1, right after 120,004 others were claimed, before a vacuum | 1,049 | 4 ms; 2.5 s the first time, while dead index entries were cleaned up |

Without the index, the same measurement did not finish within 60 s. The index took 13 MB next to a table of 1.7 GB, and 8.7 s to build. It contains no column that a **Lease** renewal changes, so renewals cost the same as before. A measurement that takes longer than a third of the lease TTL is given up and tried again after the next interval.
