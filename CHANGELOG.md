# Changelog

## Compatibility in v0.x

- The Go API may change between v0.x releases. Every such change is listed here.
- Every change to the database schema comes with a migration, which `Store.Migrate` applies.
- API stability is promised from v1.0.

## Unreleased

### Added

- `Engine.Snapshot()` returns the state of a worker for metrics: storage availability, retried Checkpoints, active Executions, capacity, backlog, and totals of lost and recovered Leases, poison pills, mismatches, unknown outcomes and storage outages. It is correct during an outage too. [docs/operations/monitoring.md](./docs/operations/monitoring.md) lists every signal, suggests alerts and shows how to connect Prometheus.
- Hooks for lost and recovered Leases, mismatches, poison pills, unknown outcomes and storage outages.
- `engine.Config.BacklogInterval`: how often a worker measures the backlog of its Queue. The default is 30 seconds; a negative value turns it off.
- `storagetest` checks `MeasureBacklog` and the result of `RecoverExpired`.

### Changed

- Hooks run on their own goroutine, after the event. A slow hook no longer delays its Execution; when it falls behind, events are dropped and counted. A hook that panics is logged and counted. Before, a panic in a step hook failed the Execution.

### Breaking changes

- `engine.Hooks` is now a struct of optional functions, and `engine.NopHooks` is gone. Later versions can add hooks without breaking your code. Move each method to the field of the same name; each function takes one event struct and no context. The events of a Turn carry an `ExecutionInfo` (ID, workflow name and Queue) instead of the whole `storage.Execution`.

  ```go
  engine.Config{Hooks: engine.Hooks{
  	OnStepEnd: func(ev engine.StepEnd) { log.Print(ev.Execution.ID, ev.StepKey, ev.Duration, ev.Err) },
  }}
  ```

- A hook can no longer hold back or stop a step, because it runs asynchronously.
- For your own `storage.Store` or `protocol.EngineProtocol`: `RecoverExpired` returns `[]storage.RecoveredExecution` instead of a count, and there is a new method, `MeasureBacklog`.

### Database

- Migration `0003_backlog_index` adds an index to `camille_executions`. PostgreSQL blocks writes to this table while it builds the index, and workers treat that as a short storage outage.

## v0.1.0-beta.1

The first public beta.

### Included

- Workflows as Go functions with `Step`, `Sleep`, `WaitForEvent` and `Version`.
- Step retries, step timeouts and at-most-once Steps.
- Start with an Idempotency Key, Signal, Cancel and Retry.
- Workers that share a Queue, recover Executions from crashed workers and shut down gracefully.
- A PostgreSQL store with embedded migrations. This is the supported store.
- Tested failover to a synchronous PostgreSQL replica. See `docs/postgres-ha.md` for the supported settings and `docs/evidence/postgres-failover.md` for the results.
- An in-memory store for tests, and `durabletest` with a virtual clock and journal replay.
- An example order service in `examples/orders`.

### Not proven yet

- A 24-hour soak test.
- Long use in a real service.

### Missing

- Finished Executions are not deleted automatically. The database grows until you delete them by hand.
- There is no metrics adapter.
- There is no CLI.
