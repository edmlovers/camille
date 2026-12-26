# Changelog

## Compatibility in v0.x

- The Go API may change between v0.x releases. Every such change is listed here.
- Every change to the database schema comes with a migration, which `Store.Migrate` applies.
- API stability is promised from v1.0.

## Unreleased

### Added

- `sdk.ResolveStep` and `client.ResolveStepEncoded` record that an at-most-once Step did happen, with a result that you supply, so that a stopped Execution continues without repeating it. The journal shows the decision as `step_resolved`, with an optional note.

### Changed

- For storage backends: `storage.RetryRequest` has a new field, `Resolution`, and `RetryRequest.Resolve` returns a list of events to append instead of one marker. `Resolve` also needs the payload of `step_resolved` events.

### Upgrading

- There is no schema change, and journals from v0.1.0-beta.1 replay as before.
- Upgrade all workers before you resolve a Step. A v0.1.0-beta.1 worker never runs a resolved Step, but it releases the Execution as a mismatch, which can fail it after `MaxAttempts`. `client.Retry` then continues it.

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
