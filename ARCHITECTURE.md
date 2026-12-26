# Camille Architecture (v0.1.0 RFC)

## 1. Design Goals

Camille is a minimal, production-ready durable execution engine built around four pillars:

1. **Minimal Core**: Only the essential durable primitives (`Step`, `Sleep`, `WaitForEvent`, `Version`, Retry/Timeout/Cancellation).
2. **Pluggable Storage**: A narrow `storage.Store` SPI partitioned strictly by `ExecutionID`, validated by a shared conformance test suite (`storage/storagetest`).
3. **High Availability & Resilience**: Workflows outlive storage interruptions, not only worker crashes. The backend provides replication (ADR-0003); Camille provides active-active stateless execution, retried checkpoints, lease-based crash recovery, fencing tokens to reject zombie workers, lost-wakeup prevention, and fault-injection testing.
4. **Developer Experience (DX)**: Type-safe Go generics, zero-ops embedded mode for small teams, virtual-clock unit testing, readable determinism violation diffs, and CLI inspection/replay.

### Intended Workload

Camille is designed for executions that finish **within one day**, including time spent in `Sleep` and `WaitForEvent`. This is a design target, not an enforced timeout: a longer execution keeps running, but it is outside what Camille is tuned and tested for. There is no mechanism to truncate a long journal ("continue as new"). For longer processes, start a new execution per period or per stage.

| Limit | Default | When exceeded |
|---|---|---|
| Duration | 1 day | Warning only |
| Journal events per execution | 10,000 (warning from 5,000) | Execution transitions to `failed` |
| Each input, output, step result, or signal payload | 256 KB | Start and signal calls return an error; a step result or output fails the execution |

Defaults are configurable starting points, not measured values: set `engine.Config.Limits` for workers and `sdk.WithMaxPayloadBytes` for clients (`sdk.NewClientFromEngine` copies the engine's limit). Zero and negative values mean the default; no limit can be turned off. The payload limit keeps workflows portable to DynamoDB, whose items are capped at 400 KB, and protects the database from payloads large enough to crash it. Store larger data elsewhere and pass a reference.

Reaching a limit exactly is allowed; only going over it has consequences:

- **Payload** (256 KB = 262,144 bytes) is measured after encoding, before anything is sent to the store. `Start` and `Signal` return `*PayloadTooLargeError`. An oversized step result is recorded as `step_result_lost` without its data. It fails the execution with a `*ResultLostError`; the retry policy does not apply and the workflow code cannot catch the failure. A manual retry runs an ordinary step again, so it can complete under a higher limit; an at-most-once step already had its side effect, so repeating it needs an explicit confirmation (ADR-0007). A step result that the codec cannot encode is handled in the same way. An oversized output is not recorded, so a retry under a higher limit can complete. Data already accepted by the store is never checked again, so lowering the limit does not break existing executions.
- **Names**: execution IDs, idempotency keys, workflow names, queues, step keys, signal names and IDs, version change IDs, and retry IDs are at most 512 bytes of valid UTF-8 without NUL. The limit is fixed: two such names fit in one PostgreSQL index entry, and one fits in a DynamoDB or S3 key. Client calls return a permanent `*InvalidNameError` before they contact the store, and every store rejects the same names. An invalid name inside a workflow fails the execution before the primitive does anything, and the workflow code cannot catch it. `Engine.Run` and `ProcessOnce` return the error at once when the worker's queue, a registered workflow name, or `WorkerID` (at most 485 bytes, because a unique suffix is added) is invalid. Cut text at character boundaries when building a step key from user data.
- **Journal**: a primitive starts only if all the events it can need fit (two for `Sleep` and `WaitForEvent`, one for each step attempt and `Version`, two for each attempt of an at-most-once step: its start and its outcome, and one more for an ordinary step that follows a handled step failure); otherwise the execution fails before the step runs. The failure is stored on the execution and needs no journal event, so retrying under a higher limit continues where it stopped. Each manual retry adds one marker event, even to a full journal, and a step that it re-runs needs room like any other. If a lowered limit leaves no room for the unknown outcome of a started at-most-once step, the execution fails with the limit error and the step does not run again without confirmation. Warnings start at `WarnJournalEvents` (by default half the limit) and repeat at every fifth of the remaining distance.
- **Duration** is measured from `CreatedAt` when a worker makes progress on the execution, and logged about once per elapsed `WarnDuration`.

Error text is not a payload: beyond 16 KB it is cut at a character boundary and marked `[truncated from N bytes]`.

Finished executions are kept forever for now. Retention is planned for M3 (#16): deletion after 7 days, or 30 days when `failed`, both configurable and possible to turn off. Deleting an execution will also free its idempotency key, so reusing that key afterwards will create a new execution.

---

## 2. Dual-Mode Architecture: One Core, Two Transports

User workflow code never talks directly to storage. It communicates through a single `EngineProtocol` boundary:

```text
                [ User Code: Workflows & Steps ]
                               |
                        [ SDK / Runner ]
                               |
                      <EngineProtocol API>
                      /                  \
       (Embedded Mode - v0.1)     (Standalone Mode - v0.2)
      InProcessTransport          NetworkTransport (ConnectRPC/gRPC)
              |                                  |
              |                           [ camille-server ]
              |                                  |
              +----------------+-----------------+
                               |
                       [ engine-core ]
   (Poller, Runner, Checkpointer, Heartbeater, Recoverer)
                               |
                        <storage.Store>
               (memory | postgres | future: dynamodb, s3, sqlite)
```

### Design Invariants for Seamless Graduation
- **Consistent Serialization**: Inputs and outputs of workflows and steps always pass through the configured `Codec` (default JSON, pluggable Protobuf/MsgPack) even in Embedded mode.
- **Injected Clock**: every timestamp that is stored or compared with a stored one comes from a `Clock` interface, to enable deterministic virtual-clock tests and clock-skew simulation. Waits inside one process (storage backoff, call timeouts, lease renewal, the Recoverer's wait, the shutdown grace period, step timeouts) use Go's monotonic timers instead, so a skewed or virtual `Clock` never stalls them. Tests of those waits run under `testing/synctest`.
- **Single-Execution Atomicity**: `storage.Store` requires only conditional writes on one `ExecutionID`, and discovery may be stale, so DynamoDB and S3 can be backends without distributed 2PC (ADR-0004).
- **Queue Routing Key**: Every execution carries a `Queue` (default `"default"`) so multi-pool workers can be introduced later without schema changes.

---

## 3. Core Primitives & Execution Model

### Worker Components

A worker instance picks up a whole execution, never an individual step. Inside the instance, five peer components communicate over bounded channels (ADR-0006):

```text
Poller ----claimed execution----> Runner <---checkpoint / result---> Checkpointer
                                    |
                                    +-------starting / finished----> Heartbeater
                                    <-------lease lost / canceled---

Recoverer: returns expired executions to pending
Engine:    creates the channels, starts and stops components, holds no logic
```

| Component | Responsibility | Writes to `storage.Store` |
|---|---|---|
| **Poller** | Finds and claims ready executions; pauses while storage is failing | `ClaimExecutions` |
| **Runner** | Replays and runs workflows, one goroutine per execution | None; reads the journal and signals |
| **Checkpointer** | Persists checkpoints and retries until the outcome is known | `CommitTurn` |
| **Heartbeater** | Renews leases; reports lease loss and cancellation | `RenewLease` |
| **Recoverer** | Returns expired leases to `pending`, counts `Attempt`, fails poison pills | `RecoverExpired`, `Probe` |

Client calls (start, signal, cancel, retry) go straight to the store so the caller gets the result; start, signal, and retry then wake the Poller. A checkpoint request is never dropped and its reply channel has a buffer of one; Poller wake-ups may be merged or dropped because the Poller also polls.

The Poller reserves Runner slots before claiming, up to `MaxConcurrency`. Each execution has at most one write and one renewal in flight, on its own goroutine, so the write limit equals `MaxConcurrency` and any number of stuck executions leaves the others' capacity free. Every storage call has a timeout, after which the same request (same `CommitID`) is sent again.

`Engine.ProcessOnce` runs one round without these loops: recover, claim, and run the claimed turns. It uses the same call timeouts and a `LeaseOwner` that is unique per call. As a deliberate exception it recovers expired leases without the startup wait, because `durabletest` relies on recovery happening as soon as the virtual clock moves (ADR-0005). A claim whose response it loses is left to lease expiry.

The Heartbeater counts a lease's age from when the claim or the last accepted extension was sent, on this process's monotonic clock, so a slow claim response brings the first renewal forward. A claim found again after a lost response has an unknown age and is renewed before it is used. Before a step runs, a lease older than half its TTL is renewed first, and the step waits for the store's answer, however long that takes. The local clock only decides when to ask, never that the lease is lost. A claim answered quickly costs no extra write.

A lost lease or a cancellation cancels the active step's context, but never a pending commit: only the store's answer settles it. The Recoverer counts only acknowledged writes as a sign that storage works: a commit, a renewal, or a claim or recovery that changed something. Reads and empty calls prove nothing (ADR-0005). If the last such write was sent more than `leaseTTL / 12` ago, it calls `Probe`, so an idle or fully occupied worker still notices an outage within `leaseTTL / 3`.

### Observability

Core packages have no metrics dependency. A worker offers two views of itself, described for operators in `docs/operations/monitoring.md`:

- **`Engine.Snapshot()`** computes gauges from the components' own state at the moment of the call, and reads totals from counters that are updated where the event happens. It never calls the store, so it is correct during an outage.
- **`engine.Hooks`** is a struct of optional functions, so that a new event does not break existing code. All events go through one buffer for activity (turns and steps) and one for incidents, 1,024 events each, to a single goroutine. A component never waits for a hook: when a buffer is full, the event is dropped and counted. A panic in a hook is contained there.

Storage counts as unavailable for an operator when writes have failed for more than `leaseTTL / 3` without one success. A gap without failed writes, as at a worker that drains and no longer probes, is not an outage.

A lost lease is reported when the store refuses a renewal, unless the turn has already sent the commit that releases the lease: that commit may be the reason for the refusal, so its own answer decides.

A sixth loop measures the backlog of the worker's queue every `BacklogInterval` (30 s). It is separate from the Poller and the Recoverer, so a slow measurement delays neither.

### Turn-Based Journal Replay
1. A worker claims a ready execution (`ClaimExecutions`) and receives an incremented `LeaseToken` (fencing token).
2. The worker loads the append-only `JournalEvent` list and replays the workflow function:
   - Completed `Step` / `Sleep` / `WaitForEvent` entries return cached results from the journal.
   - A failed step whose failure is directly followed by a retry marker runs again, starting from attempt 1 of its retry policy. See "Manual Retry" below.
   - If the code diverges from the journal, the runner logs a `DeterminismError` with a human-readable diff (`expected` vs `actual` at `seq`) and releases the execution with backoff (`MismatchBackoff`, by default 30 s doubling up to 10 min, 7.5 min in total for 5 attempts). It fails only after `MaxAttempts` without progress (ADR-0008). Returning, panicking, or failing before a recorded event is reached is also a mismatch and keeps the original error text. So is a workflow input or a recorded step result that this code cannot decode. A signal payload that cannot be decoded is returned to the workflow as an error.
3. When the workflow reaches a new `Step`, the step executes in-turn while the Heartbeater renews the lease via `RenewLease` (at `leaseTTL / 3`).
4. At each checkpoint (at-most-once step started, step failure handled, step completed/failed/outcome unknown, sleep scheduled, waiting for signal, or workflow completed/failed), the Checkpointer commits atomically via `CommitTurn` with `(ExecutionID, LeaseToken, ExpectedVersion, CommitID)`. The Runner continues only after the store acknowledges it (ADR-0005). Error text is turned into valid UTF-8 without NUL bytes before it is recorded, and the workflow sees that same text live and on replay.
5. The turn ends when the execution parks, reaches a terminal state, or loses its lease. While parked on `Sleep` or `WaitForEvent` it holds no worker, and any instance may pick it up again.

### Manual Retry

`RetryExecution` returns a `failed` or `canceled` execution to `pending` and appends a retry marker (`execution_retried`) to the journal. The marker's position decides what it does, so live execution and JSON replay always agree:

| Last event before the marker | After the retry |
|---|---|
| Step failed | The step runs again with its full retry policy: the workflow had not gone on to another primitive that could have a side effect. |
| Step failure handled (`step_failure_handled`) | Nothing is re-run: the failure is replayed, and the step that followed it, such as a refund, runs again. |
| Result of an ordinary step was lost (too large or not encodable), or a primitive was refused during it (`step_misused`) | The step runs again. |
| At-most-once step with an unknown outcome, or a start without an outcome | Rejected with `*RepeatNotConfirmedError` unless the retry confirms that start; then the step runs again with its full retry policy. |
| Result of an at-most-once step was lost | The same: the side effect did happen, so repeating it needs confirmation. |
| Step waiting for its next attempt | The policy continues where it stopped, without waiting for the backoff. |
| Anything else, or an empty journal | Nothing is re-run: recorded events, including earlier failures and unknown outcomes, are replayed, and the workflow continues from the end of the journal. This covers workflow errors, panics, limits, poison pills, mismatches, and cancellation. |

When a workflow handles a step failure and goes on to an ordinary step, the engine first records `step_failure_handled`. Without it, a compensation that took effect but then panicked, crashed, or was interrupted would leave no trace, and a retry would repeat the failed step next to it: the customer would be refunded and still get the goods. This is the only case in which an ordinary step costs an extra write. The same applies after an unknown outcome that the workflow handled. The other primitives record an event of their own.

Several markers in a row act as one. A confirmation names the start's journal sequence (`StartSeq` in the error), so it can never apply to a later start, and it still holds if the execution is canceled or fails before the step runs again:

```go
err := client.Retry(ctx, execID, sdk.WithRetryID("incident-42"))
var unconfirmed *sdk.RepeatNotConfirmedError
if errors.As(err, &unconfirmed) {
	err = client.Retry(ctx, execID, sdk.WithRetryID("incident-42"), sdk.WithConfirmedRepeat(unconfirmed.StartSeq))
}
```

### Resolving an At-Most-Once Step

If the provider shows that the side effect did happen, repeating the step is wrong. A resolution records the step's result instead, and the execution continues after it:

```go
err := sdk.ResolveStep(ctx, client, orderWorkflow, execID, unconfirmed.StartSeq, Receipt{ID: "ch_9"},
	sdk.WithResolveID("incident-42"), sdk.WithResolveNote("Stripe ch_9, ticket 7"))
```

It is a retry with another decision: the same store call, the same ID rules, and the same way of naming the start. It appends two events in one atomic write, and returns the execution to `pending`:

1. `execution_retried`, with the ID, the resolved start, and the optional note (at most 512 bytes).
2. `step_resolved`, with the step key, the attempt, and the supplied result. The engine never writes this type, so it always means that an operator decided.

| Situation | Outcome |
|---|---|
| The journal ends with a start without an outcome, an unknown outcome, or a lost result of an at-most-once step, on a `failed` or `canceled` execution | Accepted for that start only. Retry markers after it do not matter, not even a confirmed repeat that never started. |
| A confirmed repeat did start | Only that later start can be resolved. |
| Another start is named | `*ResolutionRejectedError`, which names the right one. |
| Anything was recorded after the step, including that the workflow handled the unknown outcome | Rejected. The workflow has already acted on the outcome it saw. |
| The step is ordinary, completed, failed with a known error, or provably never ran | Rejected. |
| The start already has a supplied result, and nothing was recorded after it | `*ResolutionRejectedError` with `ResolvedSeq`. Another result is accepted only if it names that event (`sdk.WithReplacedResult`), so a delayed second request cannot overwrite the first. A repeat stays impossible. |
| The same ID is sent again | Succeeds without a change if the start, the replaced result, the note, and the result are the same, and is rejected otherwise. Results are compared like signal payloads. |

The result is checked before anything changes, by the part that knows enough to do so:

- **`sdk.ResolveStep`** takes the workflow definition. It replays the journal with the proposed result in the caller's process and stops when the step has read it, so no step runs and nothing is written. The result must have exactly the Go type that `Step` returns there, and must survive the codec. Code that does not match the journal is rejected as well. Its two reads give up after 10 s and are not retried; resend the request with the same ID.
- **`client.ResolveStepEncoded`** takes encoded bytes, for callers without the workflow's types, such as a CLI. It can check only that they are valid JSON when the client uses the JSON codec.
- Both apply the client's payload limit. The store checks the state, the start, the ID, and the note, atomically with the write.

If encoded bytes turn out not to match the step's type, the worker reports a mismatch when it replays `step_resolved`: the step has a result, so it never runs again. The execution is released with backoff and becomes `failed` after `MaxAttempts`; `Cancel` stops it sooner. The operator can then replace the result.

What a resolution cannot do:

- **Stop a worker that is only stalled.** One that recorded its start and then lost its lease can still run the step after the operator has resolved it. Fencing rejects whatever it tries to record, so the journal keeps the operator's result, but the side effect can still happen late, for example after the operator has charged the card by hand. Make sure that the worker is gone, or rely on the provider's idempotency key.
- **Take back what an earlier result caused.** An ordinary step that ran after the resolution, but crashed before it recorded an outcome, leaves no trace. Replacing the result then runs that step again with the new value.

### Rules for Workflow Code

**The engine ends a turn by unwinding the workflow function with a panic**: when it parks, schedules a retry, loses its lease, is canceled or shut down, finds a mismatch, or fails in a way that the workflow cannot catch (a lost step result, a limit, a panic inside a step). The first such outcome is final for the turn:

- `Step`, `Sleep`, `WaitForEvent`, and `Version` then do nothing except raise it again. A deferred `Step` therefore does not run while the workflow is only parked or handed over; it runs once the workflow function really ends.
- Recovering the panic, returning a value, or panicking again changes nothing. Do not use `recover` to detect a park.
- Deferred plain Go code does run at the end of every turn. Put every side effect inside a `Step`.

A deferred `Step` is ordinary workflow code when the function returns a value, returns an error, or panics in its own code: it runs, is recorded, and is replayed. It does **not** run after a cancellation, a lost step result, a limit, or a panic inside a step, so `defer` is not a guaranteed compensation for those.

**Call primitives one at a time, from the goroutine that runs the workflow function.** Goroutines started inside a step are fine as long as they do not call primitives. A misplaced call runs nothing, so the engine never lets the execution complete as if it had:

- A call from any other goroutine is refused, logged, and ends that goroutine with `runtime.Goexit` (its deferred calls still run). Signal completion of such a goroutine with `defer`, otherwise code that waits for it hangs. A call from inside a step function panics there.
- **While a step runs**, a refused call means that the step is not recorded as completed, whatever it returns and even if it recovers the panic. An ordinary step is recorded as `step_misused` and fails the execution with an error that names the call; the retry policy does not apply and the workflow cannot catch it. An at-most-once step records an unknown outcome with that reason. After fixing the code, a manual retry runs the step again (an at-most-once step needs confirmation).
- **After a step has run, or while the execution parks, in the same turn**, a refused call fails the execution at the end of the turn, because replay would not repeat the call. Finished steps stay recorded, so a manual retry continues without the work of the refused call: do that work separately before retrying.
- **Before any step has run in the turn**, the execution is released as a mismatch, since the next attempt repeats the call.
- **After the turn has ended**, because the execution parked, finished, or lost its lease, the call is only refused and logged as an error. This is the remaining limit: a goroutine that outlives its turn can lose its work while the execution goes on and completes. The same happens if the worker crashes before it records the refusal. Wait inside the step for every goroutine that the step starts, and alert on that log message.

**`Cancel` stops an execution, it does not undo it.** When `Cancel` returns nil, the store has accepted the request. For an execution that is not running, nothing more starts. For a running one:

- Every checkpoint tells the worker about the request, so no step starts after a checkpoint that was written once `Cancel` had returned. At most one more step can run: the one already running, or an ordinary step about to start whose preceding checkpoint, or claim, came before the request. This holds per worker: one that stalled just before a step and has since lost its lease can still run that step late, as described under "Expect side effects that the journal does not show".
- An at-most-once step does not run if the request came before its start was recorded. The start is then followed by `step_retry_scheduled` with the reason that it never ran, and a plain retry runs that same attempt without confirmation.
- The context of the running step is canceled at the next lease renewal (every `leaseTTL / 3`). A step that ignores that keeps running. If it still finishes, its outcome is recorded.
- The execution then becomes `canceled`, also when the step that just finished was the last one. Completed steps stay recorded, and a manual retry continues after them.
- If the workflow function has already returned when the worker learns of the request, the execution ends `completed` or `failed` as usual. So `Cancel` returning nil does not promise the status `canceled`: read the final status before acting on it.

`Cancel` never runs compensation, neither handled failures nor deferred steps. Use it to stop a broken execution. Model a business cancellation, such as a customer who cancels an order, as a signal, so that the workflow can refund.

**Wait on one signal name for every decision.** Only one name can be awaited at a time, so an approval and a cancellation under two names can miss each other. Send both as one "decision" signal, and drain it without waiting before a step that cannot be undone:

```go
decision, err := sdk.WaitForEvent[Decision](ctx, "decision", sdk.WithWaitTimeout(time.Hour))
for err == nil && !decision.Cancel {
	decision, err = sdk.WaitForEvent[Decision](ctx, "decision", sdk.WithWaitTimeout(0))
}
if err == nil {
	return refund(ctx)
}
if !errors.Is(err, sdk.ErrTimeout) {
	return "", err
}
return ship(ctx)
```

In this example, no decision within the hour also means that the order ships. A signal that arrives after the last drain is not seen.

A wait's deadline is a fixed time and keeps running while the execution is `failed`, and a finished execution accepts no new signals. After a late retry, the wait can therefore time out at once unless a signal was already buffered.

**Expect side effects that the journal does not show.**

- An ordinary step that failed or timed out may still have had its effect. Compensate by the idempotency key that was sent to the provider, not by an ID from the step's result, and treat "nothing to refund" as success:

```go
key := ctx.ExecutionID() + "/charge"
if _, err := sdk.Step(ctx, "charge", chargeWith(key)); err != nil {
	_, refundErr := sdk.Step(ctx, "refund", refundByKey(key))
	return "", errors.Join(err, refundErr)
}
```

- Stop at the first compensation step that fails and return its error. A retry then runs that step again. If the workflow goes on to the next compensation step instead, the failure counts as handled, and a retry replays it without ever repeating it.
- A stalled worker can act late, even after another worker has run the compensation. The provider must therefore reject a charge or reservation whose key was already released or refunded. Camille cannot prevent this, because its fencing protects only its own store.

**Use `Version` to change a workflow that has executions in flight.** `Version(ctx, changeID, minSupported, maxSupported)` returns one value per change ID for the whole execution, decided by the first call:

- At the end of the journal, `maxSupported` is recorded and returned.
- If the journal already holds something else at this position, the execution passed this point before the change existed: `minSupported` is returned and nothing is recorded.
- Every later call with the same change ID, in a loop or elsewhere, returns that first value, also after a retry or a deploy. A value outside the supported range is a mismatch.

```go
if sdk.Version(ctx, "fraud-check", 0, 1) >= 1 {
	if _, err := sdk.Step(ctx, "check-fraud", checkFraud); err != nil {
		return "", err
	}
}
receipt, err := sdk.Step(ctx, "charge", charge)
```

An execution that had already recorded `charge` keeps the old path; every other one checks for fraud first. Rules for authors:

- Use a new change ID for every change, and never move or reuse one: if a call at a new, earlier place decides another value than the one already recorded, that is a mismatch.
- Keep the old branch and the call until no execution that needs them is left. Removing a call whose value was recorded is a mismatch. Raise `minSupported` only when no execution uses the older value.
- An ordinary step that is running or has crashed has recorded nothing, so `Version` cannot see it: an execution at that point takes the new path and may leave the old step's side effect behind.

### Execution State Machine
- `pending`: Ready to run immediately (or at `wakeup_at` for retry backoff).
- `running`: Actively leased by a worker until `lease_expires_at`.
- `waiting`: Parked on a durable `Sleep` or `WaitForEvent` (optional timeout stored in `wakeup_at`).
- `completed` | `failed` | `canceled`: Terminal states.

---

## 4. Storage SPI (`storage.Store`)

Core entities:
- **`Execution`**: Current state, `Queue`, `IdempotencyKey`, `Version` (CAS), `LeaseOwner`, `LeaseToken` (fencing), `LeaseExpiresAt`, `WakeupAt`, `Attempt`, `LastCommitID`, `LastCommitStatus`, `Input`/`Output`/`Error`.
- **`JournalEvent`**: Append-only log keyed by `(ExecutionID, Seq)` storing `EventType`, `StepKey`, `Payload`, `Error`.
- **`Signal`**: External event inbox keyed by `ID` (idempotent) with `ExecutionID`, `Name`, `Payload`, `ConsumedSeq`.

Core methods:
- `Probe(ctx) error`: succeeds only if storage durably accepted a write, and changes no execution
- `CreateExecution(ctx, exec) (stored Execution, created bool, err error)`: create-if-absent on the execution ID
- `ClaimExecutions(ctx, leaseOwner, queue, workflowNames, leaseTTL, limit) ([]ClaimedExecution, error)`: ready executions of registered workflows only
- `RecoverExpired(ctx, queue, limit) ([]RecoveredExecution, error)`: expired leases only; reports the new status of each execution
- `RenewLease(ctx, execID, leaseToken, leaseTTL) error`
- `CommitTurn(ctx, req CommitTurnRequest) (CommitTurnResult, error)`: idempotent per `CommitID`
- `DeliverSignal(ctx, execID, signal) error`
- `ListUnconsumedSignals(ctx, execID, name) ([]Signal, error)`
- `CancelExecution(ctx, execID) error`
- `RetryExecution(ctx, execID, retry RetryRequest) error`: appends a retry marker to the journal, followed by the supplied result if the request resolves a step; idempotent per `RetryRequest.ID`
- `GetExecution(ctx, execID) (Execution, error)`
- `LoadJournal(ctx, execID) ([]JournalEvent, error)`
- `ListExecutions(ctx, filter) ([]Execution, error)`
- `MeasureBacklog(ctx, queue, limit) ([]WorkflowBacklog, error)`: ready executions per workflow name, registered or not

Contract rules every backend must follow:

- **Reads**: `GetExecution`, `LoadJournal`, and `ListUnconsumedSignals` are strongly consistent. Only discovery (`ClaimExecutions`, `RecoverExpired`, `ListExecutions`, `MeasureBacklog`) may work from stale candidates, and each claim or recovery is still a conditional write.
- **Identity**: a caller supplies either an execution ID or an idempotency key, never both. Backends call `Execution.WithResolvedIdentity`, which rejects invalid combinations and derives the ID as a SHA-256 over the length-prefixed queue followed by the key.
- **Backlog**: `MeasureBacklog` counts what `ClaimExecutions` could claim if every workflow were registered, stops at `limit` per workflow, and leaves out workflows without ready executions. `OldestReadySince` is `Execution.ReadySince` of the oldest counted one: its `WakeupAt`, or else its `UpdatedAt`. Do not index `UpdatedAt` for this: every lease renewal changes it, and in PostgreSQL that would make each renewal update all indexes.
- **Commit validation**: backends call `CommitTurnRequest.Validate` first. A `CommitID` is required, `KeepLease` is set exactly when the new status is `running`, and `CountAttempt` is allowed only on a release to `pending` without journal events.
- **Names**: backends reject every invalid name with a `*InvalidNameError`, on reads too, by calling the shared validation (`WithResolvedIdentity`, the `Validate` methods, `ValidateClaim`, `ValidateSignalQuery`, `ValidateName`) before anything else.
- **Existing identity**: when the execution already exists, `CreateExecution` calls `Execution.RequireSameWorkflowAndQueue` and returns its `*WorkflowConflictError`, which is permanent and names both workflows and queues. With the same workflow and queue it returns the existing execution, whatever the input.
- **Commit outcome**: backends call `CommitTurnRequest.Resolve` with the current execution, whether an unconsumed signal named `WaitingSignal` exists besides the one this commit consumes, and the time, and write the execution it returns together with the events and the signal consumption. `Resolve` needs the status, version, lease, `Attempt`, `MaxAttempts`, `CancelRequested`, `LastCommitID`, `LastCommitStatus`, and `Error`; the fields it does not get, such as the input, must stay unchanged. The read, the decision, and the write must be atomic with respect to other changes of that execution.
- **Commit status**: `CommitTurnResult.Status` is the status that the commit wrote, which can differ from the requested one. It is stored as `LastCommitStatus`, so a resend reports the same status even after the execution has moved on.
- **Cancellation in commits**: a commit that keeps the lease returns `CancelRequested`, read under the same lock as the write. The engine starts no step after it. A resend reports the current value, so it can change from false to true. A commit that releases the lease reports a cancellation only as its status.
- **Signal identity**: a signal ID belongs to one name and payload within its execution. Backends compare a resend with the stored signal through `Signal.RequireSame`, also when it was consumed or the execution has finished: the same signal succeeds, another one gets a permanent `*SignalConflictError`. Payloads are equal if their bytes are, or if both are JSON with the same content, so field order and spacing do not matter. A codec with another format must encode deterministically, otherwise a resend can be reported as a conflict. A resend must therefore reuse the original payload: rebuilding it with a new timestamp or an added field makes it a different signal.
- **Commit resend**: only the last applied `CommitID` is recognized, before any lease or version check. Resending a commit that kept the lease returns `ErrStaleLease` unless the execution is still `running` under the same `LeaseToken`. Resending one that released the lease succeeds.
- **Retry**: backends call `RetryRequest.Validate`, then `RetryRequest.Resolve` with the status and journal, and write all events it returns together with the new status. The read, the check, and the write must be atomic with respect to other changes of that execution. `Resolve` needs only `Seq`, `Type`, `StepKey`, and `Attempt` of each event, plus the payload of retry markers and `step_resolved` events. A retry ID already in the journal succeeds without changing anything, whatever the status, unless it was applied with a different decision or result.
- **Attempt**: a commit with journal events resets it to 0. `RecoverExpired` and a release with `CountAttempt` increment it and fail the execution at `MaxAttempts`. A requested cancellation takes precedence.
- **Version**: `RenewLease`, and `CancelExecution` on a running execution, never change it. An expired lease that nobody has recovered can still be renewed and committed.
- **Errors**: `ErrPermanent` (which `ErrInvalidTransition` wraps) means the same request can never be accepted; backends wrap it for their own limits. `ErrStaleLease`, `ErrExecutionCanceled`, `ErrExecutionFinished`, and `ErrNotFound` are definite answers. Any other error may pass and is worth retrying (`storage.IsTransient`). A worker that gets `ErrNotFound` for an execution it holds treats it as deleted: it stops and records nothing, as with a lost lease.

---

## 5. Failure Modes & Resilience Guarantees

| Failure Mode | Mechanism |
|---|---|
| **Worker crash mid-step** | Lease expires after `leaseTTL`; a Recoverer returns the execution to `pending`, and another worker claims it (`LeaseToken + 1`) and replays from the last committed journal event. |
| **Zombie worker / Network partition** | `CommitTurn` and `RenewLease` require matching `LeaseToken` + `Version`. Stale workers receive `ErrStaleLease` and discard results. |
| **Storage unavailable, even longer than `leaseTTL`** | The running step finishes, its result stays in memory, and the Checkpointer retries with backoff. No new work is claimed. Nothing is marked `failed`. |
| **Storage recovers and every lease looks expired** | After startup or a gap longer than `leaseTTL / 3` without an acknowledged write, a Recoverer waits one `leaseTTL`, so live workers renew first. |
| **Write can never succeed** (e.g. oversized payload) | The store returns a permanent error, and the execution transitions to `failed` with it instead of retrying forever. If the store also rejects the error text, a fixed text is recorded; if it rejects that too, the worker lets go and lease expiry decides. |
| **Commit applied but response lost** | The retry carries the same `CommitID`, and the store reports success. |
| **Claim applied but response lost** | Each worker run claims under a unique `LeaseOwner`. After a claim with an unknown outcome, the Poller looks up the running executions it owns, renews each lease, confirms that it is still the owner, and runs them before claiming more, so no `Attempt` is spent. The token alone would not be enough: a failover can drop an unacknowledged claim, and another worker then receives the same token. A claim that takes effect only after that lookup is recovered through lease expiry. |
| **Storage node lost** | The backend fails over without losing acknowledged commits; PostgreSQL requires synchronous replication (see `docs/postgres-ha.md`). |
| **Storage answers reads but cannot commit** (a PostgreSQL primary without its synchronous standby) | Treated as an outage: only an acknowledged write counts as a sign of recovery, so no Recoverer revokes a lease that a live worker could not renew. |
| **Crash with step outcome unknown** | The step re-runs, unless it is at-most-once. In that case the next worker records the outcome as unknown and the step returns an `OutcomeUnknownError` (ADR-0007). |
| **Lease lost between an at-most-once start and the step** | The stalled worker can still run the step after another worker has recorded its outcome as unknown. The step runs once at most, but the workflow may already have acted on the unknown outcome, or on a result that an operator supplied (ADR-0007). Fencing keeps the late outcome out of the journal. |
| **Start, signal, or retry during an outage** | Up to 6 tries within 10 s, or until the caller's context ends, then an error to the caller, who can resend safely with the same idempotency key, execution ID, signal ID, or retry ID. A generated ID is fixed before the first try, but the caller does not learn it, so a caller that wants to resend must supply its own. |
| **Signal ID used for another signal** | The sender gets a permanent `*SignalConflictError`, and nothing is delivered. An identical resend succeeds. |
| **Signal to a finished execution** | `ErrExecutionFinished`, unless that signal ID was already accepted. |
| **Lost signal wakeup** | `DeliverSignal` locks the execution row (`FOR UPDATE` in Postgres) before inserting the signal and waking `waiting` executions, serializing with `CommitTurn`. |
| **Duplicate workflow trigger** | The execution ID is derived from `(queue, idempotency_key)`, so a second create finds and returns the existing execution. If that execution belongs to another workflow or, with an explicit execution ID, to another queue, the start fails with a `*WorkflowConflictError`. |
| **Old and new code running side by side** | Workers claim only registered workflows, and a journal mismatch releases the execution for another worker (ADR-0008). |
| **Operator retries a failed execution** | The failed step at the end of the journal re-runs with a fresh retry budget. Completed steps, and failures that the workflow moved past, are replayed, even if the compensation that followed left no outcome. Repeating an at-most-once step whose side effect may have happened needs confirmation. |
| **Operator knows that the side effect happened** | A resolution records the supplied result for the named start, and the execution continues without running the step (see "Resolving an At-Most-Once Step"). |
| **Poison pill / Crash loop** | `Attempt` increments on each lease expiry or journal mismatch and returns to 0 when a journal event is committed. Reaching `MaxAttempts` without progress transitions to `failed` with full error details. |
| **Graceful shutdown** | On `SIGTERM`, stop Poller and Recoverer, let Runners finish their current step and release their executions, let the Checkpointer finish, then stop the Heartbeater. After `ShutdownGracePeriod` (20 s), cancel running steps, discard errors caused by that cancellation (an at-most-once step records its outcome as unknown instead), and release the executions to `pending` without counting an `Attempt`. After a further `ShutdownCancelTimeout` (5 s) the worker stops regardless: a step that ignores cancellation, or a commit that storage still has not accepted, is left to lease expiry. |

---

## 6. Verification Strategy

1. **`storage/storagetest` Conformance Suite**: Every storage backend (`memory`, `postgres`, and future drivers) must pass identical concurrency, lease-stealing, fencing-token, idempotency, commit-retry, renew-versus-commit, and signal-race tests under `go test -race`.
2. **`FaultyStore` Chaos Wrapper**: Wraps any `Store` to inject transient errors, dropped responses *after* commit, latency spikes, held calls, full outages, and outages of writes only. Clock skew is simulated by giving workers different `Clock`s, and a partition of one worker by giving each worker its own `FaultyStore` over a shared store.
   - Each fault returns a handle: `Wait`/`WaitFor` block until calls have been rejected, dropped, or paused, and `Release` ends the fault and lets held calls continue. Calls already past a check are not recalled.
   - Per call, the order is: outage (full, then writes only), holds and delays, outage again, scripted failure, chaos failure, inner call, dropped response. An outage uses up neither scripted faults nor chaos draws.
   - Seeded chaos is reproducible per `(method, ExecutionID)`: the nth such call admitted outside an outage gets the same fault for the same seed, however calls to different executions interleave. Calls without an `ExecutionID` (`Probe`, `ClaimExecutions`, `RecoverExpired`, `ListExecutions`) share one sequence per method. Which concurrent caller makes the nth call, how many calls are made, and the overall order are not reproducible, and tests must use fixed execution IDs or idempotency keys.
3. **`durabletest/chaostest` Scenarios**: End-to-end worker scenarios (outages, dropped responses, partitions, clock skew, mixed versions, shutdown, seeded chaos) that run against any backend. `RunAtMostOnce`, also part of `Run`, counts the real side effects of at-most-once steps under the same faults. They read real time, which `testing/synctest` makes instant for `memory`. Against `postgres` they run in real time with a short lease TTL, a separate pool per worker, and an SQL audit of each test's schema afterwards. `storage/postgres` adds what only a real database shows: connections terminated before and inside `COMMIT`, responses lost after `COMMIT`, and several workers finishing many workflows under both.
4. **`storage/postgres/failovertest`**: Kills a real PostgreSQL primary in Docker under load, promotes its synchronous standby, and compares the database with the acknowledgements that the workers received. A control run with asynchronous replication must lose data. It runs only when `CAMILLE_FAILOVER` is `short` or `full`; results are in `docs/evidence/postgres-failover.md`.
5. **`durabletest` Virtual Clock**: Allows testing hours-long sleeps and timeouts in milliseconds.

---

## 7. Repository Layout

```text
/
├── engine/            # Core turn runner, replay engine, determinism diff, retry/backoff
├── protocol/          # EngineProtocol interface (in-process now, RPC in v0.2)
├── sdk/               # User-facing Go generics API (Step, Sleep, WaitForEvent, Version)
├── durabletest/       # Virtual clock & in-memory test harness; chaostest/ holds reusable worker chaos scenarios
├── storage/
│   ├── store.go       # Storage SPI & domain types
│   ├── storagetest/   # Conformance test suite + FaultyStore chaos wrapper
│   ├── memory/        # In-memory backend
│   └── postgres/      # PostgreSQL backend (schema, migrations, queries); failovertest/ holds the Docker failover suite
├── internal/
│   └── postgrestest/  # Isolated PostgreSQL schemas for tests
└── cmd/
    └── camille/       # Planned for M3: CLI to list, inspect, cancel, retry, resolve (and server in v0.2)
```

---

## 8. Settled v0.1.0 Design Decisions

- **Typed SDK & Explicit Step Keys**: Workflows are defined via typed handles (`WorkflowDef[In, Out]`) for end-to-end type-safe registration and invocation. `Step` requires an explicit `stepKey` for clear determinism diffs.
- **Suspend & Abort Control Flow**: `Sleep`, `WaitForEvent`, and `DeterminismError` unwind the workflow function using an internal sentinel `panic`/`recover`, and the first one decides the turn whatever user code does afterwards (see "Rules for Workflow Code"); business errors from `Step` are returned as normal Go `error` values.
- **Checkpoint-per-Step with Retained Lease**: Each completed `Step` commits immediately via `CommitTurn` (persisting the journal event and bumping `Version`) while keeping the active lease so subsequent steps run without re-polling. At-most-once steps (`WithAtMostOnce`) first commit their start, and run only after the store acknowledges it.
- **Step-Level Retry with Durable Backoff**: Each `Step` supports its own `RetryPolicy` and `NonRetryableError`. Failed retryable attempts are persisted and the execution parks as `pending` with `wakeup_at = now + backoff` (releasing the worker slot and working instantaneously with virtual clocks). `Execution.MaxAttempts` bounds consecutive crashes without progress.
- **Buffered Signal Inbox**: `WaitForEvent` consumes signals FIFO per `(ExecutionID, Name)` even if delivered before the workflow parks, marking `ConsumedSeq` on consumption, with optional timeout returning `ErrTimeout`. Without a timeout it waits without limit; a timeout of zero or less takes a buffered signal or times out at once.
- **`Version` Primitive**: Temporal-style `Version(ctx, changeID, minSupported, maxSupported) int` with one value per change ID and execution, recorded in the journal and validated against `[minSupported, maxSupported]` on every call (see "Rules for Workflow Code").
- **Cooperative Cancellation**: `CommitTurn` reports a requested cancellation at every checkpoint, after which no step starts. During a step, `RenewLease` signals cancellation (`ErrExecutionCanceled`) to the Heartbeater, which tells the Runner to cancel the active `Step`'s `context.Context`. A step that still finishes successfully is recorded before the execution becomes `canceled` (see "Rules for Workflow Code").
- **Wakeup & Dependencies**: Configurable worker `PollInterval` plus an in-process wake channel in Embedded mode. Core, SDK, `memory`, `storagetest`, and `durabletest` have zero external dependencies (using `log/slog`, hooks, and snapshots); only `storage/postgres` (with `//go:embed` SQL migrations) and its test helper `internal/postgrestest` import `jackc/pgx/v5`.
- **CLI & Local Replay** (CLI planned for M3): `camille` CLI connects directly to Postgres via `--dsn`/`CAMILLE_DSN` for `inspect` (`--json`, `--export`), `cancel`, `retry`, and `resolve`, paired with `durabletest.ReplayFromJSON` for local determinism testing against user workflow code.

---

## 9. Roadmap

- **v0.1.0**, the first public release, production-ready (delivered in 3 milestones):
  - **M1**: Core `engine`, `protocol`, typed `sdk`, `storage/memory`, `storage/storagetest`, `durabletest` (Virtual Clock + JSON replay).
  - **M2**: Store contract for HA backends, channel-based worker components, `storage/postgres` (`pgx/v5` + embedded migrations + `docker-compose.yml`) + `FaultyStore` chaos wrapper.
  - **M3**: Production readiness: real PostgreSQL failover tests, retention of finished executions, operational metrics, `cmd/camille` CLI (`list`, `inspect`, `cancel`, `retry`, `resolve`, `--export`), load and soak tests, operations guide.
- **v0.2.0**: Standalone Server (ConnectRPC/gRPC) + Remote Go Client + DynamoDB backend + SQLite backend.
- **v0.3.0**: `Parallel` steps, S3 backend, Sharded Dispatcher, polyglot SDKs (TS/Python).

### v0.1.0 Release Gates

The tag is created only when each gate has recorded evidence:

1. **No data loss**: repeatedly killing the PostgreSQL primary under load loses no committed journal event and wrongly fails no execution.
2. **Crash recovery**: with workers killed at random under load, every workflow completes.
3. **Safe deploys**: replacing workers one by one across code versions fails no execution.
4. **Stability**: a 24-hour soak shows no steady growth in memory, goroutines, or connections.
5. **Real use**: at least one real workflow runs without data loss or manual repair for one to two weeks.

### v0.x Compatibility

Production-ready refers to durability. The Go API may change between v0.x releases, with changes listed in the changelog. Every schema change ships with a migration. API stability is promised from v1.0.
