# Camille Architecture (v0.1.0 RFC)

## 1. Design Goals

Camille is a minimal, production-ready durable execution engine built around four pillars:

1. **Minimal Core**: Only the essential durable primitives (`Step`, `Sleep`, `WaitForEvent`, `Version`, Retry/Timeout/Cancellation).
2. **Pluggable Storage**: A narrow `storage.Store` SPI partitioned strictly by `ExecutionID`, validated by a shared conformance test suite (`storage/storagetest`).
3. **High Availability & Resilience**: Active-active stateless execution, lease-based crash recovery, fencing tokens to reject zombie workers, lost-wakeup prevention, and fault-injection testing.
4. **Developer Experience (DX)**: Type-safe Go generics, zero-ops embedded mode for small teams, virtual-clock unit testing, readable determinism violation diffs, and CLI inspection/replay.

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
          (Turn Runner, Replay, Fencing, Retry, Clock)
                               |
                        <storage.Store>
               (memory | postgres | future: sqlite, kv)
```

### Design Invariants for Seamless Graduation
- **Consistent Serialization**: Inputs and outputs of workflows and steps always pass through the configured `Codec` (default JSON, pluggable Protobuf/MsgPack) even in Embedded mode.
- **Injected Clock**: `engine-core` and `storage.Store` never call `time.Now()` directly; they use a `Clock` interface to enable deterministic virtual-clock tests and clock-skew simulation.
- **Single-Partition Atomicity**: Every `storage.Store` write is scoped to a single `ExecutionID`, enabling future NoSQL/KV backends (DynamoDB, FoundationDB, TiKV) without distributed 2PC.
- **Queue Routing Key**: Every execution carries a `Queue` (default `"default"`) so multi-pool workers can be introduced later without schema changes.

---

## 3. Core Primitives & Execution Model

### Turn-Based Journal Replay
1. A worker claims a ready execution (`ClaimExecutions`) and receives an incremented `LeaseToken` (fencing token).
2. The worker loads the append-only `JournalEvent` list and replays the workflow function:
   - Completed `Step` / `Sleep` / `WaitForEvent` entries return cached results from the journal.
   - If the code diverges from the journal, the runner aborts with a `DeterminismError` showing a human-readable diff (`expected` vs `actual` at `seq`).
3. When the workflow reaches a new `Step`, the step executes in-turn while a background goroutine renews the lease via `RenewLease` (heartbeat at `leaseTTL / 3`).
4. When a turn ends (step completed/failed, sleep scheduled, waiting for signal, or workflow completed/failed), the worker commits atomically via `CommitTurn` with `(ExecutionID, LeaseToken, ExpectedVersion)`.

### Execution State Machine
- `pending`: Ready to run immediately (or at `wakeup_at` for retry backoff).
- `running`: Actively leased by a worker until `lease_expires_at`.
- `waiting`: Parked on a durable `Sleep` or `WaitForEvent` (optional timeout stored in `wakeup_at`).
- `completed` | `failed` | `canceled`: Terminal states.

---

## 4. Storage SPI (`storage.Store`)

Core entities:
- **`Execution`**: Current state, `Queue`, `IdempotencyKey`, `Version` (CAS), `LeaseOwner`, `LeaseToken` (fencing), `LeaseExpiresAt`, `WakeupAt`, `Attempt`, `Input`/`Output`/`Error`.
- **`JournalEvent`**: Append-only log keyed by `(ExecutionID, Seq)` storing `EventType`, `StepKey`, `Payload`, `Error`.
- **`Signal`**: External event inbox keyed by `ID` (idempotent) with `ExecutionID`, `Name`, `Payload`, `ConsumedSeq`.

Core methods:
- `CreateExecution(ctx, exec) (created bool, err error)`
- `ClaimExecutions(ctx, workerID, queue, leaseTTL, limit) ([]ClaimedExecution, error)`
- `RenewLease(ctx, execID, leaseToken, leaseTTL) error`
- `CommitTurn(ctx, req CommitTurnRequest) error`
- `DeliverSignal(ctx, execID, signal) error`
- `CancelExecution(ctx, execID) error`
- `GetExecution(ctx, execID) (Execution, error)`
- `LoadJournal(ctx, execID) ([]JournalEvent, error)`

---

## 5. Failure Modes & Resilience Guarantees

| Failure Mode | Mechanism |
|---|---|
| **Worker crash mid-step** | Lease expires after `leaseTTL`; another worker claims the execution (`LeaseToken + 1`) and replays from the last committed journal event. |
| **Zombie worker / Network partition** | `CommitTurn` and `RenewLease` require matching `LeaseToken` + `Version`. Stale workers receive `ErrStaleLease` and discard results. |
| **Lost signal wakeup** | `DeliverSignal` locks the execution row (`FOR UPDATE` in Postgres) before inserting the signal and waking `waiting` executions, serializing with `CommitTurn`. |
| **Duplicate workflow trigger** | Unique `(queue, idempotency_key)` constraint returns the existing execution safely. |
| **Poison pill / Crash loop** | `Attempt` increments on failure/timeout; exceeding `MaxAttempts` transitions to `failed` with full error details. |
| **Graceful shutdown** | On `SIGTERM`, stop claiming new executions and wait for active turns to commit (or release leases cleanly). |

---

## 6. Verification Strategy

1. **`storage/storagetest` Conformance Suite**: Every storage backend (`memory`, `postgres`, and future drivers) must pass identical concurrency, lease-stealing, fencing-token, idempotency, and signal-race tests under `go test -race`.
2. **`FaultyStore` Chaos Wrapper**: Wraps any `Store` to inject transient errors, dropped responses *after* commit, latency spikes, and clock skew.
3. **`durabletest` Virtual Clock**: Allows testing multi-day sleeps and timeouts in milliseconds.

---

## 7. Repository Layout

```text
/
├── engine/            # Core turn runner, replay engine, determinism diff, retry/backoff
├── protocol/          # EngineProtocol interface (in-process now, RPC in v0.2)
├── sdk/               # User-facing Go generics API (Step, Sleep, WaitForEvent, Version)
├── durabletest/       # Virtual clock & in-memory test harness
├── storage/
│   ├── store.go       # Storage SPI & domain types
│   ├── storagetest/   # Conformance test suite + FaultyStore chaos wrapper
│   ├── memory/        # In-memory backend
│   └── postgres/      # PostgreSQL backend (schema, migrations, queries)
└── cmd/
    └── camille/       # CLI: inspect, replay, cancel, retry (and server in v0.2)
```

---

## 8. Settled v0.1.0 Design Decisions

- **Typed SDK & Explicit Step Keys**: Workflows are defined via typed handles (`WorkflowDef[In, Out]`) for end-to-end type-safe registration and invocation. `Step` requires an explicit `stepKey` for clear determinism diffs.
- **Suspend & Abort Control Flow**: `Sleep`, `WaitForEvent`, and `DeterminismError` unwind the workflow function using an internal sentinel `panic`/`recover`; business errors from `Step` are returned as normal Go `error` values.
- **Checkpoint-per-Step with Retained Lease**: Each completed `Step` commits immediately via `CommitTurn` (persisting the journal event and bumping `Version`) while keeping the active lease so subsequent steps run without re-polling.
- **Step-Level Retry with Durable Backoff**: Each `Step` supports its own `RetryPolicy` and `NonRetryableError`. Failed retryable attempts are persisted and the execution parks as `pending` with `wakeup_at = now + backoff` (releasing the worker slot and working instantaneously with virtual clocks). `Execution.MaxAttempts` handles worker crashes and poison pills.
- **Buffered Signal Inbox**: `WaitForEvent` consumes signals FIFO per `(ExecutionID, Name)` even if delivered before the workflow parks, marking `ConsumedSeq` on consumption, with optional timeout returning `ErrTimeout`.
- **`Version` Primitive**: Temporal-style `Version(ctx, changeID, minSupported, maxSupported) int` recorded in the journal and validated against `[minSupported, maxSupported]` on replay.
- **Cooperative Cancellation**: `RenewLease` signals cancellation (`ErrExecutionCanceled`) so the worker immediately cancels the active `Step`'s `context.Context`.
- **Wakeup & Dependencies**: Configurable worker `PollInterval` plus an in-process wake channel in Embedded mode. Core, SDK, `memory`, `storagetest`, and `durabletest` have zero external dependencies (using `log/slog` and lightweight observability hooks); only `storage/postgres` pulls `jackc/pgx/v5` with `//go:embed` SQL migrations.
- **CLI & Local Replay**: `camille` CLI connects directly to Postgres via `--dsn`/`CAMILLE_DSN` for `inspect` (`--json`, `--export`), `cancel`, and `retry`, paired with `durabletest.ReplayFromJSON` for local determinism testing against user workflow code.

---

## 9. Roadmap

- **v0.1.0** (delivered in 3 milestones):
  - **M1**: Core `engine`, `protocol`, typed `sdk`, `storage/memory`, `storage/storagetest`, `durabletest` (Virtual Clock + JSON replay).
  - **M2**: `storage/postgres` (`pgx/v5` + embedded migrations + `docker-compose.yml`) + `FaultyStore` chaos wrapper.
  - **M3**: `cmd/camille` CLI (`inspect`, `cancel`, `retry`, `--export`).
- **v0.2.0**: Standalone Server (ConnectRPC/gRPC) + Remote Go Client + SQLite backend.
- **v0.3.0**: `Parallel` steps, NoSQL/KV backend (DynamoDB/FoundationDB), Sharded Dispatcher, polyglot SDKs (TS/Python).
