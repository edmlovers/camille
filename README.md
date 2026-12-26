# Camille

Camille is a durable execution engine for Go. It is a library, not a server.

You write a workflow as a normal Go function made of **Steps**. Camille saves the result of each Step in PostgreSQL. If the process dies, another process, or the same one after a restart, runs the function again. Steps that already finished return their saved result instead of running again, so the work goes on from where it stopped.

A workflow can also sleep, or wait for a message from outside (a **Signal**), without holding a worker.

One run of a workflow is called an **Execution**. The other terms are in [GLOSSARY.md](./GLOSSARY.md).

> **Status: public beta (v0.1.0-beta.1).** Read [Status](#status) and [Current limits](#current-limits) before you depend on it.

## When not to use it

- **The work takes longer than a day**, including the time spent waiting. Camille is designed for Executions that finish within one day. Longer ones keep running, but nothing is tuned or tested for them.
- **You need side effects to happen exactly once.** Camille cannot promise that, and neither can your provider without your help. See [the rules](#rules-that-prevent-real-mistakes).
- **You do not write Go**, or you want a separate server, a UI or a CLI. None of these exist yet.
- **You cannot run PostgreSQL.** The in-memory store is for tests: it loses everything when the process ends.
- **You pass large data between Steps.** Each input, result and Signal is limited to 256 KB. Store large data elsewhere and pass a reference.
- **One database transaction would do.** Then use one.

## Install

You need Go 1.25.5 or later and PostgreSQL. Camille is tested with PostgreSQL 17.

In your own module:

```sh
go get github.com/edmlovers/camille@v0.1.0-beta.1
```

## Your first workflow

**1. Start PostgreSQL.** This repository has a Docker Compose file for it:

```sh
git clone https://github.com/edmlovers/camille.git
cd camille
docker compose up -d --wait
```

If port 5432 is taken, choose another one. Set both variables in every terminal you use:

```sh
export CAMILLE_POSTGRES_PORT=5433
export CAMILLE_DSN='postgres://camille:camille@localhost:5433/camille?sslmode=disable&pool_max_conns=20'
```

**2. Create a module** in a new, empty directory outside the repository:

```sh
go mod init first-workflow
go get github.com/edmlovers/camille@v0.1.0-beta.1
```

**3. Save this as `main.go`.** The workflow sends a mail, sleeps for three seconds, and sends another one:

```go
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage/postgres"
)

const defaultDSN = "postgres://camille:camille@localhost:5432/camille?sslmode=disable&pool_max_conns=20"

var welcome = sdk.NewWorkflow("welcome", func(ctx *sdk.Context, email string) (string, error) {
	if _, err := sdk.Step(ctx, "send-welcome", func(stepCtx context.Context) (string, error) {
		return sendMail(stepCtx, email, "Welcome")
	}); err != nil {
		return "", err
	}

	sdk.Sleep(ctx, 3*time.Second)

	return sdk.Step(ctx, "send-tips", func(stepCtx context.Context) (string, error) {
		return sendMail(stepCtx, email, "Tips")
	})
})

func sendMail(_ context.Context, email, subject string) (string, error) {
	fmt.Printf("sending %q to %s\n", subject, email)
	return "sent " + subject, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := postgres.Open(ctx, cmp.Or(os.Getenv("CAMILLE_DSN"), defaultDSN))
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return err
	}

	eng := engine.NewEmbedded(store, engine.Config{WorkerID: "first-worker"})
	sdk.Register(eng, welcome)
	stopped := make(chan error, 1)
	go func() { stopped <- eng.Run(ctx) }()

	client := sdk.NewClientFromEngine(eng)
	handle, err := sdk.Start(ctx, client, welcome, "ada@example.com", sdk.WithIdempotencyKey("welcome/ada"))
	if err != nil {
		return err
	}
	fmt.Println("created:", handle.Created)

	result, err := handle.Result(ctx)
	for errors.Is(err, sdk.ErrNotCompleted) {
		time.Sleep(100 * time.Millisecond)
		result, err = handle.Result(ctx)
	}
	fmt.Println("result:", result)

	stop()
	return errors.Join(err, <-stopped)
}
```

**4. Run it:**

```sh
go mod tidy
go run .
```

```text
created: true
sending "Welcome" to ada@example.com
sending "Tips" to ada@example.com
result: sent Tips
```

**5. Run it again:**

```text
created: false
result: sent Tips
```

No mail is sent this time. The **Idempotency Key** `welcome/ada` already belongs to a finished Execution, so `Start` returns that one. Use another key to start a new Execution.

What the code does:

- `store.Migrate` creates or updates Camille's tables. It is safe to call at every start.
- `eng.Run` is the worker. It blocks until its context ends, then finishes or hands over its work.
- `handle.Result` does not wait. It returns `sdk.ErrNotCompleted` until the Execution has finished.

## Run the order example

[examples/orders](./examples/orders) is a small order service in one program. Its workflow, in [workflow.go](./examples/orders/workflow.go), does this:

1. Reserves stock.
2. Charges the card in an at-most-once Step, with an idempotency key for the provider. If the outcome is unknown, it asks the provider instead of charging again.
3. Waits up to 10 minutes for a `decision` Signal.
4. Ships, with up to five tries.
5. If the order is rejected, times out or fails, it cancels the shipment, refunds and releases the stock.

If an undo Step still fails after ten tries, the Execution fails. Once the provider works again, `client.Retry` runs that Step again and continues.

The provider in [provider.go](./examples/orders/provider.go) is fake. It keeps its records in a table of the same database, so it remembers its idempotency keys when the program is killed. It always accepts the cancellation of a shipment. A real carrier may answer that the parcel has left, and then you must decide what to do.

With PostgreSQL running as above, build the example in the repository directory and start a worker:

```sh
go build -o bin/orders ./examples/orders
./bin/orders worker
```

In a second terminal, in the same directory:

```sh
./bin/orders start order-1
./bin/orders approve order-1
./bin/orders status order-1
```

The charge takes about five seconds, so ask for the status again until it says `completed`. You can approve early: a Signal is kept until the workflow waits for it. Use `reject` instead of `approve` to see the refund. A `reject` that comes after the order has shipped is too late: it changes nothing, and the command may report `execution already finished`.

### Kill it in the middle of an order

Start another order:

```sh
./bin/orders start order-2
```

As soon as the worker prints `charged 1999 cents, the response arrives in 5s`, kill it with the pid that it printed when it started:

```sh
kill -9 PID
```

The provider has taken the money, but the workflow never got the answer. Start the worker again, and approve the order in the second terminal:

```sh
./bin/orders worker
```

```sh
./bin/orders approve order-2
./bin/orders status order-2
```

After about five seconds, the new worker reports that the outcome of `charge` is unknown, looks the charge up, and goes on. It does not reserve stock or charge again. When the order is finished, the status shows `calls=1` for each provider record:

```text
status: completed {"status":"shipped","tracking":"TRACK-1"}
journal  1: step_completed         reserve-stock
journal  2: step_started           charge
journal  3: step_outcome_unknown   charge
journal  4: step_failure_handled   charge
journal  5: step_completed         look-up-charge
journal  6: wait_signal_scheduled  decision
journal  7: signal_received        decision
journal  8: wait_signal_scheduled  decision
journal  9: signal_timed_out       decision
journal 10: step_completed         ship
provider: payment   done   calls=1
provider: shipment  done   calls=1
provider: stock     done   calls=1
```

The second wait, which times out at once, checks for a late rejection before the order ships.

The delay is the **Lease**: a worker's claim on an Execution, which must run out before another worker may take over. The example uses 5 seconds. The default is 30 seconds. If you kill the worker while the order is only waiting for a decision, there is no Lease and the next worker continues at once.

### Stop it properly

Press Ctrl-C, or send `SIGTERM`. The worker takes no new work, lets the running Step finish and hands the Execution over without waiting for the Lease. By default it cancels Steps that are still running after 20 seconds and stops for certain about 5 seconds later. Give your process at least that long before it is killed.

When you are done, this deletes the database and everything in it:

```sh
docker compose down -v
```

## Rules that prevent real mistakes

1. **Put every side effect inside a Step.** The workflow function runs again from the top after every wait, retry or crash. Code outside a Step runs again each time. This includes `defer`.
2. **A Step runs at least once.** If the process dies after the side effect but before the result is saved, the Step runs again. With `sdk.WithAtMostOnce()` it does not. It returns an error that matches `sdk.ErrOutcomeUnknown`, and you must find out what happened. Inside such a Step, wrap any unclear failure, such as a lost connection, in `sdk.ErrOutcomeUnknown`. A plain error means "it surely did not happen". If the Execution stops there, you can [record the result yourself](#when-an-at-most-once-step-stops-an-execution).
3. **Send the provider an idempotency key either way.** Build it from `ctx.ExecutionID()`, so that it is the same every time. Refund and release by that key too, and treat "nothing to refund" as success. A stalled worker can still act late, so the provider must refuse a charge whose key was already refunded.
4. **`Cancel` never compensates.** It stops the Execution and runs no refund. When a customer cancels an order, send a Signal and let the workflow undo its work.
5. **Call `Step`, `Sleep`, `WaitForEvent` and `Version` only from the goroutine that runs the workflow function.** Never call them inside a Step or from a goroutine that you started.

Also good to know:

- **The workflow function must make the same calls in the same order every time.** Do not use the current time, random numbers or map order in it. Get such values from a Step.
- **Steps do not retry by default.** Add `sdk.WithRetry`. Return `sdk.NonRetryable(err)` for an error that will not go away.
- **A Step's error reaches the workflow as text only.** `errors.Is` with your own error does not match there. Check it inside the Step. `sdk.ErrOutcomeUnknown` does match.
- **Use one Signal name for all decisions**, as the example does. A workflow waits for one name at a time.
- **Give each Signal a stable ID.** Sending the same Signal twice with the same ID delivers it once.
- **Do not change a workflow that has unfinished Executions** without `sdk.Version`.

The reasons and the edge cases are in [Rules for Workflow Code](./ARCHITECTURE.md#rules-for-workflow-code).

## When an at-most-once Step stops an Execution

If the workflow does not handle `sdk.ErrOutcomeUnknown`, the Execution fails and `client.Retry` refuses to repeat the Step. The error gives the number of the start in question. Ask the provider what happened, then choose:

```go
err := client.Retry(ctx, execID)
var unconfirmed *sdk.RepeatNotConfirmedError
if errors.As(err, &unconfirmed) {
	if charged {
		err = sdk.ResolveStep(ctx, client, orderWorkflow, execID, unconfirmed.StartSeq, Receipt{ID: "ch_9"},
			sdk.WithResolveID("incident-42"), sdk.WithResolveNote("Stripe ch_9, ticket 7"))
	} else {
		err = client.Retry(ctx, execID, sdk.WithRetryID("incident-42"), sdk.WithConfirmedRepeat(unconfirmed.StartSeq))
	}
}
```

`sdk.ResolveStep` records the result that you supply, and the workflow continues as if the Step had returned it. A result of the wrong type is rejected before anything changes. Sending the same request again with the same ID is safe. First make sure that the worker that ran the Step is really gone: one that is only stalled can still charge the card late. [The details](./ARCHITECTURE.md#resolving-an-at-most-once-step) cover corrections and callers without the workflow's Go types.

## Test a workflow

`durabletest` runs workflows in memory with a clock that you move by hand. No database is needed and no real time passes. For the first workflow above, save this as `main_test.go`:

```go
package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/edmlovers/camille/durabletest"
	"github.com/edmlovers/camille/sdk"
)

func TestWelcome(t *testing.T) {
	h := durabletest.New(t)
	durabletest.Register(h, welcome)
	handle := durabletest.Start(h, welcome, "ada@example.com")

	h.Drain()
	if _, err := handle.Result(context.Background()); !errors.Is(err, sdk.ErrNotCompleted) {
		t.Fatalf("expected the workflow to sleep, got %v", err)
	}

	h.Advance(3 * time.Second)
	result, err := handle.Result(context.Background())
	if err != nil || result != "sent Tips" {
		t.Fatalf("got %q, %v", result, err)
	}
}
```

```sh
go mod tidy
go test ./...
```

`Drain` runs everything that is ready. `Advance` moves the clock and then does the same. `durabletest.Signal` sends a Signal. [The example's test](./examples/orders/workflow_test.go) covers rejection, timeouts, a lost payment response and a crash in the middle of a charge.

## Current limits

- **Finished Executions are never deleted automatically**, so the database grows until you delete them by hand:

  ```sql
  DELETE FROM camille_executions
  WHERE status IN ('completed', 'failed', 'canceled')
    AND updated_at < now() - interval '30 days';
  ```

  This also deletes their history and Signals. It frees their Idempotency Keys, so the same key then starts a new Execution. A deleted `failed` Execution can no longer be retried.
- **There is no ready-made metrics adapter.** `Engine.Snapshot()` and `engine.Hooks` give you every signal. [The monitoring guide](./docs/operations/monitoring.md) has the code for Prometheus and suggested alerts. Problems are also logged with `log/slog`.
- **There is no CLI.** Use `client.GetExecution`, `client.LoadJournal`, `client.Cancel`, `client.Retry` and `sdk.ResolveStep`, or read the tables with SQL.
- **An Execution fails after 10,000 journal events.** This limit and the 256 KB limit [can be changed](./ARCHITECTURE.md#intended-workload).
- **The connection pool must be large enough.** Use more than twice `engine.Config.MaxConcurrency`, which is 8 by default. That is why the samples set `pool_max_conns=20`.
- **A rolling deploy should finish within 7.5 minutes** with the default settings. [ADR-0008](./docs/adr/0008-tolerate-mixed-versions-during-deploys.md) explains why.

## Status

v0.1.0-beta.1 is the first public beta.

- PostgreSQL is the supported store.
- The Go API may change between v0.x releases. [CHANGELOG.md](./CHANGELOG.md) lists the changes and the compatibility promise.
- Not proven yet: a 24-hour soak test, meaning a long run under load that looks for slow leaks, and long use in a real service.
- For PostgreSQL with replicas and failover, follow [docs/postgres-ha.md](./docs/postgres-ha.md). Replication must be synchronous, otherwise a failover can lose saved results. [The test results](./docs/evidence/postgres-failover.md) list what was tested and what was not.

The design, the guarantees and the roadmap are in [ARCHITECTURE.md](./ARCHITECTURE.md).

## Development

`go test ./...` runs without external services and skips the PostgreSQL tests. To include them:

```sh
docker compose up -d --wait
export CAMILLE_TEST_POSTGRES_DSN='postgres://camille:camille@localhost:5432/camille?sslmode=disable'
go test -race ./...
docker compose down -v
```

If you changed `CAMILLE_POSTGRES_PORT`, use the same port here. Each test creates and drops its own schema, so runs never share data.

## License

[Apache License 2.0](./LICENSE)
