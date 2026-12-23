package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/edmlovers/camille/engine"
	"github.com/edmlovers/camille/sdk"
	"github.com/edmlovers/camille/storage"
	"github.com/edmlovers/camille/storage/postgres"
)

const (
	defaultDSN   = "postgres://camille:camille@localhost:5432/camille?sslmode=disable&pool_max_conns=20"
	usage        = "usage: orders worker | orders start|approve|reject|status ORDER_ID"
	leaseTTL     = 5 * time.Second
	decisionWait = 10 * time.Minute
)

type app struct {
	provider *fakeProvider
	workflow sdk.WorkflowDef[Order, Result]
	engine   *engine.Engine
	client   *sdk.Client
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cmp.Or(os.Getenv("CAMILLE_DSN"), defaultDSN))
	if err != nil {
		return err
	}
	defer pool.Close()

	a, err := newApp(ctx, pool)
	if err != nil {
		return err
	}
	switch {
	case len(args) == 1 && args[0] == "worker":
		return a.work(ctx)
	case len(args) != 2:
		return errors.New(usage)
	}
	orderID := args[1]
	switch args[0] {
	case "start":
		return a.start(ctx, orderID)
	case "approve":
		return a.decide(ctx, orderID, Decision{Approved: true})
	case "reject":
		return a.decide(ctx, orderID, Decision{Approved: false})
	case "status":
		return a.printStatus(ctx, orderID)
	default:
		return errors.New(usage)
	}
}

func newApp(ctx context.Context, pool *pgxpool.Pool) (*app, error) {
	store := postgres.New(pool)
	if err := store.Migrate(ctx); err != nil {
		return nil, err
	}
	provider := &fakeProvider{pool: pool}
	if err := provider.createTable(ctx); err != nil {
		return nil, err
	}
	workflow := newOrderWorkflow(provider, decisionWait)
	eng := engine.NewEmbedded(store, engine.Config{WorkerID: "orders", LeaseTTL: leaseTTL})
	sdk.Register(eng, workflow)
	return &app{provider: provider, workflow: workflow, engine: eng, client: sdk.NewClientFromEngine(eng)}, nil
}

func (a *app) work(ctx context.Context) error {
	log.Printf("worker started, pid %d", os.Getpid())
	err := a.engine.Run(ctx)
	log.Print("worker stopped")
	return err
}

func (a *app) start(ctx context.Context, orderID string) error {
	order := Order{ID: orderID, Item: "book", Cents: 1999}
	handle, err := sdk.Start(ctx, a.client, a.workflow, order, sdk.WithIdempotencyKey(orderID))
	if err != nil {
		return err
	}
	fmt.Printf("order %s: created=%t execution=%s\n", orderID, handle.Created, handle.ID)
	return nil
}

func (a *app) decide(ctx context.Context, orderID string, decision Decision) error {
	signalID := fmt.Sprintf("%s/approved=%t", orderID, decision.Approved)
	return sdk.Signal(ctx, a.client, a.executionID(orderID), signalID, decisionSignal, decision)
}

func (a *app) printStatus(ctx context.Context, orderID string) error {
	executionID := a.executionID(orderID)
	execution, err := a.client.GetExecution(ctx, executionID)
	if err != nil {
		return err
	}
	journal, err := a.client.LoadJournal(ctx, executionID)
	if err != nil {
		return err
	}
	records, err := a.provider.records(ctx, executionID)
	if err != nil {
		return err
	}
	fmt.Printf("status: %s %s%s\n", execution.Status, execution.Output, execution.Error)
	for _, event := range journal {
		fmt.Printf("journal %2d: %-22s %s\n", event.Seq, event.Type, event.StepKey)
	}
	for _, record := range records {
		fmt.Printf("provider: %-9s %-6s calls=%d\n", strings.TrimPrefix(record.Key, executionID+"/"), record.State, record.Calls)
	}
	return nil
}

func (a *app) executionID(orderID string) string {
	return storage.DeriveExecutionID(a.engine.Queue(), orderID)
}
