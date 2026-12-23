package failovertest

import (
	"context"
	"testing"
	"time"

	"github.com/edmlovers/camille/storage"
)

func pingWithin(t *testing.T, dsn string, limit time.Duration) error {
	t.Helper()
	store := openStore(t, dsn)
	return within(limit, func(ctx context.Context) error {
		_, err := store.ListExecutions(ctx, storage.ListExecutionsFilter{Limit: 1})
		return err
	})
}

func TestReturnedPrimaryAndSilentHost(t *testing.T) {
	requestedSize(t)
	c := startCluster(t, synchronousStandbys)
	old := c.primary
	store := openStore(t, c.highAvailabilityDSN(poolSize))
	createAs := func(id string) func(context.Context) error {
		return func(ctx context.Context) error {
			_, _, err := store.CreateExecution(ctx, storage.Execution{ID: id, WorkflowName: "order"})
			return err
		}
	}
	mustAccept(t, "create before the failover", createAs("before"))

	c.killPrimary(true)
	c.promoteStandby()

	addresses := c.standby.gateway.address() + "," + c.primary.gateway.address()
	readWrite := map[string]string{"target_session_attrs": "read-write"}
	if err := pingWithin(t, c.dsn(addresses, readWrite), 10*time.Second); err == nil {
		t.Error("without connect_timeout, a silent first host was expected to block the connection")
	}
	readWrite["connect_timeout"] = "2"
	if err := pingWithin(t, c.dsn(addresses, readWrite), 10*time.Second); err != nil {
		t.Errorf("with connect_timeout, the second host must be reached: %v", err)
	}

	c.docker("start", old.container)
	c.awaitReady(old)
	returned := openStore(t, c.directDSN(old))
	for try := 1; try <= 3; try++ {
		err := within(unansweredAfter, func(ctx context.Context) error {
			_, _, err := returned.CreateExecution(ctx, storage.Execution{ID: "split-brain", WorkflowName: "order"})
			return err
		})
		if err == nil {
			t.Fatalf("try %d: the returned old primary acknowledged a write", try)
		}
	}
	if readOnly := c.sql(old, "SHOW transaction_read_only"); readOnly != "off" {
		t.Errorf("the returned old primary was expected to still offer writes, transaction_read_only is %s", readOnly)
	}

	c.kill(old)
	old.gateway.refuse()
	c.fence(old)
	c.rebuildStandbyAfter(func() {})
	mustAccept(t, "create after the failover", createAs("after"))
	state := examine(t, c)
	if _, exists := state.executions["split-brain"]; exists {
		t.Error("a write of the returned old primary reached the new primary")
	}
	for _, id := range []string{"before", "after"} {
		if _, exists := state.executions[id]; !exists {
			t.Errorf("execution %q is missing", id)
		}
	}
}
