package failovertest

import (
	"context"
	"testing"
	"time"
)

func examine(t *testing.T, c *cluster) databaseState {
	t.Helper()
	conn := c.connect(c.primary)
	defer conn.Close(context.Background())
	return readDatabase(t, conn)
}

func reportViolations(t *testing.T, violations []string) {
	t.Helper()
	for i, violation := range violations {
		if i == 20 {
			t.Errorf("and %d more", len(violations)-i)
			return
		}
		t.Error(violation)
	}
}

func expectNothingLost(t *testing.T, c *cluster, acks []acknowledgement) {
	t.Helper()
	if lost := examine(t, c).lossesOf(acks); lost.total() > 0 {
		t.Errorf("%s: %q", lost.summary(), lost.examples())
	}
}

func expectNothingAcknowledged(t *testing.T, w *workload, situation string, from, to time.Time) {
	t.Helper()
	if acks := w.acknowledged.sentBetween(from, to); len(acks) > 0 {
		t.Errorf("%d writes were acknowledged %s, for example %s of %s", len(acks), situation, acks[0].operation, acks[0].executionID)
	}
}

func TestFailoverWithClientsAdmittedAfterTheStandbyAttached(t *testing.T) {
	failOverRepeatedly(t, false)
}

func TestFailoverWithClientsAdmittedAtPromotion(t *testing.T) {
	failOverRepeatedly(t, true)
}

func failOverRepeatedly(t *testing.T, admitAtPromotion bool) {
	size := requestedSize(t)
	c := startCluster(t, synchronousStandbys)
	w := startWorkload(t, c.highAvailabilityDSN(poolSize))
	w.awaitProgressOfEveryWorker(time.Now())

	for round := range size.failovers {
		time.Sleep(size.loadPeriod)
		hostLost := round%2 == 1
		outage := time.Duration(0)
		if round%4 == 1 || round%4 == 2 {
			outage = leaseTTL + 2*time.Second
		}
		old := c.primary
		if !admitAtPromotion {
			c.standby.gateway.refuse()
		}
		killedAt := time.Now()
		c.killPrimary(hostLost)
		time.Sleep(outage)
		c.fence(old)
		acknowledged := w.acknowledged.snapshot()
		c.promoteStandby()
		promotedAt := time.Now()
		expectNothingLost(t, c, acknowledged)

		c.rebuildStandbyAfter(func() {
			expectNothingAcknowledged(t, w, "after promotion while no standby was attached", promotedAt, time.Now())
		})
		protectedAt := time.Now()
		if !admitAtPromotion {
			c.primary.gateway.forwardTo(c.primary.published)
		}
		w.awaitProgressOfEveryWorker(promotedAt)
		t.Logf("failover %d: host lost %t, extra outage %s, promoted after %s, standby attached after %s, every worker committed again after %s; %d acknowledged Journal Events verified",
			round+1, hostLost, outage, promotedAt.Sub(killedAt).Round(time.Millisecond), protectedAt.Sub(killedAt).Round(time.Millisecond),
			time.Since(killedAt).Round(time.Millisecond), countEvents(acknowledged))
		if t.Failed() {
			return
		}
	}
	time.Sleep(size.loadPeriod)
	settle(t, c, w)
	t.Logf("%d failovers, timeline %s", size.failovers, c.sql(c.primary, "SELECT timeline_id FROM pg_control_checkpoint()"))
}

func settle(t *testing.T, c *cluster, w *workload) {
	t.Helper()
	w.finishOrders()
	state := examine(t, c)
	acks := w.acknowledged.snapshot()
	if lost := state.lossesOf(acks); lost.total() > 0 {
		t.Errorf("at the end: %s: %q", lost.summary(), lost.examples())
	}
	reportViolations(t, w.violations(state))
	for _, k := range w.workers {
		if launches := k.launches.Load(); launches != 1 {
			t.Errorf("%s was started %d times", k.name, launches)
		}
	}
	t.Logf("%d orders, %d acknowledged writes with %d Journal Events, %d client requests sent again",
		w.placed.Load(), len(acks), countEvents(acks), w.clientErrors.Load())
}

func TestStandbyOutageLongerThanTheLeaseRepeatsNothing(t *testing.T) {
	size := requestedSize(t)
	c := startCluster(t, synchronousStandbys)
	w := startWorkload(t, c.highAvailabilityDSN(poolSize))
	w.awaitProgressOfEveryWorker(time.Now())
	time.Sleep(size.loadPeriod)

	c.killStandby()
	lostAt := time.Now()
	time.Sleep(10 * leaseTTL)
	expectNothingAcknowledged(t, w, "while the only standby was down", lostAt, time.Now())
	c.restartStandby()
	returnedAt := time.Now()
	recovery := w.awaitProgressOfEveryWorker(returnedAt)
	t.Logf("standby down for %s: every worker committed again %s after it returned", returnedAt.Sub(lostAt).Round(time.Millisecond), recovery.Round(time.Millisecond))
	settle(t, c, w)
}
