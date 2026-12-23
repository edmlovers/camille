package failovertest

import (
	"testing"
	"time"
)

const replicationCut = 2 * time.Second

type cutOutcome struct {
	acknowledged int
	duringCut    int
	lost         losses
}

func failOverAfterReplicationWasCut(t *testing.T, standbys string) cutOutcome {
	t.Helper()
	size := requestedSize(t)
	c := startCluster(t, standbys)
	w := startWorkload(t, c.highAvailabilityDSN(poolSize))
	w.awaitProgressOfEveryWorker(time.Now())
	time.Sleep(size.loadPeriod)
	expectNothingLost(t, c, w.acknowledged.snapshot())

	c.cutReplication()
	cutAt := time.Now()
	time.Sleep(replicationCut)
	old := c.primary
	c.killPrimary(false)
	duringCut := w.acknowledged.sentBetween(cutAt, time.Now())
	w.stop()
	c.fence(old)
	acknowledged := w.acknowledged.snapshot()
	c.promoteStandby()
	outcome := cutOutcome{acknowledged: countEvents(acknowledged), duringCut: len(duringCut), lost: examine(t, c).lossesOf(acknowledged)}
	t.Logf("synchronous_standby_names=%q: %d writes acknowledged during %s without replication; of %d acknowledged Journal Events: %s %q",
		standbys, outcome.duringCut, replicationCut, outcome.acknowledged, outcome.lost.summary(), outcome.lost.examples())
	return outcome
}

func TestSynchronousReplicationSurvivesACutReplicationLink(t *testing.T) {
	outcome := failOverAfterReplicationWasCut(t, synchronousStandbys)
	if outcome.duringCut > 0 || outcome.lost.total() > 0 {
		t.Error("synchronous replication must stop acknowledging and lose nothing")
	}
}

func TestControlAsynchronousReplicationLosesAcknowledgedData(t *testing.T) {
	outcome := failOverAfterReplicationWasCut(t, noStandbys)
	if len(outcome.lost.events) == 0 || len(outcome.lost.regressions) == 0 {
		t.Error("the control run must lose Journal Events and move Versions backwards, otherwise this suite cannot detect loss")
	}
}
