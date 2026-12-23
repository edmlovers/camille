package failovertest

import (
	"os"
	"testing"
	"time"
)

const modeVariable = "CAMILLE_FAILOVER"

type runSize struct {
	failovers  int
	loadPeriod time.Duration
}

func requestedSize(t *testing.T) runSize {
	t.Helper()
	switch mode := os.Getenv(modeVariable); mode {
	case "":
		t.Skipf("%s is not set to short or full; this test starts PostgreSQL containers", modeVariable)
	case "short":
		return runSize{failovers: 2, loadPeriod: 2 * time.Second}
	case "full":
		return runSize{failovers: 6, loadPeriod: 3 * time.Second}
	default:
		t.Fatalf("%s must be short or full, got %q", modeVariable, mode)
	}
	return runSize{}
}
